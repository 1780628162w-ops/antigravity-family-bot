"""Self-hosted ntfy-compatible relay for the Antigravity family bot.

Endpoints:
- GET  /_health                              -> "ok\\n" (unauthenticated)
- POST /_claim   {"token": "...", "claim": "..."} -> claims an unclaimed relay once (409 thereafter)
- POST /{topic}  <raw message <= 4096 bytes> -> stores message for 12h (requires Authorization: Bearer <token>)
- GET  /{t1,t2,...}/json?poll=1&since=...    -> NDJSON messages (since: unix seconds | Nh | latest | all)

Uses Firestore on Cloud Run (when K_SERVICE or FIRESTORE_DATABASE is set unless RELAY_STORAGE=memory),
and an in-memory store for local tests and development.
"""

from __future__ import annotations

import datetime
import hashlib
import hmac
import json
import os
import re
import secrets
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

VENDOR = Path(__file__).resolve().parent / "vendor"
if VENDOR.is_dir() and str(VENDOR) not in sys.path:
    sys.path.insert(0, str(VENDOR))

NS = 1_000_000_000
RETENTION_SECONDS = 12 * 3600
MAX_BODY_BYTES = 4096
MAX_TOPICS = 30
TOPIC_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")
TOKEN_RE = re.compile(r"[!-~]{8,256}")  # Printable ASCII without spaces.
SINCE_RE = re.compile(r"([0-8]?\d{1,9})|(\d{1,5})h")  # Unix seconds (< 9e9, so nanoseconds fit in int64) or hours ago.
RESERVED_TOPICS = {"_health", "_claim"}


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def valid_topic(topic: str) -> bool:
    return topic not in RESERVED_TOPICS and bool(TOPIC_RE.fullmatch(topic))


def public(m: dict) -> dict:
    return {"id": m["id"], "time": m["time"], "event": "message", "topic": m["topic"], "message": m["message"]}


class Store:
    """Clock, ordering and token check shared by both stores; subclasses keep the records and the claimed hash."""

    def __init__(self, clock=time.time, retention: int = RETENTION_SECONDS):
        self.clock = clock
        self._retention = retention
        self._lock = threading.Lock()
        self._last_ns = 0

    def verify_token(self, token_hash: str | None) -> str:
        saved = self._saved_hash()
        if saved is None:
            return "unclaimed"
        return "ok" if token_hash and hmac.compare_digest(saved, token_hash) else "unauthorized"

    def _record(self, topic: str, message: str) -> dict:
        """Call with self._lock held, so time_ns is strictly increasing."""
        now = self.clock()
        t_ns = self._last_ns = max(int(now * NS), self._last_ns + 1)
        return {"id": f"{t_ns:020d}_{secrets.token_hex(6)}", "time": int(now), "time_ns": t_ns,
                "topic": topic, "message": message}

    def _cutoff_ns(self, since_sec: int = 0) -> int:
        return max(int((self.clock() - self._retention) * NS), since_sec * NS)


class MemoryStore(Store):
    """Thread-safe in-memory store for local tests and development."""

    def __init__(self, clock=time.time, retention: int = RETENTION_SECONDS):
        super().__init__(clock, retention)
        self._hash: str | None = None
        self._topics: dict[str, list[dict]] = {}

    def _saved_hash(self) -> str | None:
        return self._hash

    def claim(self, new_hash: str) -> bool:
        with self._lock:
            if self._hash is not None:
                return False
            self._hash = new_hash
            return True

    def _prune(self):
        cutoff = self._cutoff_ns()
        self._topics = {t: kept for t, ms in self._topics.items() if (kept := [m for m in ms if m["time_ns"] >= cutoff])}

    def publish(self, topic: str, message: str) -> dict:
        with self._lock:
            self._prune()
            record = self._record(topic, message)
            self._topics.setdefault(topic, []).append(record)
        return public(record)

    def poll(self, topics: list[str], since_sec: int | None) -> list[dict]:
        with self._lock:
            self._prune()
            if since_sec is None:
                rows = [self._topics[t][-1] for t in topics if t in self._topics]
            else:
                cutoff = self._cutoff_ns(since_sec)
                rows = [m for t in topics for m in self._topics.get(t, ()) if m["time_ns"] >= cutoff]
        return [public(m) for m in sorted(rows, key=lambda m: m["time_ns"])]


class FirestoreStore(Store):
    """Firestore store for Cloud Run: single-field queries on time_ns and a TTL policy on expire_at."""

    HASH_TTL = 30  # Seconds. Deleting relay/config (the README's reset) takes effect within this, without a redeploy.

    def __init__(self, firestore, database: str = "family-relay-db", prefix: str = "",
                 clock=time.time, retention: int = RETENTION_SECONDS):
        super().__init__(clock, retention)
        self._fs = firestore
        self._client = firestore.Client(database=database)
        self._prefix = prefix
        self._hash: str | None = None
        self._hash_at = -float("inf")

    def _config(self):
        return self._client.collection(f"{self._prefix}relay").document("config")

    def _messages(self, topic: str):
        return self._client.collection(f"{self._prefix}topics").document(topic).collection("messages")

    def _saved_hash(self) -> str | None:
        # A TTL-only cache: wrong or missing tokens from the internet never cost a Firestore read each.
        with self._lock:
            if time.monotonic() - self._hash_at > self.HASH_TTL:
                snap = self._config().get()
                self._hash = (snap.to_dict() or {}).get("token_sha256") if snap.exists else None
                self._hash_at = time.monotonic()
            return self._hash

    def claim(self, new_hash: str) -> bool:
        ref = self._config()

        @self._fs.transactional
        def run(tx):
            if ref.get(transaction=tx).exists:
                return False
            tx.set(ref, {"token_sha256": new_hash, "claimed_at": int(self.clock())})
            return True

        with self._lock:
            if claimed := run(self._client.transaction()):
                self._hash, self._hash_at = new_hash, time.monotonic()
            return claimed

    def publish(self, topic: str, message: str) -> dict:
        with self._lock:
            record = self._record(topic, message)
        expire_at = datetime.datetime.fromtimestamp(record["time"] + self._retention, datetime.timezone.utc)
        self._messages(topic).document(record["id"]).set({**record, "expire_at": expire_at})
        return public(record)

    def poll(self, topics: list[str], since_sec: int | None) -> list[dict]:
        latest = since_sec is None
        newer = self._fs.FieldFilter("time_ns", ">=", self._cutoff_ns(since_sec or 0))
        rows = []
        for topic in topics:
            # Up to 500 per topic from the oldest: callers advance their cursor and read the rest next time.
            query = (self._messages(topic).where(filter=newer)
                     .order_by("time_ns", direction="DESCENDING" if latest else "ASCENDING")
                     .limit(1 if latest else 500))
            rows += [snap.to_dict() for snap in query.stream()]
        return [public(m) for m in sorted(rows, key=lambda m: m["time_ns"])]


class RelayHandler(BaseHTTPRequestHandler):
    server_version = "FamilyRelay/1.0"

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        if url.path == "/_health":
            return self._send(200, "ok\n", "text/plain; charset=utf-8")
        if not self._authorize():
            return
        match = re.fullmatch(r"/([^/]+)/json", url.path)
        if not match:
            return self._json(404, {"error": "not_found"})
        topics = match[1].split(",")
        if len(topics) > MAX_TOPICS or not all(map(valid_topic, topics)):
            return self._json(400, {"error": "invalid_topic"})
        params = urllib.parse.parse_qs(url.query, keep_blank_values=True)
        if params.get("poll", ["1"]) != ["1"]:
            return self._json(400, {"error": "poll_required"})
        since = params.get("since", ["all"])[-1]
        if since in ("latest", "all"):
            since_sec = None if since == "latest" else 0
        elif m := SINCE_RE.fullmatch(since):
            since_sec = int(m[1]) if m[1] else int(self.server.store.clock()) - int(m[2]) * 3600
        else:
            return self._json(400, {"error": "invalid_since"})
        rows = self.server.store.poll(list(dict.fromkeys(topics)), since_sec)
        self._send(200, "".join(json.dumps(m, separators=(",", ":")) + "\n" for m in rows),
                   "application/x-ndjson; charset=utf-8")

    def do_POST(self):
        path = urllib.parse.urlsplit(self.path).path
        if path == "/_claim":
            return self._claim()
        if not self._authorize():
            return
        topic = path[1:]
        if "/" in topic:
            return self._json(404, {"error": "not_found"})
        if not valid_topic(topic):
            return self._json(400, {"error": "invalid_topic"})
        if (raw := self._read_body()) is None:
            return
        try:
            text = raw.decode()
        except UnicodeDecodeError:
            return self._json(400, {"error": "invalid_utf8"})
        self._json(200, self.server.store.publish(topic, text))

    def _claim(self):
        if (raw := self._read_body()) is None:
            return
        try:
            payload = json.loads(raw)  # UnicodeDecodeError is a ValueError.
        except ValueError:
            return self._json(400, {"error": "invalid_json"})
        token = payload.get("token") if isinstance(payload, dict) else None
        if not isinstance(token, str) or not TOKEN_RE.fullmatch(token):
            return self._json(400, {"error": "invalid_token"})
        secret, given = self.server.claim_secret, payload.get("claim")
        if secret and not (isinstance(given, str) and hmac.compare_digest(given.encode(), secret.encode())):
            return self._json(401, {"error": "bad_claim_secret"})
        if not self.server.store.claim(sha256_hex(token)):
            return self._json(409, {"error": "already_claimed"})
        self._json(200, {"ok": True, "status": "claimed"})

    def _authorize(self) -> bool:
        scheme, _, token = (self.headers.get("Authorization") or "").partition(" ")
        token = token.strip()
        state = self.server.store.verify_token(sha256_hex(token) if scheme.lower() == "bearer" and token else None)
        if state != "ok":
            self._json(403 if state == "unclaimed" else 401, {"error": state})
        return state == "ok"

    def _read_body(self) -> bytes | None:
        size = self.headers.get("Content-Length")
        if size is None:
            return self._json(411, {"error": "length_required"})
        if not size.isdecimal():
            return self._json(400, {"error": "invalid_length"})
        if int(size) > MAX_BODY_BYTES:
            return self._json(413, {"error": "payload_too_large"})
        return self.rfile.read(int(size))

    def _json(self, code: int, data: dict):
        self._send(code, json.dumps(data, separators=(",", ":")) + "\n", "application/json; charset=utf-8")

    def _send(self, code: int, text: str, content_type: str):
        body = text.encode()
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass  # Never log topic paths or headers: topic names are per-person secret codes.


class RelayHTTPServer(ThreadingHTTPServer):
    def __init__(self, address, store, claim_secret: str = ""):
        super().__init__(address, RelayHandler)
        self.store, self.claim_secret = store, claim_secret

    def handle_error(self, request, client_address):
        if not isinstance(sys.exc_info()[1], ConnectionError):  # Clients that hang up early are normal.
            super().handle_error(request, client_address)


def build_default_store():
    env = os.environ.get
    mode = env("RELAY_STORAGE", "").strip().lower()
    if mode == "memory" or not (mode == "firestore" or env("K_SERVICE") or env("FIRESTORE_DATABASE")):
        return MemoryStore()
    from google.cloud import firestore
    return FirestoreStore(firestore, env("FIRESTORE_DATABASE") or "family-relay-db", env("RELAY_COLLECTION_PREFIX", ""))


def create_server(host: str = "127.0.0.1", port: int = 0, store=None, claim_secret: str = "") -> RelayHTTPServer:
    return RelayHTTPServer((host, port), store or build_default_store(), claim_secret)


def main():
    host = "0.0.0.0" if os.environ.get("K_SERVICE") else (os.environ.get("HOST") or "127.0.0.1")
    server = create_server(host, int(os.environ.get("PORT") or "8080"), claim_secret=os.environ.get("CLAIM_SECRET", ""))
    print(f"Relay listening on http://localhost:{server.server_address[1]}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
