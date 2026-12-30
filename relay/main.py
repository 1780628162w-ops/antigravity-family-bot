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

RETENTION_SECONDS = 12 * 3600
MAX_BODY_BYTES = 4096
MAX_TOPICS = 30
MIN_TOKEN_LEN = 8
MAX_TOKEN_LEN = 256
TOPIC_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
HOURS_RE = re.compile(r"^(\d{1,5})h$")
SECONDS_RE = re.compile(r"^\d{1,12}$")
RESERVED_TOPICS = {"_health", "_claim"}


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def valid_topic(topic: str) -> bool:
    return bool(topic and topic not in RESERVED_TOPICS and TOPIC_RE.fullmatch(topic))


def valid_token(token: object) -> bool:
    return (
        isinstance(token, str)
        and MIN_TOKEN_LEN <= len(token) <= MAX_TOKEN_LEN
        and all(0x21 <= ord(ch) <= 0x7E for ch in token)
    )


def extract_bearer(headers) -> str | None:
    raw = headers.get("Authorization") if headers else None
    if not raw or not isinstance(raw, str):
        return None
    if len(raw) <= 7 or raw[:7].lower() != "bearer ":
        return None
    token = raw[7:].strip()
    return token if valid_token(token) else None


class MemoryStore:
    """Thread-safe in-memory relay store with strict 12-hour retention."""

    def __init__(self, clock=time.time, retention: int = RETENTION_SECONDS):
        self._clock = clock
        self._retention = retention
        self._lock = threading.Lock()
        self._token_hash: str | None = None
        self._last_ns = 0
        self._topics: dict[str, list[dict]] = {}

    def claim(self, new_hash: str) -> str:
        with self._lock:
            if self._token_hash is not None:
                return "already_claimed"
            self._token_hash = new_hash
            return "claimed"

    def verify_token(self, token_hash: str | None) -> str:
        with self._lock:
            if self._token_hash is None:
                return "unclaimed"
            if not token_hash or not hmac.compare_digest(self._token_hash, token_hash):
                return "unauthorized"
            return "ok"

    def _next_ns(self, now_sec: float) -> int:
        candidate = int(now_sec * 1_000_000_000)
        if candidate <= self._last_ns:
            candidate = self._last_ns + 1
        self._last_ns = candidate
        return candidate

    def _prune_locked(self, cutoff_ns: int):
        for topic in list(self._topics):
            kept = [m for m in self._topics[topic] if m["time_ns"] >= cutoff_ns]
            if kept:
                self._topics[topic] = kept
            else:
                del self._topics[topic]

    def publish(self, topic: str, message: str) -> dict:
        now = self._clock()
        with self._lock:
            t_ns = self._next_ns(now)
            t_sec = int(now)
            msg_id = f"{t_ns:020d}_{secrets.token_hex(6)}"
            cutoff_ns = int((now - self._retention) * 1_000_000_000)
            self._prune_locked(cutoff_ns)
            record = {
                "id": msg_id,
                "time": t_sec,
                "time_ns": t_ns,
                "topic": topic,
                "message": message,
            }
            self._topics.setdefault(topic, []).append(record)
            return {
                "id": msg_id,
                "time": t_sec,
                "event": "message",
                "topic": topic,
                "message": message,
            }

    def poll(self, topics: list[str], mode: str, since_sec: int) -> list[dict]:
        now = self._clock()
        retention_ns = int((now - self._retention) * 1_000_000_000)
        with self._lock:
            self._prune_locked(retention_ns)
            found: list[tuple[int, dict]] = []
            if mode == "latest":
                for topic in topics:
                    bucket = self._topics.get(topic)
                    if bucket:
                        m = bucket[-1]
                        found.append((
                            m["time_ns"],
                            {
                                "id": m["id"],
                                "time": m["time"],
                                "event": "message",
                                "topic": m["topic"],
                                "message": m["message"],
                            },
                        ))
            else:
                cutoff_ns = max(retention_ns, since_sec * 1_000_000_000)
                for topic in topics:
                    for m in self._topics.get(topic, ()):
                        if m["time_ns"] >= cutoff_ns:
                            found.append((
                                m["time_ns"],
                                {
                                    "id": m["id"],
                                    "time": m["time"],
                                    "event": "message",
                                    "topic": m["topic"],
                                    "message": m["message"],
                                },
                            ))
            found.sort(key=lambda pair: pair[0])
            return [item for _, item in found]


class FirestoreStore:
    """Firestore-backed store for Cloud Run using single-field queries and 12-hour TTL."""

    def __init__(
        self,
        database: str = "family-relay-db",
        project: str | None = None,
        prefix: str = "",
        clock=time.time,
        retention: int = RETENTION_SECONDS,
    ):
        from google.cloud import firestore
        from google.cloud.firestore_v1.base_query import FieldFilter

        self._firestore = firestore
        self._field_filter = FieldFilter
        self._client = firestore.Client(project=project or None, database=database)
        self._prefix = prefix
        self._clock = clock
        self._retention = retention
        self._lock = threading.Lock()
        self._last_ns = 0
        self._cached_hash: str | None = None
        self._cached_at = 0.0

    def _config_ref(self):
        return self._client.collection(f"{self._prefix}relay").document("config")

    def _messages_col(self, topic: str):
        return self._client.collection(f"{self._prefix}topics").document(topic).collection("messages")

    def _fetch_hash(self) -> str | None:
        snap = self._config_ref().get()
        if not snap.exists:
            return None
        saved = (snap.to_dict() or {}).get("token_sha256")
        if isinstance(saved, str) and saved:
            with self._lock:
                self._cached_hash = saved
                self._cached_at = time.monotonic()
            return saved
        return None

    def claim(self, new_hash: str) -> str:
        firestore = self._firestore
        cfg_ref = self._config_ref()
        now_sec = int(self._clock())
        tx = self._client.transaction()

        @firestore.transactional
        def _run(transaction):
            snap = cfg_ref.get(transaction=transaction)
            if snap.exists:
                return "already_claimed"
            transaction.set(cfg_ref, {"token_sha256": new_hash, "claimed_at": now_sec})
            return "claimed"

        result = _run(tx)
        if result == "claimed":
            with self._lock:
                self._cached_hash = new_hash
                self._cached_at = time.monotonic()
        return result

    def verify_token(self, token_hash: str | None) -> str:
        now_mono = time.monotonic()
        with self._lock:
            cached = self._cached_hash
            fresh = cached is not None and (now_mono - self._cached_at) < 30.0
        saved = cached if fresh else self._fetch_hash()
        if saved is None:
            return "unclaimed"
        if not token_hash:
            return "unauthorized"
        if hmac.compare_digest(saved, token_hash):
            return "ok"
        if fresh:
            refreshed = self._fetch_hash()
            if refreshed is None:
                return "unclaimed"
            if hmac.compare_digest(refreshed, token_hash):
                return "ok"
        return "unauthorized"

    def _next_ns(self, now_sec: float) -> int:
        with self._lock:
            candidate = int(now_sec * 1_000_000_000)
            if candidate <= self._last_ns:
                candidate = self._last_ns + 1
            self._last_ns = candidate
            return candidate

    def publish(self, topic: str, message: str) -> dict:
        now = self._clock()
        t_ns = self._next_ns(now)
        t_sec = int(now)
        msg_id = f"{t_ns:020d}_{secrets.token_hex(6)}"
        expire_at = datetime.datetime.fromtimestamp(now + self._retention, tz=datetime.timezone.utc)
        doc = {
            "id": msg_id,
            "time": t_sec,
            "time_ns": t_ns,
            "topic": topic,
            "message": message,
            "expire_at": expire_at,
        }
        self._messages_col(topic).document(msg_id).set(doc)
        return {
            "id": msg_id,
            "time": t_sec,
            "event": "message",
            "topic": topic,
            "message": message,
        }

    def poll(self, topics: list[str], mode: str, since_sec: int) -> list[dict]:
        now = self._clock()
        retention_ns = int((now - self._retention) * 1_000_000_000)
        FieldFilter = self._field_filter
        Query = self._firestore.Query
        found: list[tuple[int, dict]] = []
        for topic in topics:
            col = self._messages_col(topic)
            if mode == "latest":
                q = (
                    col.where(filter=FieldFilter("time_ns", ">=", retention_ns))
                    .order_by("time_ns", direction=Query.DESCENDING)
                    .limit(1)
                )
            else:
                cutoff_ns = max(retention_ns, since_sec * 1_000_000_000)
                q = (
                    col.where(filter=FieldFilter("time_ns", ">=", cutoff_ns))
                    .order_by("time_ns", direction=Query.ASCENDING)
                    .limit(500)
                )
            for snap in q.stream():
                data = snap.to_dict() or {}
                t_ns = int(data.get("time_ns", 0))
                if t_ns < retention_ns:
                    continue
                found.append((
                    t_ns,
                    {
                        "id": str(data.get("id") or snap.id),
                        "time": int(data.get("time", t_ns // 1_000_000_000)),
                        "event": "message",
                        "topic": str(data.get("topic") or topic),
                        "message": str(data.get("message", "")),
                    },
                ))
        found.sort(key=lambda pair: pair[0])
        return [item for _, item in found]


class RelayHandler(BaseHTTPRequestHandler):
    server_version = "FamilyRelay/1.0"

    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/_health":
            return self._send(200, "ok\n", "text/plain; charset=utf-8")

        if not self._authorize():
            return

        match = re.fullmatch(r"/([^/]+)/json", parsed.path)
        if not match:
            return self._json(404, {"error": "not_found"})

        raw_topics = match.group(1).split(",")
        if not raw_topics or len(raw_topics) > MAX_TOPICS or any(not valid_topic(t) for t in raw_topics):
            return self._json(400, {"error": "invalid_topic"})
        topics = list(dict.fromkeys(raw_topics))

        params = urllib.parse.parse_qs(parsed.query, keep_blank_values=True)
        poll_vals = params.get("poll")
        if poll_vals is not None and poll_vals != ["1"]:
            return self._json(400, {"error": "poll_required"})

        since_raw = (params.get("since") or ["all"])[-1]
        if since_raw == "latest":
            mode, since_sec = "latest", 0
        elif since_raw == "all":
            mode, since_sec = "time", 0
        elif m_hours := HOURS_RE.fullmatch(since_raw):
            now_sec = int(self.server.store._clock())
            mode, since_sec = "time", now_sec - int(m_hours.group(1)) * 3600
        elif SECONDS_RE.fullmatch(since_raw):
            mode, since_sec = "time", int(since_raw)
        else:
            return self._json(400, {"error": "invalid_since"})

        messages = self.server.store.poll(topics, mode, since_sec)
        body = "".join(json.dumps(m, separators=(",", ":")) + "\n" for m in messages)
        return self._send(200, body, "application/x-ndjson; charset=utf-8")

    def do_POST(self):
        parsed = urllib.parse.urlsplit(self.path)
        if parsed.path == "/_claim":
            return self._handle_claim()

        if not self._authorize():
            return

        if not parsed.path.startswith("/") or "/" in parsed.path[1:]:
            return self._json(404, {"error": "not_found"})
        topic = parsed.path[1:]
        if not valid_topic(topic):
            return self._json(400, {"error": "invalid_topic"})

        raw = self._read_body()
        if raw is None:
            return
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            return self._json(400, {"error": "invalid_utf8"})

        msg = self.server.store.publish(topic, text)
        return self._json(200, msg)

    def _handle_claim(self):
        raw = self._read_body()
        if raw is None:
            return
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            return self._json(400, {"error": "invalid_json"})
        if not isinstance(payload, dict) or not valid_token(payload.get("token")):
            return self._json(400, {"error": "invalid_token"})

        secret = self.server.claim_secret
        given = payload.get("claim", "")
        if secret and (not isinstance(given, str) or not hmac.compare_digest(given.encode("utf-8"), secret.encode("utf-8"))):
            return self._json(401, {"error": "bad_claim_secret"})

        if self.server.store.claim(sha256_hex(payload["token"])) == "claimed":
            return self._json(200, {"ok": True, "status": "claimed"})
        return self._json(409, {"error": "already_claimed"})

    def _authorize(self) -> bool:
        token = extract_bearer(self.headers)
        token_hash = sha256_hex(token) if token else None
        state = self.server.store.verify_token(token_hash)
        if state == "ok":
            return True
        if state == "unclaimed":
            self._json(403, {"error": "unclaimed"})
            return False
        self._json(401, {"error": "unauthorized"})
        return False

    def _read_body(self) -> bytes | None:
        raw_len = self.headers.get("Content-Length")
        if raw_len is None:
            self._json(411, {"error": "length_required"})
            return None
        try:
            length = int(raw_len)
        except ValueError:
            self._json(400, {"error": "invalid_length"})
            return None
        if length < 0:
            self._json(400, {"error": "invalid_length"})
            return None
        if length > MAX_BODY_BYTES:
            self.close_connection = True
            self._json(413, {"error": "payload_too_large"})
            return None
        return self.rfile.read(length) if length else b""

    def _json(self, code: int, data: dict):
        self._send(code, json.dumps(data, separators=(",", ":")) + "\n", "application/json; charset=utf-8")

    def _send(self, code: int, text: str, content_type: str):
        encoded = text.encode("utf-8")
        try:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(encoded)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *args):
        # Never log topic paths or headers: topic names are per-person secret codes.
        pass


class RelayHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address, store, claim_secret: str = ""):
        super().__init__(server_address, RelayHandler)
        self.store = store
        self.claim_secret = claim_secret

    def handle_error(self, request, client_address):
        exc = sys.exc_info()[1]
        if isinstance(exc, (BrokenPipeError, ConnectionResetError)):
            return
        super().handle_error(request, client_address)


def build_default_store():
    mode = (os.environ.get("RELAY_STORAGE") or "").strip().lower()
    if mode == "memory":
        return MemoryStore()
    if mode == "firestore" or os.environ.get("K_SERVICE") or os.environ.get("FIRESTORE_DATABASE"):
        database = os.environ.get("FIRESTORE_DATABASE") or "family-relay-db"
        project = os.environ.get("GOOGLE_CLOUD_PROJECT") or None
        prefix = os.environ.get("RELAY_COLLECTION_PREFIX") or ""
        return FirestoreStore(database=database, project=project, prefix=prefix)
    return MemoryStore()


def create_server(
    host: str = "127.0.0.1",
    port: int = 0,
    store=None,
    claim_secret: str | None = None,
) -> RelayHTTPServer:
    secret = os.environ.get("CLAIM_SECRET", "") if claim_secret is None else claim_secret
    return RelayHTTPServer((host, port), store or build_default_store(), claim_secret=secret)


def main():
    port = int(os.environ.get("PORT") or "8080")
    host = "0.0.0.0" if os.environ.get("K_SERVICE") else (os.environ.get("HOST") or "127.0.0.1")
    server = create_server(host=host, port=port)
    print(f"Relay listening on http://localhost:{server.server_address[1]}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
