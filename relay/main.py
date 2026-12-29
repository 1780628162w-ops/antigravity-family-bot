"""Self-hosted ntfy-compatible relay for the Antigravity family bot.

Endpoints:
- GET  /_health                              -> "ok\\n" (unauthenticated)
- POST /_claim   {"token": "..."}            -> claims an unclaimed relay, or rotates with Authorization: Bearer <old>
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
HOURS_RE = re.compile(r"^(\d+)h$")
SECONDS_RE = re.compile(r"^\d+$")


def sha256_hex(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


RESERVED_TOPICS = {"_health", "_claim", "_cleanup"}


def valid_topic(topic: str) -> bool:
    if not topic or topic in RESERVED_TOPICS or (topic.startswith("_") and len(topic) < 16):
        return False
    return bool(TOPIC_RE.fullmatch(topic))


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
    return token or None


class MemoryStore:
    """Thread-safe in-memory store with 12-hour retention for local development and tests."""

    def __init__(self, clock=time.time, retention: int = RETENTION_SECONDS):
        self._clock = clock
        self._retention = retention
        self._lock = threading.Lock()
        self._token_hash: str | None = None
        self._last_ns = 0
        self._topics: dict[str, list[dict]] = {}

    def claim(self, new_hash: str, old_hash: str | None = None) -> str:
        with self._lock:
            if self._token_hash is None:
                self._token_hash = new_hash
                return "claimed"
            if not old_hash:
                return "already_claimed"
            if not hmac.compare_digest(self._token_hash, old_hash):
                return "unauthorized"
            self._token_hash = new_hash
            return "rotated"

    def verify_token(self, token_hash: str | None) -> str:
        with self._lock:
            if self._token_hash is None:
                return "unclaimed"
            if not token_hash or not hmac.compare_digest(self._token_hash, token_hash):
                return "unauthorized"
            return "ok"

    def publish(self, topic: str, message: str) -> dict:
        with self._lock:
            now_ns = max(int(self._clock() * 1_000_000_000), self._last_ns + 1)
            self._last_ns = now_ns
            now_sec = now_ns // 1_000_000_000
            floor_ns = (now_sec - self._retention) * 1_000_000_000
            bucket = [m for m in self._topics.get(topic, ()) if m["time_ns"] >= floor_ns]
            msg_id = secrets.token_hex(6)
            record = {
                "id": msg_id,
                "time": now_sec,
                "time_ns": now_ns,
                "topic": topic,
                "message": message,
            }
            bucket.append(record)
            self._topics[topic] = bucket
            return {
                "id": msg_id,
                "time": now_sec,
                "event": "message",
                "topic": topic,
                "message": message,
            }

    def poll(self, topics: list[str], mode: str, since_sec: int = 0) -> list[dict]:
        with self._lock:
            now_sec = int(self._clock())
            floor_sec = now_sec - self._retention
            floor_ns = floor_sec * 1_000_000_000
            found: list[tuple[int, dict]] = []
            for topic in topics:
                live = [m for m in self._topics.get(topic, ()) if m["time_ns"] >= floor_ns]
                if topic in self._topics:
                    self._topics[topic] = live
                if not live:
                    continue
                if mode == "latest":
                     chosen = [live[-1]]
                else:
                    min_ns = max(since_sec, floor_sec) * 1_000_000_000
                    chosen = [m for m in live if m["time_ns"] >= min_ns]
                for m in chosen:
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

    def cleanup_prefix(self) -> int:
        with self._lock:
            removed = sum(len(v) for v in self._topics.values()) + (1 if self._token_hash else 0)
            self._topics.clear()
            self._token_hash = None
            return removed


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

    def claim(self, new_hash: str, old_hash: str | None = None) -> str:
        firestore = self._firestore
        cfg_ref = self._config_ref()
        now_sec = int(self._clock())
        tx = self._client.transaction()

        @firestore.transactional
        def _run(transaction):
            snap = cfg_ref.get(transaction=transaction)
            if not snap.exists:
                transaction.set(cfg_ref, {"token_sha256": new_hash, "claimed_at": now_sec})
                return "claimed"
            saved = (snap.to_dict() or {}).get("token_sha256", "")
            if not old_hash:
                return "already_claimed"
            if not saved or not hmac.compare_digest(saved, old_hash):
                return "unauthorized"
            transaction.update(cfg_ref, {"token_sha256": new_hash, "rotated_at": now_sec})
            return "rotated"

        result = _run(tx)
        if result in ("claimed", "rotated"):
            with self._lock:
                self._cached_hash = new_hash
                self._cached_at = time.monotonic()
        return result

    def verify_token(self, token_hash: str | None) -> str:
        now_mono = time.monotonic()
        with self._lock:
            cached = self._cached_hash
            age = now_mono - self._cached_at
        if cached is None or age > 60.0:
            saved = self._fetch_hash()
        else:
            saved = cached
        if saved is None:
            return "unclaimed"
        if token_hash and hmac.compare_digest(saved, token_hash):
            return "ok"
        # Refresh once if cached hash might precede a recent rotation.
        if cached is not None and age > 0.5:
            saved = self._fetch_hash()
            if saved is None:
                return "unclaimed"
            if token_hash and hmac.compare_digest(saved, token_hash):
                return "ok"
        return "unauthorized"

    def publish(self, topic: str, message: str) -> dict:
        with self._lock:
            now_ns = max(int(self._clock() * 1_000_000_000), self._last_ns + 1)
            self._last_ns = now_ns
        now_sec = now_ns // 1_000_000_000
        msg_id = secrets.token_hex(6)
        expire_at = datetime.datetime.fromtimestamp(now_sec + self._retention, tz=datetime.timezone.utc)
        doc = {
            "id": msg_id,
            "topic": topic,
            "time": now_sec,
            "time_ns": now_ns,
            "message": message,
            "expire_at": expire_at,
        }
        self._messages_col(topic).document(msg_id).set(doc)
        return {
            "id": msg_id,
            "time": now_sec,
            "event": "message",
            "topic": topic,
            "message": message,
        }

    def poll(self, topics: list[str], mode: str, since_sec: int = 0) -> list[dict]:
        FieldFilter = self._field_filter
        firestore = self._firestore
        now_sec = int(self._clock())
        floor_sec = now_sec - self._retention
        found: list[tuple[int, dict]] = []
        for topic in topics:
            col = self._messages_col(topic)
            if mode == "latest":
                min_ns = floor_sec * 1_000_000_000
                query = (
                    col.where(filter=FieldFilter("time_ns", ">=", min_ns))
                    .order_by("time_ns", direction=firestore.Query.DESCENDING)
                    .limit(1)
                )
            else:
                min_ns = max(since_sec, floor_sec) * 1_000_000_000
                query = col.where(filter=FieldFilter("time_ns", ">=", min_ns)).order_by("time_ns")
            for snap in query.stream():
                data = snap.to_dict() or {}
                t_ns = int(data.get("time_ns", 0))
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

    def cleanup_prefix(self) -> int:
        if not self._prefix:
            raise PermissionError("cleanup requires a non-empty prefix")
        removed = 0
        topics_col = self._client.collection(f"{self._prefix}topics")
        for topic_doc in topics_col.list_documents():
            for msg_doc in topic_doc.collection("messages").list_documents():
                msg_doc.delete()
                removed += 1
            topic_doc.delete()
            removed += 1
        cfg = self._config_ref()
        if cfg.get().exists:
            cfg.delete()
            removed += 1
        with self._lock:
            self._cached_hash = None
            self._cached_at = 0.0
        return removed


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

        if (
            parsed.path == "/_cleanup"
            and self.server.allow_cleanup
            and (isinstance(self.server.store, MemoryStore) or getattr(self.server.store, "_prefix", ""))
        ):
            if not self._authorize():
                return
            removed = self.server.store.cleanup_prefix()
            return self._json(200, {"ok": True, "removed": removed})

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

        new_hash = sha256_hex(payload["token"])
        old_token = extract_bearer(self.headers)
        old_hash = sha256_hex(old_token) if old_token else None
        status = self.server.store.claim(new_hash, old_hash)
        if status in ("claimed", "rotated"):
            return self._json(200, {"ok": True, "status": status})
        if status == "already_claimed":
            return self._json(409, {"error": "already_claimed"})
        return self._json(401, {"error": "unauthorized"})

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
            # Drain at most a small buffer before closing so clients read the 413 cleanly.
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

    def __init__(self, server_address, store, allow_cleanup: bool = False):
        super().__init__(server_address, RelayHandler)
        self.store = store
        self.allow_cleanup = allow_cleanup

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


def create_server(host: str = "127.0.0.1", port: int = 0, store=None, allow_cleanup: bool = False) -> RelayHTTPServer:
    return RelayHTTPServer((host, port), store or build_default_store(), allow_cleanup=allow_cleanup)


def main():
    port = int(os.environ.get("PORT") or "8080")
    host = "0.0.0.0" if os.environ.get("K_SERVICE") else (os.environ.get("HOST") or "127.0.0.1")
    allow_cleanup = os.environ.get("RELAY_ALLOW_CLEANUP") == "1"
    server = create_server(host=host, port=port, allow_cleanup=allow_cleanup)
    print(f"Relay listening on http://localhost:{server.server_address[1]}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
