import datetime
import json
import secrets
import sys
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
if str(PROJECT) not in sys.path:
    sys.path.insert(0, str(PROJECT))

from relay import main as relay_main  # noqa: E402


class FakeSnap:
    def __init__(self, doc_id: str, data: dict | None):
        self.id = doc_id
        self._data = dict(data) if data is not None else None
        self.exists = data is not None

    def to_dict(self):
        return dict(self._data) if self._data is not None else None


class FakeQuery:
    def __init__(self, docs: list[tuple[str, dict]]):
        self._docs = docs

    def where(self, field=None, op=None, value=None, *, filter=None):
        if filter is not None:
            field, op, value = filter.field_path, filter.op_string, filter.value
        assert op == ">="
        return FakeQuery([(doc_id, d) for doc_id, d in self._docs if d.get(field, 0) >= value])

    def order_by(self, field: str, direction: str = "ASCENDING"):
        rev = direction == "DESCENDING"
        return FakeQuery(sorted(self._docs, key=lambda item: item[1].get(field, 0), reverse=rev))

    def limit(self, count: int):
        return FakeQuery(self._docs[:count])

    def stream(self):
        return [FakeSnap(doc_id, d) for doc_id, d in self._docs]


class FakeDocRef:
    def __init__(self, store: dict, path: str):
        self._store = store
        self._path = path
        self.id = path.rsplit("/", 1)[-1]

    def get(self, transaction=None):
        return FakeSnap(self.id, self._store.get(self._path))

    def set(self, data: dict):
        self._store[self._path] = dict(data)

    def update(self, fields: dict):
        self._store.setdefault(self._path, {}).update(fields)

    def delete(self):
        self._store.pop(self._path, None)

    def collection(self, name: str):
        return FakeColRef(self._store, f"{self._path}/{name}")


class FakeColRef:
    def __init__(self, store: dict, prefix: str):
        self._store = store
        self._prefix = prefix

    def document(self, doc_id: str):
        return FakeDocRef(self._store, f"{self._prefix}/{doc_id}")

    def _direct_docs(self) -> list[tuple[str, dict]]:
        head = self._prefix + "/"
        out = []
        for key, val in list(self._store.items()):
            if key.startswith(head):
                rest = key[len(head):]
                if "/" not in rest:
                    out.append((rest, val))
        return out

    def where(self, *args, **kwargs):
        return FakeQuery(self._direct_docs()).where(*args, **kwargs)

    def list_documents(self):
        head = self._prefix + "/"
        seen = set()
        refs = []
        for key in list(self._store):
            if key.startswith(head):
                doc_id = key[len(head):].split("/", 1)[0]
                if doc_id not in seen:
                    seen.add(doc_id)
                    refs.append(FakeDocRef(self._store, f"{self._prefix}/{doc_id}"))
        return refs


class FakeTransaction:
    def __init__(self, lock: threading.Lock):
        self._lock = lock

    def set(self, ref: FakeDocRef, data: dict):
        ref.set(data)

    def update(self, ref: FakeDocRef, data: dict):
        ref.update(data)


class FakeFirestoreModule:
    class Query:
        ASCENDING = "ASCENDING"
        DESCENDING = "DESCENDING"

    @staticmethod
    def transactional(fn):
        def wrapped(tx: FakeTransaction):
            with tx._lock:
                return fn(tx)
        return wrapped


class FakeFieldFilter:
    def __init__(self, field_path: str, op_string: str, value):
        self.field_path = field_path
        self.op_string = op_string
        self.value = value


class FakeFirestoreClient:
    def __init__(self):
        self.docs: dict[str, dict] = {}
        self._lock = threading.Lock()

    def collection(self, name: str):
        return FakeColRef(self.docs, name)

    def transaction(self):
        return FakeTransaction(self._lock)


class RelayTest(unittest.TestCase):
    def setUp(self):
        self.now = 1_770_000_000.0
        self.store = relay_main.MemoryStore(clock=lambda: self.now)
        self.server = relay_main.create_server("127.0.0.1", 0, store=self.store, claim_secret="")
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.base = f"http://127.0.0.1:{self.server.server_address[1]}"

    def req(self, path: str, method: str = "GET", body: bytes | None = None, token: str | None = None,
            headers: dict | None = None, base: str | None = None) -> tuple[int, str]:
        hdrs = dict(headers or {})
        if token is not None:
            hdrs["Authorization"] = f"Bearer {token}"
        req = urllib.request.Request(f"{base or self.base}{path}", data=body, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return resp.status, resp.read().decode("utf-8")
        except urllib.error.HTTPError as err:
            return err.code, err.read().decode("utf-8")

    def test_health_requires_no_token_before_and_after_claim(self):
        code, body = self.req("/_health")
        self.assertEqual((code, body), (200, "ok\n"))

        tok = secrets.token_urlsafe(24)
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok}).encode())[0], 200)
        self.assertEqual(self.req("/_health"), (200, "ok\n"))
        self.assertEqual(self.req("/_health", token="wrong-token-123"), (200, "ok\n"))

    def test_unclaimed_rejects_traffic_and_first_claim_cannot_be_rotated(self):
        # Before claiming, every read or write gets 403 regardless of Authorization header.
        self.assertEqual(self.req("/topic1/json?poll=1&since=all")[0], 403)
        self.assertEqual(self.req("/topic1/json?poll=1&since=all", token="some-token-123")[0], 403)
        self.assertEqual(self.req("/topic1", "POST", b"hello", token="some-token-123")[0], 403)

        # Invalid claim payloads are rejected with 400 and leave the relay unclaimed.
        for bad in (b"not-json", b"[]", b"{}", b'{"token":"short"}', b'{"token":"bad token with spaces"}'):
            self.assertEqual(self.req("/_claim", "POST", bad)[0], 400)
        self.assertEqual(self.req("/topic1/json?poll=1&since=all", token="some-token-123")[0], 403)

        # Concurrent first-claim race: 10 threads try to claim simultaneously; exactly 1 wins (200), 9 get 409.
        tokens = [f"candidate-token-{i:02d}-{secrets.token_hex(4)}" for i in range(10)]
        results: list[tuple[int, str]] = []
        barrier = threading.Barrier(10)
        lock = threading.Lock()

        def try_claim(candidate: str):
            barrier.wait()
            status, _ = self.req("/_claim", "POST", json.dumps({"token": candidate}).encode())
            with lock:
                results.append((status, candidate))

        threads = [threading.Thread(target=try_claim, args=(t,)) for t in tokens]
        for th in threads:
            th.start()
        for th in threads:
            th.join()

        winners = [tok for status, tok in results if status == 200]
        losers = [status for status, _ in results if status != 200]
        self.assertEqual(len(winners), 1)
        self.assertEqual(losers, [409] * 9)
        tok1 = winners[0]

        # Once claimed, any repeat /_claim is rejected with 409 — even with the active member Bearer token.
        tok2 = secrets.token_urlsafe(24)
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok2}).encode())[0], 409)
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok2}).encode(), token="wrong-old-token")[0], 409)
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok2}).encode(), token=tok1)[0], 409)
        self.assertEqual(self.req("/topic1", "POST", b"still-valid", token=tok1)[0], 200)
        self.assertEqual(self.req("/topic1/json?poll=1&since=all", token=tok2)[0], 401)

    def test_claim_secret_required(self):
        srv = relay_main.create_server("127.0.0.1", 0, store=relay_main.MemoryStore(), claim_secret="deploy-secret-99")
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        base = f"http://127.0.0.1:{srv.server_address[1]}"

        tok = secrets.token_urlsafe(24)
        # Missing or wrong claim secret returns 401 and leaves the relay unclaimed (403 on data endpoints).
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok}).encode(), base=base)[0], 401)
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok, "claim": "wrong"}).encode(), base=base)[0], 401)
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok, "claim": 123}).encode(), base=base)[0], 401)
        self.assertEqual(self.req("/t1/json?poll=1&since=all", token=tok, base=base)[0], 403)

        # Correct claim secret succeeds once; second attempt returns 409.
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok, "claim": "deploy-secret-99"}).encode(), base=base)[0], 200)
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok, "claim": "deploy-secret-99"}).encode(), base=base)[0], 409)
        self.assertEqual(self.req("/t1", "POST", b"ok", token=tok, base=base)[0], 200)

    def test_publish_and_poll_multi_topic_ndjson_and_since_modes(self):
        tok = secrets.token_urlsafe(24)
        self.assertEqual(self.req("/_claim", "POST", json.dumps({"token": tok}).encode())[0], 200)

        # Missing, wrong, or non-Bearer auth headers get 401.
        self.assertEqual(self.req("/t1", "POST", b"x")[0], 401)
        self.assertEqual(self.req("/t1", "POST", b"x", token="wrong-token-000")[0], 401)
        self.assertEqual(self.req("/t1", "POST", b"x", headers={"Authorization": f"Basic {tok}"})[0], 401)

        # Publish multiple messages across topics, including same-second messages on t1-pause.
        self.now = 1_770_000_100.0
        c1, b1 = self.req("/t1", "POST", b'{"use":[[0,"gemini",1,100,0,10]]}', token=tok)
        self.assertEqual(c1, 200)
        m1 = json.loads(b1)
        self.assertEqual((m1["event"], m1["topic"], m1["time"]), ("message", "t1", 1_770_000_100))
        self.assertTrue(m1["id"])

        self.req("/t1-pause", "POST", b'{"gemini":{"until":1900000000}}', token=tok)
        self.req("/t1-pause", "POST", b"{}", token=tok)  # Same unix second!

        self.now = 1_770_003_700.0  # +1 hour
        self.req("/t2", "POST", b"msg-t2", token=tok)
        self.req("/t3", "POST", b"msg-t3", token=tok)
        self.now = 1_770_007_300.0  # +2 hours
        self.req("/t1", "POST", b"msg-t1-later", token=tok)

        # Multi-topic poll (and duplicate topic in URL) returns ordered NDJSON without duplicates.
        code, body = self.req("/t1,t2,t1/json?poll=1&since=12h", token=tok)
        self.assertEqual(code, 200)
        rows = [json.loads(line) for line in body.splitlines()]
        self.assertEqual([(r["topic"], r["message"]) for r in rows], [
            ("t1", '{"use":[[0,"gemini",1,100,0,10]]}'),
            ("t2", "msg-t2"),
            ("t1", "msg-t1-later"),
        ])

        # since=<unix_sec> is inclusive.
        code, body = self.req("/t1,t2/json?poll=1&since=1770003700", token=tok)
        self.assertEqual(code, 200)
        self.assertEqual([json.loads(line)["message"] for line in body.splitlines()], ["msg-t2", "msg-t1-later"])

        # since=1h excludes messages strictly older than 1 hour (3601s ago) while keeping recent ones.
        self.now = 1_770_007_301.0
        code, body = self.req("/t1,t2/json?poll=1&since=1h", token=tok)
        self.assertEqual(code, 200)
        self.assertEqual([json.loads(line)["message"] for line in body.splitlines()], ["msg-t1-later"])

        # since=latest returns strictly the newest message even when multiple landed in the same second.
        code, body = self.req("/t1-pause/json?poll=1&since=latest", token=tok)
        self.assertEqual(code, 200)
        self.assertEqual([json.loads(line)["message"] for line in body.splitlines()], ["{}"])

    def test_twelve_hour_retention_cutoff(self):
        tok = secrets.token_urlsafe(24)
        self.req("/_claim", "POST", json.dumps({"token": tok}).encode())

        self.now = 1_770_000_000.0
        self.req("/t1", "POST", b"expired-soon", token=tok)
        self.now += 6 * 3600
        self.req("/t1", "POST", b"still-fresh", token=tok)
        self.now += 6 * 3600 + 1  # T0 + 12h + 1s

        for query in ("since=all", "since=24h", "since=0", "since=latest"):
            code, body = self.req(f"/t1/json?poll=1&{query}", token=tok)
            self.assertEqual(code, 200)
            self.assertEqual([json.loads(line)["message"] for line in body.splitlines()], ["still-fresh"])

    def test_topic_validation_body_size_limits_and_poll_validation(self):
        tok = secrets.token_urlsafe(24)
        self.req("/_claim", "POST", json.dumps({"token": tok}).encode())

        # Reserved / malformed topics and removed /_cleanup endpoint.
        for bad_path in ("/_health", "/bad..dot", "/" + "a" * 65, "/bad$char"):
            self.assertEqual(self.req(bad_path, "POST", b"x", token=tok)[0], 400)
        self.assertEqual(self.req("/nested/path", "POST", b"x", token=tok)[0], 404)

        many = ",".join(f"t{i}" for i in range(31))
        self.assertEqual(self.req(f"/{many}/json?poll=1&since=all", token=tok)[0], 400)
        self.assertEqual(self.req("/_health/json?poll=1&since=all", token=tok)[0], 400)
        self.assertEqual(self.req("/_claim/json?poll=1&since=all", token=tok)[0], 400)
        self.assertEqual(self.req("/t1/json?poll=0&since=all", token=tok)[0], 400)
        self.assertEqual(self.req("/t1/json?poll=1&since=bogus", token=tok)[0], 400)
        self.assertEqual(self.req("/t1/json?poll=1&since=1234567890123", token=tok)[0], 400)
        self.assertEqual(self.req("/t1/json?poll=1&since=1000000h", token=tok)[0], 400)

        # 4096 bytes accepted; 4097 bytes rejected with 413; base64url topic starting with '_' accepted.
        self.assertEqual(self.req("/t1", "POST", b"a" * 4096, token=tok)[0], 200)
        self.assertEqual(self.req("/t1", "POST", b"a" * 4097, token=tok)[0], 413)
        underscore_topic = "_" + "A" * 31
        self.assertEqual(self.req(f"/{underscore_topic}", "POST", b"ok", token=tok)[0], 200)
        self.assertEqual(self.req(f"/{underscore_topic}/json?poll=1&since=latest", token=tok)[0], 200)

    def test_firestore_store_logic_with_fake_client(self):
        fs_store = object.__new__(relay_main.FirestoreStore)
        fs_store._firestore = FakeFirestoreModule
        fs_store._field_filter = FakeFieldFilter
        fs_store._client = FakeFirestoreClient()
        fs_store._prefix = "smoke_"
        fs_store._clock = lambda: self.now
        fs_store._retention = relay_main.RETENTION_SECONDS
        fs_store._lock = threading.Lock()
        fs_store._last_ns = 0
        fs_store._cached_hash = None
        fs_store._cached_at = 0.0

        h1 = relay_main.sha256_hex("token-one-12345")
        h2 = relay_main.sha256_hex("token-two-67890")
        self.assertEqual(fs_store.verify_token(h1), "unclaimed")
        self.assertEqual(fs_store.claim(h1), "claimed")
        self.assertEqual(fs_store.claim(h2), "already_claimed")
        self.assertEqual(fs_store.verify_token(h1), "ok")
        self.assertEqual(fs_store.verify_token(h2), "unauthorized")

        fs_store.publish("sam", "first")
        m2 = fs_store.publish("sam", "second")
        stored_doc = fs_store._client.docs[f"smoke_topics/sam/messages/{m2['id']}"]
        self.assertIsInstance(stored_doc["expire_at"], datetime.datetime)
        self.assertEqual(stored_doc["expire_at"].tzinfo, datetime.timezone.utc)

        self.assertEqual([m["message"] for m in fs_store.poll(["sam"], "time", 0)], ["first", "second"])
        self.assertEqual([m["message"] for m in fs_store.poll(["sam"], "latest", 0)], ["second"])


if __name__ == "__main__":
    unittest.main()
