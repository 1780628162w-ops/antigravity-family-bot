import datetime
import json
import secrets
import sys
import threading
import unittest
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
if str(PROJECT) not in sys.path:
    sys.path.insert(0, str(PROJECT))

from relay import main as relay_main  # noqa: E402


def serve(test, server):
    """Runs a test HTTP server until the test ends, and returns its base URL."""
    threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
    test.addCleanup(server.server_close)
    test.addCleanup(server.shutdown)
    return f"http://127.0.0.1:{server.server_address[1]}"


class FakeSnap:
    def __init__(self, data: dict | None):
        self._data = dict(data) if data is not None else None
        self.exists = data is not None

    def to_dict(self):
        return dict(self._data) if self._data is not None else None


class FakeQuery:
    def __init__(self, docs: list[dict]):
        self._docs = docs

    def where(self, *, filter):
        assert filter.op_string == ">=" and -2**63 <= filter.value < 2**63
        return FakeQuery([d for d in self._docs if d.get(filter.field_path, 0) >= filter.value])

    def order_by(self, field: str, direction: str = "ASCENDING"):
        return FakeQuery(sorted(self._docs, key=lambda d: d.get(field, 0), reverse=direction == "DESCENDING"))

    def limit(self, count: int):
        return FakeQuery(self._docs[:count])

    def stream(self):
        return [FakeSnap(d) for d in self._docs]


class FakeDocRef:
    def __init__(self, store: dict, path: str):
        self._store, self._path = store, path

    def get(self, transaction=None):
        return FakeSnap(self._store.get(self._path))

    def set(self, data: dict):
        self._store[self._path] = dict(data)

    def collection(self, name: str):
        return FakeColRef(self._store, f"{self._path}/{name}")


class FakeColRef:
    def __init__(self, store: dict, prefix: str):
        self._store, self._prefix = store, prefix

    def document(self, doc_id: str):
        return FakeDocRef(self._store, f"{self._prefix}/{doc_id}")

    def where(self, **kwargs):
        head = self._prefix + "/"
        docs = [v for k, v in self._store.items() if k.startswith(head) and "/" not in k[len(head):]]
        return FakeQuery(docs).where(**kwargs)


class FakeTransaction:
    def __init__(self, lock: threading.Lock):
        self.lock = lock

    def set(self, ref: FakeDocRef, data: dict):
        ref.set(data)


class FakeFieldFilter:
    def __init__(self, field_path: str, op_string: str, value):
        self.field_path, self.op_string, self.value = field_path, op_string, value


class FakeFirestoreClient:
    def __init__(self, database=None):
        self.docs: dict[str, dict] = {}
        self._lock = threading.Lock()

    def collection(self, name: str):
        return FakeColRef(self.docs, name)

    def transaction(self):
        return FakeTransaction(self._lock)


class FakeFirestoreModule:
    Client = FakeFirestoreClient
    FieldFilter = FakeFieldFilter

    @staticmethod
    def transactional(fn):
        def wrapped(tx: FakeTransaction):
            with tx.lock:
                return fn(tx)
        return wrapped


class RelayTest(unittest.TestCase):
    def setUp(self):
        self.now = 1_770_000_000.0
        self.store = relay_main.MemoryStore(clock=lambda: self.now)
        self.base = serve(self, relay_main.create_server(store=self.store))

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
            with err:
                return err.code, err.read().decode("utf-8")

    def claim(self, tok: str, base: str | None = None, bearer: str | None = None, **extra) -> int:
        return self.req("/_claim", "POST", json.dumps({"token": tok, **extra}).encode(), token=bearer, base=base)[0]

    def messages(self, path: str, tok: str) -> list[str]:
        code, body = self.req(path, token=tok)
        self.assertEqual(code, 200)
        return [json.loads(line)["message"] for line in body.splitlines()]

    def test_health_requires_no_token_before_and_after_claim(self):
        self.assertEqual(self.req("/_health"), (200, "ok\n"))
        self.assertEqual(self.claim(secrets.token_urlsafe(24)), 200)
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
        barrier = threading.Barrier(10)

        def try_claim(candidate: str):
            barrier.wait()
            return self.claim(candidate)

        with ThreadPoolExecutor(10) as pool:
            results = list(pool.map(try_claim, tokens))
        self.assertEqual(sorted(results), [200] + [409] * 9)
        tok1 = tokens[results.index(200)]

        # Once claimed, any repeat /_claim is rejected with 409, even with the active member Bearer token.
        tok2 = secrets.token_urlsafe(24)
        self.assertEqual(self.claim(tok2), 409)
        self.assertEqual(self.claim(tok2, bearer="wrong-old-token"), 409)
        self.assertEqual(self.claim(tok2, bearer=tok1), 409)
        self.assertEqual(self.req("/topic1", "POST", b"still-valid", token=tok1)[0], 200)
        self.assertEqual(self.req("/topic1/json?poll=1&since=all", token=tok2)[0], 401)

    def test_claim_secret_required(self):
        base = serve(self, relay_main.create_server(store=relay_main.MemoryStore(), claim_secret="deploy-secret-99"))
        tok = secrets.token_urlsafe(24)
        # Missing or wrong claim secret returns 401 and leaves the relay unclaimed (403 on data endpoints).
        self.assertEqual(self.claim(tok, base=base), 401)
        self.assertEqual(self.claim(tok, base=base, claim="wrong"), 401)
        self.assertEqual(self.claim(tok, base=base, claim=123), 401)
        self.assertEqual(self.req("/t1/json?poll=1&since=all", token=tok, base=base)[0], 403)

        # Correct claim secret succeeds once; second attempt returns 409.
        self.assertEqual(self.claim(tok, base=base, claim="deploy-secret-99"), 200)
        self.assertEqual(self.claim(tok, base=base, claim="deploy-secret-99"), 409)
        self.assertEqual(self.req("/t1", "POST", b"ok", token=tok, base=base)[0], 200)

    def test_publish_and_poll_multi_topic_ndjson_and_since_modes(self):
        tok = secrets.token_urlsafe(24)
        self.assertEqual(self.claim(tok), 200)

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
        self.assertEqual([(r["topic"], r["message"]) for r in map(json.loads, body.splitlines())], [
            ("t1", '{"use":[[0,"gemini",1,100,0,10]]}'),
            ("t2", "msg-t2"),
            ("t1", "msg-t1-later"),
        ])

        # since=<unix_sec> is inclusive.
        self.assertEqual(self.messages("/t1,t2/json?poll=1&since=1770003700", tok), ["msg-t2", "msg-t1-later"])

        # since=1h excludes messages strictly older than 1 hour (3601s ago) while keeping recent ones.
        self.now = 1_770_007_301.0
        self.assertEqual(self.messages("/t1,t2/json?poll=1&since=1h", tok), ["msg-t1-later"])

        # since=latest returns strictly the newest message even when multiple landed in the same second.
        self.assertEqual(self.messages("/t1-pause/json?poll=1&since=latest", tok), ["{}"])

    def test_twelve_hour_retention_cutoff(self):
        tok = secrets.token_urlsafe(24)
        self.claim(tok)

        self.now = 1_770_000_000.0
        self.req("/t1", "POST", b"expired-soon", token=tok)
        self.now += 6 * 3600
        self.req("/t1", "POST", b"still-fresh", token=tok)
        self.now += 6 * 3600 + 1  # T0 + 12h + 1s

        for query in ("since=all", "since=24h", "since=0", "since=latest"):
            self.assertEqual(self.messages(f"/t1/json?poll=1&{query}", tok), ["still-fresh"])

    def test_topic_validation_body_size_limits_and_poll_validation(self):
        tok = secrets.token_urlsafe(24)
        self.claim(tok)

        # Reserved / malformed topics and removed /_cleanup endpoint.
        for bad_path in ("/_health", "/bad..dot", "/" + "a" * 65, "/bad$char"):
            self.assertEqual(self.req(bad_path, "POST", b"x", token=tok)[0], 400)
        self.assertEqual(self.req("/nested/path", "POST", b"x", token=tok)[0], 404)

        many = ",".join(f"t{i}" for i in range(31))
        self.assertEqual(self.req(f"/{many}/json?poll=1&since=all", token=tok)[0], 400)
        for query in ("/_health/json?poll=1&since=all", "/_claim/json?poll=1&since=all", "/t1/json?poll=0&since=all",
                      "/t1/json?poll=1&since=bogus", "/t1/json?poll=1&since=9999999999", "/t1/json?poll=1&since=99999999999",
                      "/t1/json?poll=1&since=1234567890123", "/t1/json?poll=1&since=1000000h"):
            self.assertEqual(self.req(query, token=tok)[0], 400, query)

        # 4096 bytes accepted; 4097 bytes rejected with 413; base64url topic starting with '_' accepted.
        self.assertEqual(self.req("/t1", "POST", b"a" * 4096, token=tok)[0], 200)
        self.assertEqual(self.req("/t1", "POST", b"a" * 4097, token=tok)[0], 413)
        underscore_topic = "_" + "A" * 31
        self.assertEqual(self.req(f"/{underscore_topic}", "POST", b"ok", token=tok)[0], 200)
        self.assertEqual(self.req(f"/{underscore_topic}/json?poll=1&since=latest", token=tok)[0], 200)

    def test_firestore_store_logic_with_fake_client(self):
        fs_store = relay_main.FirestoreStore(FakeFirestoreModule, prefix="smoke_", clock=lambda: self.now)
        reads = []
        config = fs_store._config
        fs_store._config = lambda: reads.append(1) or config()

        h1 = relay_main.sha256_hex("token-one-12345")
        h2 = relay_main.sha256_hex("token-two-67890")
        self.assertEqual(fs_store.verify_token(h1), "unclaimed")
        self.assertTrue(fs_store.claim(h1))
        self.assertFalse(fs_store.claim(h2))
        self.assertEqual(fs_store.verify_token(h1), "ok")
        reads.clear()
        for _ in range(20):  # Wrong tokens from the internet must not cost a Firestore read each.
            self.assertEqual(fs_store.verify_token(h2), "unauthorized")
        self.assertEqual(reads, [])

        fs_store.publish("sam", "first")
        m2 = fs_store.publish("sam", "second")
        stored_doc = fs_store._client.docs[f"smoke_topics/sam/messages/{m2['id']}"]
        self.assertIsInstance(stored_doc["expire_at"], datetime.datetime)
        self.assertEqual(stored_doc["expire_at"].tzinfo, datetime.timezone.utc)

        self.assertEqual([m["message"] for m in fs_store.poll(["sam"], 0)], ["first", "second"])
        self.assertEqual([m["message"] for m in fs_store.poll(["sam"], None)], ["second"])


if __name__ == "__main__":
    unittest.main()
