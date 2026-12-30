#!/usr/bin/env python3
"""Local end-to-end smoke test for the self-hosted family relay."""

from __future__ import annotations

import json
import secrets
import sys
import threading
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import main as relay_main  # noqa: E402


def request(url: str, method: str = "GET", body: bytes | None = None, token: str | None = None) -> tuple[int, str]:
    headers = {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if body is not None:
        headers["Content-Type"] = "text/plain; charset=utf-8"
    req = urllib.request.Request(url, data=body, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return resp.status, resp.read().decode("utf-8")
    except urllib.error.HTTPError as err:
        return err.code, err.read().decode("utf-8")


def run_smoke(base_url: str, claim_secret: str = ""):
    base = base_url.rstrip("/")

    # 1. Health check works without token even before claim.
    code, body = request(f"{base}/_health")
    assert code == 200 and body.strip() == "ok", (code, body)

    # 2. Unclaimed relay rejects reads and writes with 403.
    code, _ = request(f"{base}/topicA/json?poll=1&since=all", token="anything12345")
    assert code == 403, f"expected 403 before claim, got {code}"
    code, _ = request(f"{base}/topicA", method="POST", body=b"hello", token="anything12345")
    assert code == 403, f"expected 403 before claim, got {code}"

    # 3. With CLAIM_SECRET configured, missing or wrong secret gets 401 and leaves relay unclaimed.
    tok1 = secrets.token_urlsafe(24)
    tok2 = secrets.token_urlsafe(24)
    if claim_secret:
        code, _ = request(f"{base}/_claim", method="POST", body=json.dumps({"token": tok1}).encode())
        assert code == 401, f"expected 401 without claim secret, got {code}"
        code, _ = request(f"{base}/_claim", method="POST", body=json.dumps({"token": tok1, "claim": "wrong"}).encode())
        assert code == 401, f"expected 401 with wrong claim secret, got {code}"
        code, _ = request(f"{base}/topicA/json?poll=1&since=all", token=tok1)
        assert code == 403, f"expected relay to remain unclaimed (403), got {code}"

    # 4. First valid claim succeeds; any subsequent claim gets 409 (no rotation even with current Bearer token).
    claim_body = {"token": tok1, **({"claim": claim_secret} if claim_secret else {})}
    code, body = request(f"{base}/_claim", method="POST", body=json.dumps(claim_body).encode())
    assert code == 200 and json.loads(body)["status"] == "claimed", (code, body)

    dup_body = {"token": tok2, **({"claim": claim_secret} if claim_secret else {})}
    code, _ = request(f"{base}/_claim", method="POST", body=json.dumps(dup_body).encode())
    assert code == 409, f"expected 409 on duplicate claim, got {code}"
    code, _ = request(f"{base}/_claim", method="POST", body=json.dumps(dup_body).encode(), token=tok1)
    assert code == 409, f"expected 409 even with current Bearer token, got {code}"

    # 5. Missing or wrong token gets 401 once claimed.
    code, _ = request(f"{base}/topicA/json?poll=1&since=all")
    assert code == 401, code
    code, _ = request(f"{base}/topicA", method="POST", body=b"hi", token="wrong-token-123")
    assert code == 401, code

    # 6. Publish and poll across multiple topics + since=latest.
    t1 = f"smokeA_{secrets.token_hex(4)}"
    t2 = f"smokeB_{secrets.token_hex(4)}"
    for payload in ("first", "second"):
        code, body = request(f"{base}/{t1}", method="POST", body=payload.encode(), token=tok1)
        assert code == 200 and json.loads(body)["message"] == payload, (code, body)
    code, body = request(f"{base}/{t2}", method="POST", body=b"third", token=tok1)
    assert code == 200 and json.loads(body)["topic"] == t2, (code, body)

    code, body = request(f"{base}/{t1},{t2}/json?poll=1&since=12h", token=tok1)
    assert code == 200, (code, body)
    got = [json.loads(line)["message"] for line in body.splitlines() if line.strip()]
    assert got == ["first", "second", "third"], got

    code, body = request(f"{base}/{t1}/json?poll=1&since=latest", token=tok1)
    assert code == 200, (code, body)
    latest = [json.loads(line)["message"] for line in body.splitlines() if line.strip()]
    assert latest == ["second"], latest

    print(f"Smoke test passed against {base}")


def main():
    for secret in ("", "local-claim-secret-xyz"):
        server = relay_main.create_server("127.0.0.1", 0, store=relay_main.MemoryStore(), claim_secret=secret)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            run_smoke(f"http://127.0.0.1:{server.server_address[1]}", claim_secret=secret)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    main()
