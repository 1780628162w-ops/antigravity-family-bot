#!/usr/bin/env python3
"""Runs the full unittest suite in parallel across isolated worker processes."""

from __future__ import annotations

import concurrent.futures
import io
import os
import sys
import time
import unittest
from pathlib import Path

TEST_DIR = Path(__file__).resolve().parent
ROOT_DIR = TEST_DIR.parent
for p in (str(ROOT_DIR), str(TEST_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)


def collect_ids(suite: unittest.TestSuite) -> list[str]:
    ids: list[str] = []
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            ids.extend(collect_ids(item))
        else:
            ids.append(item.id())
    return ids


def run_one(test_id: str) -> tuple[str, float, bool, str]:
    t0 = time.monotonic()
    buf = io.StringIO()
    suite = unittest.defaultTestLoader.loadTestsFromName(test_id)
    result = unittest.TextTestRunner(stream=buf, verbosity=0).run(suite)
    return test_id, time.monotonic() - t0, result.wasSuccessful(), buf.getvalue()


def main() -> int:
    discovered = unittest.defaultTestLoader.discover(str(TEST_DIR))
    test_ids = collect_ids(discovered)
    workers = int(os.environ.get("TEST_WORKERS") or min(4, os.cpu_count() or 4))
    t0 = time.monotonic()
    failures: list[tuple[str, str]] = []
    with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(run_one, tid) for tid in test_ids]
        for fut in concurrent.futures.as_completed(futures):
            tid, dt, ok, out = fut.result()
            status = "ok" if ok else "FAIL"
            print(f"{tid} ... {status} ({dt:.2f}s)", flush=True)
            if not ok:
                failures.append((tid, out))
    total = time.monotonic() - t0
    print("-" * 70)
    print(f"Ran {len(test_ids)} tests across {workers} workers in {total:.2f}s")
    if failures:
        for tid, out in failures:
            print(f"\n=== FAILURE: {tid} ===\n{out}")
        return 1
    print("OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
