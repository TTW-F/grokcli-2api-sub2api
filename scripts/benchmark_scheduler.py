"""Measure the in-process large-pool scheduling path without network I/O."""

from __future__ import annotations

import argparse
import random
import statistics
import sys
import time
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from grok2api.pool import account_pool
from grok2api.pool.auth import GrokCredentials


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(len(ordered) * fraction)))
    return ordered[index]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--accounts", type=int, default=1000)
    parser.add_argument("--iterations", type=int, default=300)
    args = parser.parse_args()
    account_count = max(10, args.accounts)
    iterations = max(20, args.iterations)

    random.seed(17)
    credentials = [
        GrokCredentials(token=f"token-{index}", auth_key=f"account-{index}")
        for index in range(account_count)
    ]
    state = {
        credential.auth_key: {
            "enabled": True,
            "pool_status": "normal",
            "request_count": index % 31,
            "success_count": 100,
            "fail_count": index % 3,
            "consecutive_fails": 0,
        }
        for index, credential in enumerate(credentials)
    }
    inflight = {
        credential.auth_key: index % 4
        for index, credential in enumerate(credentials)
    }
    quality = {
        credential.auth_key: {
            "error_ewma": (index % 5) / 20,
            "ttft_ewma": 800 + (index % 13) * 100,
            "samples": 10,
            "updated_at": time.time(),
        }
        for index, credential in enumerate(credentials)
    }

    timings: list[float] = []
    heads: set[str] = set()
    with patch.object(account_pool, "get_account_mode", return_value="least_used"), patch.object(
        account_pool, "list_live_credentials", return_value=credentials
    ), patch.object(
        account_pool, "get_cached_account_pool_state", return_value=state
    ), patch.object(
        account_pool,
        "_load_scheduler_hints",
        return_value=(inflight, {}, quality, {}),
    ), patch.object(
        account_pool, "_try_reserve_account_pick", return_value=True
    ), patch.object(account_pool, "_ensure_multi_account_layout"):
        account_pool.try_acquire_sequence(max_attempts=6)
        for _ in range(iterations):
            started = time.perf_counter()
            chain = account_pool.try_acquire_sequence(max_attempts=6)
            timings.append((time.perf_counter() - started) * 1000.0)
            if chain:
                heads.add(chain[0].auth_key or "")
            if len({item.auth_key for item in chain}) != len(chain):
                raise RuntimeError("scheduler returned duplicate accounts")

    print(
        f"accounts={account_count} iterations={iterations} "
        f"median_ms={statistics.median(timings):.3f} "
        f"p95_ms={percentile(timings, 0.95):.3f} "
        f"max_ms={max(timings):.3f} distinct_heads={len(heads)}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
