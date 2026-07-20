"""Run a bounded local API reliability probe without printing credentials."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import sys
import time
from collections import Counter
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
for candidate in (ROOT, Path("/app")):
    if candidate.exists() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))


def _local_api_key() -> str | None:
    try:
        from grok2api.admin.apikeys import list_keys

        for item in list_keys():
            if item.get("enabled") and item.get("secret"):
                return str(item["secret"])
    except Exception:
        return None
    return None


def _percentile(values: list[float], fraction: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, int(len(ordered) * fraction)))
    return round(ordered[index], 1)


async def _one(
    client,
    semaphore: asyncio.Semaphore,
    *,
    url: str,
    headers: dict[str, str],
    model: str,
    stream: bool,
) -> dict:
    body = {
        "model": model,
        "messages": [{"role": "user", "content": "Return exactly OK."}],
        "stream": stream,
        "max_tokens": 8,
        "temperature": 0,
    }
    async with semaphore:
        started = time.perf_counter()
        first_event_ms = None
        try:
            if stream:
                async with client.stream("POST", url, headers=headers, json=body) as response:
                    status = int(response.status_code)
                    async for line in response.aiter_lines():
                        if first_event_ms is None and line.startswith("data:"):
                            first_event_ms = (time.perf_counter() - started) * 1000.0
                    latency_ms = (time.perf_counter() - started) * 1000.0
            else:
                response = await client.post(url, headers=headers, json=body)
                status = int(response.status_code)
                latency_ms = (time.perf_counter() - started) * 1000.0
            return {
                "status": status,
                "latency_ms": latency_ms,
                "first_event_ms": first_event_ms,
            }
        except Exception as exc:  # noqa: BLE001
            return {
                "status": 0,
                "latency_ms": (time.perf_counter() - started) * 1000.0,
                "error": type(exc).__name__,
            }


async def _run(args, api_key: str | None) -> dict:
    import httpx

    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
    semaphore = asyncio.Semaphore(max(1, args.concurrency))
    timeout = httpx.Timeout(args.timeout, connect=min(10.0, args.timeout))
    limits = httpx.Limits(
        max_connections=max(8, args.concurrency * 2),
        max_keepalive_connections=max(4, args.concurrency),
    )
    async with httpx.AsyncClient(timeout=timeout, limits=limits) as client:
        results = await asyncio.gather(
            *[
                _one(
                    client,
                    semaphore,
                    url=args.url,
                    headers=headers,
                    model=args.model,
                    stream=args.stream,
                )
                for _ in range(max(1, args.requests))
            ]
        )
    latencies = [float(item["latency_ms"]) for item in results]
    first_events = [
        float(item["first_event_ms"])
        for item in results
        if item.get("first_event_ms") is not None
    ]
    return {
        "requests": len(results),
        "concurrency": max(1, args.concurrency),
        "stream": bool(args.stream),
        "status_counts": dict(Counter(str(item["status"]) for item in results)),
        "error_counts": dict(Counter(item["error"] for item in results if item.get("error"))),
        "latency_median_ms": round(statistics.median(latencies), 1),
        "latency_p95_ms": _percentile(latencies, 0.95),
        "first_event_median_ms": round(statistics.median(first_events), 1)
        if first_events
        else None,
        "first_event_p95_ms": _percentile(first_events, 0.95),
    }


def main() -> int:
    from grok2api.config import DEFAULT_MODEL

    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:3000/v1/chat/completions")
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--requests", type=int, default=8)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--timeout", type=float, default=120.0)
    parser.add_argument("--stream", action="store_true")
    parser.add_argument("--api-key", default=os.getenv("GROK2API_PROBE_API_KEY"))
    parser.add_argument("--use-local-key-store", action="store_true")
    args = parser.parse_args()
    api_key = args.api_key or (_local_api_key() if args.use_local_key_store else None)
    result = asyncio.run(_run(args, api_key))
    print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
    return 0 if set(result["status_counts"]) <= {"200"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
