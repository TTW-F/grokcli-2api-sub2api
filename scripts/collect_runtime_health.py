"""Collect bounded, credential-free runtime reliability snapshots as JSONL."""

from __future__ import annotations

import argparse
import json
import socket
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse


ROOT = Path(__file__).resolve().parents[1]
for candidate in (ROOT, Path("/app")):
    if candidate.exists() and str(candidate) not in sys.path:
        sys.path.insert(0, str(candidate))


def _database_snapshot(window_sec: int) -> dict:
    from grok2api.store.pg import connection

    out: dict = {}
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT count(*),
                       count(*) FILTER (WHERE ok),
                       count(*) FILTER (WHERE NOT ok),
                       percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms)
                           FILTER (WHERE latency_ms IS NOT NULL),
                       percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms)
                           FILTER (WHERE latency_ms IS NOT NULL)
                FROM usage_events
                WHERE created_at >= now() - make_interval(secs => %s)
                """,
                (window_sec,),
            )
            row = cur.fetchone() or (0, 0, 0, None, None)
            out.update(
                {
                    "requests": int(row[0] or 0),
                    "ok": int(row[1] or 0),
                    "failed": int(row[2] or 0),
                    "latency_p50_ms": round(float(row[3]), 1)
                    if row[3] is not None
                    else None,
                    "latency_p95_ms": round(float(row[4]), 1)
                    if row[4] is not None
                    else None,
                }
            )
            cur.execute(
                """
                SELECT coalesce(status_code, 0), count(*)
                FROM usage_events
                WHERE created_at >= now() - make_interval(secs => %s)
                GROUP BY coalesce(status_code, 0)
                ORDER BY 1
                """,
                (window_sec,),
            )
            out["status_counts"] = {
                str(int(status or 0)): int(count or 0)
                for status, count in (cur.fetchall() or [])
            }
            cur.execute(
                """
                SELECT coalesce(nullif(detail->>'exc_type', ''), 'none'), count(*)
                FROM usage_events
                WHERE NOT ok
                  AND created_at >= now() - make_interval(secs => %s)
                GROUP BY coalesce(nullif(detail->>'exc_type', ''), 'none')
                ORDER BY count(*) DESC
                """,
                (window_sec,),
            )
            out["failure_types"] = {
                str(kind): int(count or 0) for kind, count in (cur.fetchall() or [])
            }
            cur.execute(
                """
                SELECT pool_status, count(*)
                FROM account_pool
                GROUP BY pool_status
                ORDER BY pool_status
                """
            )
            out["pool_status"] = {
                str(status or "normal"): int(count or 0)
                for status, count in (cur.fetchall() or [])
            }
    return out


def _redis_snapshot() -> dict:
    from grok2api.store.redis_client import get_client, key
    from grok2api.store.pool_redis import get_shared_transport_state

    client = get_client()
    if client is None:
        return {"available": False}
    inflight_keys = list(client.scan_iter(match=key("inflight", "*"), count=1000))
    inflight_values = client.mget(inflight_keys) if inflight_keys else []
    inflight = []
    for value in inflight_values or []:
        try:
            inflight.append(max(0, int(value or 0)))
        except (TypeError, ValueError):
            pass
    cooldown_count = sum(
        1 for _ in client.scan_iter(match=key("cooldown", "*"), count=1000)
    )
    return {
        "available": True,
        "inflight_accounts": len(inflight_keys),
        "inflight_total": sum(inflight),
        "inflight_max": max(inflight, default=0),
        "cooldown_accounts": cooldown_count,
        "quality_accounts": int(client.hlen(key("runtime", "error_ewma")) or 0),
        "ttft_accounts": int(client.hlen(key("runtime", "ttft_ewma")) or 0),
        "transport": get_shared_transport_state(),
    }


def _network_probe(url: str, timeout_sec: float) -> dict:
    parsed = urlparse(url)
    host = parsed.hostname or ""
    port = parsed.port or (443 if parsed.scheme == "https" else 80)
    out: dict = {"host": host, "port": port}
    try:
        started = time.perf_counter()
        addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        out["dns_ms"] = round((time.perf_counter() - started) * 1000.0, 1)
        out["addresses"] = sorted({str(item[4][0]) for item in addresses})[:6]
    except Exception as exc:  # noqa: BLE001
        out["dns_error"] = type(exc).__name__
        return out
    try:
        started = time.perf_counter()
        with socket.create_connection((host, port), timeout=timeout_sec):
            pass
        out["tcp_ms"] = round((time.perf_counter() - started) * 1000.0, 1)
    except Exception as exc:  # noqa: BLE001
        out["tcp_error"] = type(exc).__name__
    try:
        import httpx

        started = time.perf_counter()
        with httpx.Client(
            timeout=httpx.Timeout(timeout_sec, connect=timeout_sec),
            follow_redirects=False,
        ) as client:
            response = client.head(url)
        out["http_ms"] = round((time.perf_counter() - started) * 1000.0, 1)
        out["http_status"] = int(response.status_code)
    except Exception as exc:  # noqa: BLE001
        out["http_error"] = type(exc).__name__
    return out


def _snapshot(window_sec: int, probe_url: str, timeout_sec: float) -> dict:
    result: dict = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "window_sec": window_sec,
    }
    errors: Counter[str] = Counter()
    for name, loader in (
        ("database", lambda: _database_snapshot(window_sec)),
        ("redis", _redis_snapshot),
        ("network", lambda: _network_probe(probe_url, timeout_sec)),
    ):
        try:
            result[name] = loader()
        except Exception as exc:  # noqa: BLE001
            errors[f"{name}:{type(exc).__name__}"] += 1
            result[name] = {"error": type(exc).__name__}
    if errors:
        result["collector_errors"] = dict(errors)
    return result


def main() -> int:
    from grok2api.config import UPSTREAM_BASE

    parser = argparse.ArgumentParser()
    parser.add_argument("--duration", type=int, default=300)
    parser.add_argument("--interval", type=float, default=10.0)
    parser.add_argument("--window", type=int, default=60)
    parser.add_argument("--probe-url", default=(UPSTREAM_BASE or "").rstrip("/") + "/models")
    parser.add_argument("--probe-timeout", type=float, default=4.0)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    duration = max(1, int(args.duration))
    interval = max(1.0, float(args.interval))
    deadline = time.monotonic() + duration
    output = args.output
    if output is not None:
        output.parent.mkdir(parents=True, exist_ok=True)

    while True:
        snapshot = _snapshot(max(10, args.window), args.probe_url, args.probe_timeout)
        line = json.dumps(snapshot, ensure_ascii=False, separators=(",", ":"))
        print(line, flush=True)
        if output is not None:
            with output.open("a", encoding="utf-8") as handle:
                handle.write(line + "\n")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        time.sleep(min(interval, remaining))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
