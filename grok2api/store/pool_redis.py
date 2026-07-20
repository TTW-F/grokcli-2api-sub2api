"""Redis hot fields for account pool: cooldown, stats counters, RR index."""

from __future__ import annotations

import time
from typing import Any

from grok2api.store.redis_client import (
    get_str,
    hgetall,
    hincrby,
    hset_map,
    incr,
    key,
    redis_enabled,
    set_ex,
    delete,
)


def rr_next() -> int | None:
    """Atomically advance global round-robin cursor. None if Redis off."""
    if not redis_enabled():
        return None
    return incr(key("rr", "index"))


_TRANSPORT_FAILURE_WINDOW_SEC = 30
_TRANSPORT_BREAKER_THRESHOLD = 3
_TRANSPORT_BREAKER_TTL_SEC = 10


def note_shared_transport_failure(error_type: str = "TransportError") -> dict[str, Any]:
    """Record a cross-account connection failure and open a short breaker."""
    if not redis_enabled():
        return {}
    try:
        from grok2api.store.redis_client import get_client

        client = get_client()
        if client is None:
            return {}
        script = """
        local failures = redis.call('incr', KEYS[1])
        redis.call('expire', KEYS[1], ARGV[1])
        redis.call('hset', KEYS[2], 'type', ARGV[2], 'updated_at', ARGV[3])
        redis.call('expire', KEYS[2], ARGV[1])
        if failures >= tonumber(ARGV[4]) then
            redis.call('set', KEYS[3], failures, 'EX', ARGV[5])
        end
        return failures
        """
        failures = int(
            client.eval(
                script,
                3,
                key("transport", "failures"),
                key("transport", "last"),
                key("transport", "breaker"),
                str(_TRANSPORT_FAILURE_WINDOW_SEC),
                str(error_type or "TransportError")[:80],
                str(time.time()),
                str(_TRANSPORT_BREAKER_THRESHOLD),
                str(_TRANSPORT_BREAKER_TTL_SEC),
            )
            or 0
        )
        return {
            "failures": failures,
            "breaker_open": failures >= _TRANSPORT_BREAKER_THRESHOLD,
        }
    except Exception:
        return {}


def note_shared_transport_success() -> None:
    """Close the transport breaker after an upstream request completes."""
    if not redis_enabled():
        return
    try:
        delete(key("transport", "failures"), key("transport", "breaker"))
    except Exception:
        pass


def get_shared_transport_state() -> dict[str, Any]:
    if not redis_enabled():
        return {"available": False, "failures": 0, "breaker_open": False}
    try:
        failures = int(get_str(key("transport", "failures")) or 0)
    except (TypeError, ValueError):
        failures = 0
    breaker = get_str(key("transport", "breaker"))
    last = hgetall(key("transport", "last"))
    return {
        "available": True,
        "failures": max(0, failures),
        "breaker_open": breaker is not None,
        "last_type": str(last.get("type") or ""),
        "updated_at": float(last.get("updated_at") or 0.0),
    }


# ── in-flight / soft-pick load spread ──────────────────────────────────────
# Concurrent workers used to all pick the same least_used / RR head account
# because last_used only updated on success. Soft-mark at pick time so the
# next request sees this account as "hot" without waiting for upstream.

_INFLIGHT_TTL_SEC = 90  # auto-expire if process dies mid-request
_SOFT_USED_TTL_SEC = 45  # soft last_used hint for least_used scoring
_RUNTIME_QUALITY_TTL_SEC = 3600
_RUNTIME_EWMA_ALPHA = 0.2


def inflight_key(account_id: str) -> str:
    return key("inflight", account_id)


def soft_used_key(account_id: str) -> str:
    return key("soft_used", account_id)


def mark_inflight(account_id: str, *, ttl_sec: int = _INFLIGHT_TTL_SEC) -> int:
    """Increment in-flight count for an account. Returns new count (0 if Redis off)."""
    if not redis_enabled() or not account_id:
        return 0
    try:
        from grok2api.store.redis_client import get_client

        c = get_client()
        if c is None:
            return 0
        script = """
        local next_value = redis.call('incr', KEYS[1])
        redis.call('expire', KEYS[1], ARGV[1])
        return next_value
        """
        value = c.eval(
            script,
            1,
            inflight_key(account_id),
            str(max(5, int(ttl_sec))),
        )
        return max(0, int(value or 0))
    except Exception:
        return 0


def try_reserve_inflight(
    account_id: str,
    *,
    max_inflight: int,
    ttl_sec: int = _INFLIGHT_TTL_SEC,
) -> bool | None:
    """Atomically reserve one account slot.

    Returns ``True`` when reserved, ``False`` when the account is already at
    the soft concurrency cap, and ``None`` when Redis is unavailable. The
    count key expires so a crashed worker cannot leak a slot permanently.
    """
    if not redis_enabled() or not account_id:
        return None
    try:
        from grok2api.store.redis_client import get_client

        c = get_client()
        if c is None:
            return None
        script = """
        local current = tonumber(redis.call('get', KEYS[1]) or '0')
        local limit = tonumber(ARGV[1])
        if current >= limit then
            return 0
        end
        local next_value = redis.call('incr', KEYS[1])
        redis.call('expire', KEYS[1], ARGV[2])
        return next_value
        """
        value = c.eval(
            script,
            1,
            inflight_key(account_id),
            str(max(1, int(max_inflight))),
            str(max(5, int(ttl_sec))),
        )
        return bool(int(value or 0))
    except Exception:
        return None


def release_inflight(account_id: str) -> None:
    """Decrement in-flight count (floor at 0)."""
    if not redis_enabled() or not account_id:
        return
    try:
        from grok2api.store.redis_client import get_client

        c = get_client()
        if c is None:
            return
        script = """
        local current = tonumber(redis.call('get', KEYS[1]) or '0')
        if current <= 1 then
            redis.call('del', KEYS[1])
            return 0
        end
        local next_value = redis.call('decr', KEYS[1])
        redis.call('expire', KEYS[1], ARGV[1])
        return next_value
        """
        c.eval(
            script,
            1,
            inflight_key(account_id),
            str(_INFLIGHT_TTL_SEC),
        )
    except Exception:
        pass


def get_inflight(account_id: str) -> int:
    if not redis_enabled() or not account_id:
        return 0
    raw = get_str(inflight_key(account_id))
    if raw is None:
        return 0
    try:
        return max(0, int(raw))
    except (TypeError, ValueError):
        return 0


def get_inflight_many(account_ids: list[str]) -> dict[str, int]:
    """Batch read in-flight counts. Missing keys → 0."""
    out: dict[str, int] = {}
    if not redis_enabled() or not account_ids:
        return out
    try:
        from grok2api.store.redis_client import get_client

        c = get_client()
        if c is None:
            return out
        keys = [inflight_key(a) for a in account_ids if a]
        if not keys:
            return out
        vals = c.mget(keys)
        for aid, v in zip([a for a in account_ids if a], vals or []):
            try:
                out[aid] = max(0, int(v)) if v is not None else 0
            except (TypeError, ValueError):
                out[aid] = 0
    except Exception:
        pass
    return out


def mark_soft_used(account_id: str, *, ttl_sec: int = _SOFT_USED_TTL_SEC) -> float:
    """Stamp a soft last_used_at so least_used spreads concurrent picks."""
    now = time.time()
    if not redis_enabled() or not account_id:
        return now
    set_ex(soft_used_key(account_id), str(now), max(5, int(ttl_sec)))
    return now


def get_soft_used_many(account_ids: list[str]) -> dict[str, float]:
    out: dict[str, float] = {}
    if not redis_enabled() or not account_ids:
        return out
    try:
        from grok2api.store.redis_client import get_client

        c = get_client()
        if c is None:
            return out
        aids = [a for a in account_ids if a]
        keys = [soft_used_key(a) for a in aids]
        if not keys:
            return out
        vals = c.mget(keys)
        for aid, v in zip(aids, vals or []):
            if v is None:
                continue
            try:
                out[aid] = float(v)
            except (TypeError, ValueError):
                pass
    except Exception:
        pass
    return out


def note_pick(account_id: str) -> None:
    """Pick-time soft mark: +1 inflight + soft last_used (non-blocking best-effort)."""
    if not account_id:
        return
    try:
        mark_inflight(account_id)
    except Exception:
        pass
    try:
        mark_soft_used(account_id)
    except Exception:
        pass


def _runtime_key(field: str) -> str:
    return key("runtime", field)


def report_runtime_result(
    account_id: str,
    *,
    success: bool,
    ttft_ms: float | int | None = None,
    alpha: float = _RUNTIME_EWMA_ALPHA,
) -> None:
    """Atomically update recent error-rate and TTFT EWMAs for scheduling."""
    if not redis_enabled() or not account_id:
        return
    try:
        from grok2api.store.redis_client import get_client

        c = get_client()
        if c is None:
            return
        alpha = min(1.0, max(0.01, float(alpha)))
        ttft = -1.0
        if ttft_ms is not None:
            try:
                ttft = max(0.0, float(ttft_ms))
            except (TypeError, ValueError):
                ttft = -1.0
        script = """
        local account = ARGV[1]
        local alpha = tonumber(ARGV[2])
        local error_sample = tonumber(ARGV[3])
        local ttft_sample = tonumber(ARGV[4])
        local now = ARGV[5]

        local previous_error = tonumber(redis.call('hget', KEYS[1], account))
        local next_error = error_sample
        if previous_error then
            next_error = alpha * error_sample + (1 - alpha) * previous_error
        end
        redis.call('hset', KEYS[1], account, next_error)

        if ttft_sample >= 0 then
            local previous_ttft = tonumber(redis.call('hget', KEYS[2], account))
            local next_ttft = ttft_sample
            if previous_ttft then
                next_ttft = alpha * ttft_sample + (1 - alpha) * previous_ttft
            end
            redis.call('hset', KEYS[2], account, next_ttft)
        end

        redis.call('hincrby', KEYS[3], account, 1)
        redis.call('hset', KEYS[4], account, now)
        return 1
        """
        c.eval(
            script,
            4,
            _runtime_key("error_ewma"),
            _runtime_key("ttft_ewma"),
            _runtime_key("samples"),
            _runtime_key("updated_at"),
            account_id,
            str(alpha),
            "0" if success else "1",
            str(ttft),
            str(time.time()),
        )
    except Exception:
        pass


def get_runtime_quality_many(
    account_ids: list[str],
    *,
    max_age_sec: int = _RUNTIME_QUALITY_TTL_SEC,
) -> dict[str, dict[str, float | int]]:
    """Batch-read recent scheduler quality in one Redis pipeline."""
    out: dict[str, dict[str, float | int]] = {}
    if not redis_enabled() or not account_ids:
        return out
    try:
        from grok2api.store.redis_client import get_client

        c = get_client()
        if c is None:
            return out
        aids = list(dict.fromkeys(a for a in account_ids if a))
        if not aids:
            return out
        pipe = c.pipeline(transaction=False)
        pipe.hmget(_runtime_key("error_ewma"), aids)
        pipe.hmget(_runtime_key("ttft_ewma"), aids)
        pipe.hmget(_runtime_key("samples"), aids)
        pipe.hmget(_runtime_key("updated_at"), aids)
        errors, ttfts, samples, updated = pipe.execute()
        cutoff = time.time() - max(30, int(max_age_sec))
        for aid, error, ttft, sample_count, updated_at in zip(
            aids, errors, ttfts, samples, updated
        ):
            try:
                updated_value = float(updated_at)
            except (TypeError, ValueError):
                continue
            if updated_value < cutoff:
                continue
            item: dict[str, float | int] = {"updated_at": updated_value}
            try:
                item["error_ewma"] = min(1.0, max(0.0, float(error)))
            except (TypeError, ValueError):
                item["error_ewma"] = 0.0
            try:
                if ttft is not None:
                    item["ttft_ewma"] = max(0.0, float(ttft))
            except (TypeError, ValueError):
                pass
            try:
                item["samples"] = max(0, int(sample_count or 0))
            except (TypeError, ValueError):
                item["samples"] = 0
            out[aid] = item
    except Exception:
        pass
    return out


def get_scheduler_hints_many(
    account_ids: list[str],
    *,
    quality_max_age_sec: int = _RUNTIME_QUALITY_TTL_SEC,
) -> tuple[
    dict[str, int],
    dict[str, float],
    dict[str, dict[str, float | int]],
    dict[str, float],
] | None:
    """Read all scheduler hot fields in one Redis round trip."""
    if not redis_enabled():
        return None
    inflight: dict[str, int] = {}
    soft_used: dict[str, float] = {}
    quality: dict[str, dict[str, float | int]] = {}
    cooldown: dict[str, float] = {}
    if not account_ids:
        return inflight, soft_used, quality, cooldown
    try:
        from grok2api.store.redis_client import get_client

        c = get_client()
        if c is None:
            return None
        aids = list(dict.fromkeys(a for a in account_ids if a))
        if not aids:
            return inflight, soft_used, quality, cooldown
        pipe = c.pipeline(transaction=False)
        pipe.mget([inflight_key(aid) for aid in aids])
        pipe.mget([soft_used_key(aid) for aid in aids])
        pipe.mget([key("cooldown", aid) for aid in aids])
        pipe.hmget(_runtime_key("error_ewma"), aids)
        pipe.hmget(_runtime_key("ttft_ewma"), aids)
        pipe.hmget(_runtime_key("samples"), aids)
        pipe.hmget(_runtime_key("updated_at"), aids)
        (
            inflight_values,
            soft_values,
            cooldown_values,
            errors,
            ttfts,
            samples,
            updated,
        ) = pipe.execute()
        quality_cutoff = time.time() - max(30, int(quality_max_age_sec))
        for index, aid in enumerate(aids):
            try:
                inflight[aid] = max(0, int(inflight_values[index] or 0))
            except (IndexError, TypeError, ValueError):
                inflight[aid] = 0
            try:
                if soft_values[index] is not None:
                    soft_used[aid] = float(soft_values[index])
            except (IndexError, TypeError, ValueError):
                pass
            try:
                if cooldown_values[index] is not None:
                    cooldown[aid] = float(cooldown_values[index])
            except (IndexError, TypeError, ValueError):
                pass
            try:
                updated_value = float(updated[index])
            except (IndexError, TypeError, ValueError):
                continue
            if updated_value < quality_cutoff:
                continue
            item: dict[str, float | int] = {"updated_at": updated_value}
            try:
                item["error_ewma"] = min(
                    1.0, max(0.0, float(errors[index] or 0.0))
                )
            except (IndexError, TypeError, ValueError):
                item["error_ewma"] = 0.0
            try:
                if ttfts[index] is not None:
                    item["ttft_ewma"] = max(0.0, float(ttfts[index]))
            except (IndexError, TypeError, ValueError):
                pass
            try:
                item["samples"] = max(0, int(samples[index] or 0))
            except (IndexError, TypeError, ValueError):
                item["samples"] = 0
            quality[aid] = item
    except Exception:
        return None
    return inflight, soft_used, quality, cooldown


def set_cooldown(account_id: str, until_ts: float) -> None:
    if not redis_enabled() or not account_id:
        return
    now = time.time()
    remaining = max(1, int(float(until_ts) - now))
    set_ex(key("cooldown", account_id), str(float(until_ts)), remaining)


def get_cooldown(account_id: str) -> float | None:
    if not redis_enabled() or not account_id:
        return None
    raw = get_str(key("cooldown", account_id))
    if raw is None:
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


def clear_cooldown(account_id: str) -> None:
    if not redis_enabled() or not account_id:
        return
    delete(key("cooldown", account_id))


def touch_stats(
    account_id: str,
    *,
    success: bool = True,
    error: str = "",
    cooldown_until: float | None = None,
    clear_cooldown_flag: bool = False,
    consecutive_fails: int | None = None,
    last_status_code: int | None = None,
    cooldown_sec: float | None = None,
) -> dict[str, Any] | None:
    """Increment request counters in Redis. Returns snapshot or None if disabled.

    Note: live-success paths should pass clear_cooldown_flag=False and leave
    cooldown_until=None so Redis does not wipe an active durable cooldown.
    """
    if not redis_enabled() or not account_id:
        return None
    k = key("stats", account_id)
    hincrby(k, "request_count", 1)
    if success:
        hincrby(k, "success_count", 1)
    else:
        hincrby(k, "fail_count", 1)
    mapping: dict[str, Any] = {"last_used_at": time.time()}
    # Only overwrite last_error when caller provided one (failure) or explicitly
    # cleared via non-empty handling. Empty error + success leaves existing.
    if error:
        mapping["last_error"] = error[:500]
    if success:
        mapping["consecutive_fails"] = 0
    elif consecutive_fails is not None:
        mapping["consecutive_fails"] = int(consecutive_fails)
    if last_status_code is not None:
        mapping["last_status_code"] = int(last_status_code)
    if cooldown_sec is not None:
        mapping["cooldown_sec"] = float(cooldown_sec)
    hset_map(k, mapping)
    if cooldown_until is not None:
        set_cooldown(account_id, float(cooldown_until))
    if clear_cooldown_flag:
        clear_cooldown(account_id)
        # reset streak fields when clearing
        hset_map(k, {"consecutive_fails": 0, "cooldown_sec": 0})
    return get_stats(account_id)


def get_stats(account_id: str) -> dict[str, Any]:
    if not redis_enabled() or not account_id:
        return {}
    raw = hgetall(key("stats", account_id))
    out: dict[str, Any] = {}
    for field in ("request_count", "success_count", "fail_count", "consecutive_fails", "last_status_code"):
        if field in raw:
            try:
                out[field] = int(float(raw[field]))
            except ValueError:
                out[field] = 0
    if "cooldown_sec" in raw:
        try:
            out["cooldown_sec"] = float(raw["cooldown_sec"])
        except ValueError:
            pass
    if "last_used_at" in raw:
        try:
            out["last_used_at"] = float(raw["last_used_at"])
        except ValueError:
            pass
    if raw.get("last_error"):
        out["last_error"] = raw["last_error"]
    cd = get_cooldown(account_id)
    if cd is not None:
        out["cooldown_until"] = cd
    return out


def merge_pool_meta(account_id: str, base: dict[str, Any]) -> dict[str, Any]:
    """Overlay Redis hot fields onto durable pool meta dict.

    Durable PostgreSQL/file cooldown_until is the source of truth. Redis may
    only extend / fill a missing until — never wipe an active durable cooldown
    just because the Redis TTL key expired early.
    """
    if not redis_enabled() or not account_id:
        return base
    hot = get_stats(account_id)
    durable_cd = base.get("cooldown_until") if isinstance(base, dict) else None
    try:
        durable_active = durable_cd is not None and float(durable_cd) > time.time()
    except (TypeError, ValueError):
        durable_active = False

    if not hot:
        # still check cooldown key alone
        cd = get_cooldown(account_id)
        if cd is not None:
            base = dict(base)
            # Prefer the later of durable / redis so neither side under-reports.
            try:
                if durable_active and float(durable_cd) >= float(cd):
                    base["cooldown_until"] = float(durable_cd)
                else:
                    base["cooldown_until"] = float(cd)
            except (TypeError, ValueError):
                base["cooldown_until"] = cd
        return base

    merged = dict(base)
    for k, v in hot.items():
        if v is None or v == "":
            continue
        if k == "cooldown_until":
            # Never let a missing/short redis cooldown erase durable active CD.
            try:
                hot_cd = float(v)
            except (TypeError, ValueError):
                continue
            if durable_active:
                try:
                    merged["cooldown_until"] = max(float(durable_cd), hot_cd)
                except (TypeError, ValueError):
                    merged["cooldown_until"] = hot_cd
            else:
                merged["cooldown_until"] = hot_cd
            continue
        merged[k] = v

    # If redis has no cooldown key but durable still active, keep durable.
    if durable_active and not merged.get("cooldown_until"):
        merged["cooldown_until"] = float(durable_cd)  # type: ignore[arg-type]
    return merged
