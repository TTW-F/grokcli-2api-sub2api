import sys
import time
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "grok-build-auth"))

from xconsole_client import fingerprint  # noqa: E402
import grok2api.app as app_module  # noqa: E402
from grok2api.upstream import moemail  # noqa: E402
from grok2api.store import pg, pool_redis, redis_client  # noqa: E402
from grok2api.pool import account_pool, model_health  # noqa: E402
from grok2api.pool.auth import GrokCredentials  # noqa: E402


class _FakeResponse:
    status_code = 200
    content = b"ok"
    headers = {}


class _FakeCookies(dict):
    pass


class _FakeSession:
    created = []
    total_requests = 0

    def __init__(self, **_kwargs):
        self.cookies = _FakeCookies()
        self.headers = {}
        self.proxies = {}
        self.calls = 0
        self.closed = False
        self.created.append(self)

    def request(self, **_kwargs):
        self.calls += 1
        type(self).total_requests += 1
        if type(self).total_requests == 1:
            raise RuntimeError(
                "Failed to perform, curl: (35) TLS connect error: "
                "OPENSSL_internal:invalid library"
            )
        return _FakeResponse()

    def close(self):
        self.closed = True


class FingerprintRetryTests(unittest.TestCase):
    def test_tls_error_rebuilds_session_and_retries(self):
        _FakeSession.created = []
        _FakeSession.total_requests = 0
        fake_requests = type("Requests", (), {"Session": _FakeSession})
        with patch.object(fingerprint, "cc_requests", fake_requests), patch.object(
            fingerprint, "_HAS_CURL_CFFI", True
        ), patch.object(fingerprint, "time") as fake_time:
            transport = fingerprint.FingerprintTransport(
                impersonate="chrome131", tls_retries=1
            )
            transport._session.cookies["sid"] = "keep"
            result = transport.request("GET", "https://example.test", headers={})

        self.assertEqual(result[0], 200)
        self.assertEqual(len(_FakeSession.created), 2)
        self.assertEqual(_FakeSession.created[1].cookies.get("sid"), "keep")
        self.assertTrue(_FakeSession.created[0].closed)
        fake_time.sleep.assert_called_once()


class FileBackendStoreTests(unittest.TestCase):
    def test_file_backend_does_not_initialize_postgres(self):
        with patch.object(
            pg, "database_url", return_value="postgresql://unused"
        ) as url, patch.object(pg, "get_pool") as get_pool, patch(
            "grok2api.config.STORE_BACKEND", "file"
        ):
            self.assertFalse(pg.pg_enabled())
        url.assert_not_called()
        get_pool.assert_not_called()


class _FakeMailResponse:
    def __init__(self, status_code, body):
        self.status_code = status_code
        self.text = body

    def json(self):
        return {"success": True, "data": {"id": "id-1", "address": "a@example.test"}}


class _FakeMailClient:
    responses = []

    def __init__(self, **_kwargs):
        self.posts = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def post(self, _url, *, json, headers):
        self.posts.append(json)
        return self.responses.pop(0)


class YYDSDomainRetryTests(unittest.TestCase):
    def test_restricted_domain_is_quarantined_and_replaced(self):
        moemail._yyds_domain_quarantine.clear()
        _FakeMailClient.responses = [
            _FakeMailResponse(
                403,
                '{"errorCode":"shared_domain_restricted"}',
            ),
            _FakeMailResponse(200, "{}"),
        ]
        domains = iter(["blocked.example", "healthy.example"])
        with patch.object(moemail.httpx, "Client", _FakeMailClient), patch.object(
            moemail, "yyds_pick_domain", side_effect=lambda **_kwargs: next(domains)
        ), patch.object(redis_client, "get_client", return_value=None):
            result = moemail.yyds_create_mailbox(
                api_key="AC-test", base_url="https://mail.test"
            )

        self.assertEqual(result["email"], "a@example.test")
        self.assertIn("blocked.example", moemail._yyds_domain_quarantine)


def _creds(index):
    return GrokCredentials(token=f"token-{index}", auth_key=f"account-{index}")


class AccountRoutingReliabilityTests(unittest.TestCase):
    def test_least_used_selects_from_full_normal_sized_pool(self):
        creds = [_creds(i) for i in range(100)]
        state = {
            c.auth_key: {
                "enabled": True,
                "pool_status": "normal",
                "request_count": 10,
                "success_count": 10,
                "fail_count": 0,
            }
            for c in creds
        }
        state["account-90"]["request_count"] = 0
        with patch.object(account_pool, "get_account_mode", return_value="least_used"), patch.object(
            account_pool, "list_live_credentials", return_value=creds
        ), patch.object(account_pool, "get_cached_account_pool_state", return_value=None), patch.object(
            account_pool, "get_account_pool_state", return_value=state
        ), patch.object(
            account_pool, "_load_scheduler_hints", return_value=({}, {}, {}, {})
        ), patch.object(
            account_pool, "_try_reserve_account_pick", return_value=True
        ), patch.object(
            account_pool.random, "choices", side_effect=lambda population, **_kwargs: [population[0]]
        ), patch.object(account_pool, "_ensure_multi_account_layout"):
            chain = account_pool.try_acquire_sequence(max_attempts=4)

        self.assertEqual(chain[0].auth_key, "account-90")

    def test_sticky_failover_excludes_cooling_backup(self):
        sticky = _creds(1)
        cooling = _creds(2)
        healthy = _creds(3)
        sticky_meta = {"enabled": True, "pool_status": "normal"}
        backup_meta = {
            cooling.auth_key: {
                "enabled": True,
                "pool_status": "cooldown",
                "cooldown_until": 9_999_999_999,
            },
            healthy.auth_key: {
                "enabled": True,
                "pool_status": "normal",
                "request_count": 1,
            },
        }
        with patch.object(account_pool, "peek_credentials_by_id", return_value=sticky), patch.object(
            account_pool, "get_account_pool_meta", return_value=sticky_meta
        ), patch.object(
            account_pool,
            "get_cached_live_credentials",
            return_value=[sticky, cooling, healthy],
        ), patch.object(account_pool, "get_cached_account_pool_state", return_value=None), patch.object(
            account_pool, "get_account_pool_meta_many", return_value=backup_meta
        ), patch.object(
            account_pool, "_load_scheduler_hints", return_value=({}, {}, {}, {})
        ), patch.object(account_pool, "_ensure_multi_account_layout"):
            chain = account_pool.try_acquire_sequence(
                max_attempts=3, prefer_account_id=sticky.auth_key
            )

        self.assertEqual([c.auth_key for c in chain], [sticky.auth_key, healthy.auth_key])

    def test_repeated_access_denied_hard_disables_account(self):
        patches = []
        meta = {
            "enabled": True,
            "pool_status": "cooldown",
            "probe_fail_streak": 3,
        }
        policy = {
            "probe_fail_kick_streak": 2,
            "probe_fail_disable_streak": 4,
            "probe_kick_cooldown_sec": 600,
        }
        with patch.object(account_pool, "get_account_pool_meta", return_value=meta), patch.object(
            account_pool, "cooldown_defaults", return_value=policy
        ), patch.object(account_pool, "apply_free_usage_cooldown", return_value=None), patch.object(
            account_pool,
            "patch_account_pool_meta",
            side_effect=lambda _aid, payload: patches.append(payload) or payload,
        ):
            result = account_pool.record_model_probe_outcome(
                "account-bad",
                model="grok-4.5",
                available=False,
                error='{"error":"Access denied."}',
                status_code=403,
            )

        self.assertEqual(result["action"], "disabled")
        self.assertFalse(patches[-1]["enabled"])
        self.assertEqual(patches[-1]["pool_status"], "disabled")

    def test_far_future_probe_failure_is_not_recovery_priority(self):
        meta = {
            "enabled": True,
            "pool_status": "cooldown",
            "cooldown_count": 1,
            "cooldown_code": "probe_fail",
            "cooldown_until": 2_000.0,
            "last_probe_fail_at": 900.0,
            "probe_fail_streak": 3,
            "last_probe_status": "cooldown",
        }
        priority = model_health._background_probe_priority(
            _creds(1), meta, now=1_000.0
        )
        self.assertEqual(priority[0], 8)

    def test_top_k_weighting_spreads_equally_healthy_accounts(self):
        creds = [_creds(i) for i in range(20)]
        meta = {
            c.auth_key: {
                "enabled": True,
                "request_count": 0,
                "success_count": 10,
                "fail_count": 0,
            }
            for c in creds
        }
        heads = set()
        account_pool.random.seed(7)
        for _ in range(60):
            ordered = account_pool._weighted_scheduler_order(
                creds,
                mode="least_used",
                meta_by_id=meta,
                inflight_map={},
                soft_used_map={},
                quality_map={},
                top_k=12,
            )
            heads.add(ordered[0].auth_key)

        self.assertGreaterEqual(len(heads), 8)

    def test_busy_and_error_prone_accounts_are_deprioritized(self):
        healthy, busy, failing = _creds(1), _creds(2), _creds(3)
        creds = [busy, failing, healthy]
        meta = {
            c.auth_key: {
                "enabled": True,
                "request_count": 0,
                "success_count": 10,
                "fail_count": 0,
            }
            for c in creds
        }

        def pick_highest_weight(population, *, weights, **_kwargs):
            return [population[max(range(len(weights)), key=weights.__getitem__)]]

        with patch.object(account_pool.random, "choices", side_effect=pick_highest_weight):
            ordered = account_pool._weighted_scheduler_order(
                creds,
                mode="least_used",
                meta_by_id=meta,
                inflight_map={busy.auth_key: 4},
                soft_used_map={},
                quality_map={
                    failing.auth_key: {
                        "error_ewma": 0.8,
                        "samples": 10,
                        "updated_at": 1,
                    }
                },
                top_k=3,
            )

        self.assertEqual(ordered[0].auth_key, healthy.auth_key)

    def test_slow_sticky_account_escapes_to_healthy_account(self):
        sticky = _creds(1)
        healthy = _creds(2)
        state = {
            sticky.auth_key: {"enabled": True, "pool_status": "normal"},
            healthy.auth_key: {"enabled": True, "pool_status": "normal"},
        }
        quality = {
            sticky.auth_key: {
                "error_ewma": 0.0,
                "ttft_ewma": account_pool.STICKY_MAX_TTFT_MS + 1,
                "samples": 5,
                "updated_at": 1,
            }
        }
        with patch.object(account_pool, "peek_credentials_by_id", return_value=sticky), patch.object(
            account_pool, "get_account_pool_meta", return_value=state[sticky.auth_key]
        ), patch.object(account_pool, "get_account_mode", return_value="least_used"), patch.object(
            account_pool, "list_live_credentials", return_value=[sticky, healthy]
        ), patch.object(account_pool, "get_cached_account_pool_state", return_value=state), patch.object(
            account_pool,
            "_load_scheduler_hints",
            return_value=({}, {}, quality, {}),
        ), patch.object(
            account_pool, "_try_reserve_account_pick", return_value=True
        ), patch.object(account_pool, "_ensure_multi_account_layout"):
            chain = account_pool.try_acquire_sequence(
                max_attempts=2, prefer_account_id=sticky.auth_key
            )

        self.assertEqual(chain[0].auth_key, healthy.auth_key)

    def test_runtime_quality_local_fallback_tracks_ewma(self):
        account_pool._local_runtime_quality.clear()
        with patch.object(pool_redis, "report_runtime_result"):
            account_pool._report_runtime_result("account-quality", success=False)
            account_pool._report_runtime_result(
                "account-quality", success=True, ttft_ms=1200
            )

        item = account_pool._local_runtime_quality["account-quality"]
        self.assertAlmostEqual(item["error_ewma"], 0.8)
        self.assertEqual(item["ttft_ewma"], 1200)
        self.assertEqual(item["samples"], 2)


class RedisSchedulerTests(unittest.TestCase):
    def test_atomic_reservation_respects_redis_result(self):
        class _FakeRedis:
            def __init__(self):
                self.values = [1, 0]

            def eval(self, *_args):
                return self.values.pop(0)

        fake = _FakeRedis()
        with patch.object(pool_redis, "redis_enabled", return_value=True), patch.object(
            redis_client, "get_client", return_value=fake
        ):
            first = pool_redis.try_reserve_inflight("account-1", max_inflight=1)
            second = pool_redis.try_reserve_inflight("account-1", max_inflight=1)

        self.assertTrue(first)
        self.assertFalse(second)

    def test_scheduler_hints_are_loaded_in_one_pipeline(self):
        now = time.time()

        class _FakePipeline:
            def mget(self, _keys):
                return self

            def hmget(self, _key, _fields):
                return self

            def execute(self):
                return [
                    ["2"],
                    [str(now - 1)],
                    [str(now + 30)],
                    ["0.25"],
                    ["1234"],
                    ["8"],
                    [str(now)],
                ]

        class _FakeRedis:
            def pipeline(self, *, transaction):
                self.transaction = transaction
                return _FakePipeline()

        fake = _FakeRedis()
        with patch.object(pool_redis, "redis_enabled", return_value=True), patch.object(
            redis_client, "get_client", return_value=fake
        ):
            result = pool_redis.get_scheduler_hints_many(["account-1"])

        self.assertIsNotNone(result)
        inflight, soft_used, quality, cooldown = result
        self.assertEqual(inflight["account-1"], 2)
        self.assertAlmostEqual(soft_used["account-1"], now - 1)
        self.assertAlmostEqual(cooldown["account-1"], now + 30)
        self.assertEqual(quality["account-1"]["samples"], 8)


class SharedTransportReliabilityTests(unittest.TestCase):
    def test_connect_timeout_is_not_an_account_failure(self):
        error = app_module.httpx.ConnectTimeout("connect timed out")
        with patch.object(account_pool, "release_account_pick") as release, patch.object(
            account_pool, "report_failure"
        ) as report, patch.object(pool_redis, "note_shared_transport_failure") as note:
            attributed = app_module._report_upstream_failure(
                "account-transport",
                error=error,
                status_code=502,
                model="grok-4.5",
            )

        self.assertFalse(attributed)
        release.assert_called_once_with("account-transport")
        report.assert_not_called()
        note.assert_called_once_with("ConnectTimeout")

    def test_direct_http_client_enables_bounded_connect_retry(self):
        fake_transport = object()
        fake_client = type("FakeClient", (), {})()
        with patch.dict(
            app_module.os.environ, {"GROK2API_HTTP_CONNECT_RETRIES": "1"}
        ), patch.object(
            app_module.httpx, "AsyncHTTPTransport", return_value=fake_transport
        ) as transport_factory, patch.object(
            app_module.httpx, "AsyncClient", return_value=fake_client
        ) as client_factory:
            result = app_module._new_async_client()

        self.assertIs(result, fake_client)
        transport_factory.assert_called_once_with(
            retries=1,
            limits=client_factory.call_args.kwargs["limits"],
        )
        self.assertIs(client_factory.call_args.kwargs["transport"], fake_transport)


if __name__ == "__main__":
    unittest.main()
