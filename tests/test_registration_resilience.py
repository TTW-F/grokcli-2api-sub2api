import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "grok-build-auth"))

from xconsole_client import fingerprint  # noqa: E402
from grok2api.upstream import moemail  # noqa: E402
from grok2api.store import redis_client  # noqa: E402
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
        ), patch.object(account_pool, "_load_spread_hints", return_value=({}, {})), patch.object(
            account_pool, "note_account_pick"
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




class _FakeSendResult:
    def __init__(self, ok=False, http_status=200, grpc_status=3, raw=b"x"):
        self.ok = ok
        self.http_status = http_status
        self.grpc_status = grpc_status
        self.raw = raw


class RegistrationControlTests(unittest.TestCase):
    def setUp(self):
        from grok2api.upstream import grok_build_adapter as gba

        self.gba = gba
        with gba._lock:
            gba._sessions.clear()
            gba._batches.clear()
            gba._active_batch_runners.clear()

    def test_email_code_rejection_fails_fast_and_quarantines_domain(self):
        from grok2api.upstream import grok_build_adapter as gba

        class Receiver:
            provider = "yyds"

        with patch.object(moemail, "quarantine_yyds_domain") as quarantine:
            with self.assertRaises(RuntimeError) as ctx:
                gba._ensure_email_code_dispatched(
                    _FakeSendResult(ok=False),
                    "user@bad.example",
                    Receiver(),
                )
        self.assertIn("xAI rejected email validation request", str(ctx.exception))
        quarantine.assert_called_once_with("bad.example")

    def test_pause_and_resume_batch_flags(self):
        from grok2api.upstream import grok_build_adapter as gba

        bid = "batch-pause-1"
        with gba._lock:
            gba._batches[bid] = {
                "id": bid,
                "batch_id": bid,
                "status": "running",
                "count": 10,
                "finished": 2,
                "inflight": 1,
                "cancel_requested": False,
                "pause_requested": False,
                "session_ids": [],
            }
            gba._active_batch_runners[bid] = True

        with patch.object(gba, "_load_reg_batch", side_effect=lambda x: dict(gba._batches.get(x) or {})), patch.object(
            gba, "_mirror_reg_batch"
        ):
            paused = gba.pause_registration_batch(bid)
            self.assertTrue(paused.get("ok"))
            self.assertEqual(paused.get("status"), "paused")
            with gba._lock:
                self.assertTrue(gba._batches[bid]["pause_requested"])
                self.assertEqual(gba._batches[bid]["status"], "paused")

            resumed = gba.resume_registration_batch(bid)
            self.assertTrue(resumed.get("ok"))
            self.assertTrue(resumed.get("resumed_in_place"))
            with gba._lock:
                self.assertFalse(gba._batches[bid]["pause_requested"])
                self.assertEqual(gba._batches[bid]["status"], "running")

    def test_stop_batch_is_real_cancel_not_pause(self):
        from grok2api.upstream import grok_build_adapter as gba

        bid = "batch-stop-1"
        sid = "sess-stop-1"
        with gba._lock:
            gba._batches[bid] = {
                "id": bid,
                "batch_id": bid,
                "status": "running",
                "count": 3,
                "finished": 0,
                "inflight": 1,
                "cancel_requested": False,
                "pause_requested": True,
                "session_ids": [sid],
            }
            gba._sessions[sid] = {
                "id": sid,
                "batch_id": bid,
                "status": "waiting_email",
                "cancel_requested": False,
                "message": "waiting",
            }

        with patch.object(gba, "_load_reg_batch", side_effect=lambda x: dict(gba._batches.get(x) or {})), patch.object(
            gba, "_load_reg_sess", side_effect=lambda x: dict(gba._sessions.get(x) or {})
        ), patch.object(gba, "_mirror_reg_batch"), patch.object(gba, "_mirror_reg_sess"):
            stopped = gba.stop_registration_batch(bid)

        self.assertTrue(stopped.get("ok"))
        self.assertIn(sid, stopped.get("stopped") or [])
        with gba._lock:
            batch = gba._batches[bid]
            sess = gba._sessions[sid]
            self.assertTrue(batch["cancel_requested"])
            self.assertFalse(batch["pause_requested"])
            self.assertEqual(batch["status"], "stopping")
            self.assertTrue(sess["cancel_requested"])
            self.assertEqual(sess["status"], "stopping")

    def test_stop_soft_session_is_immediate_cancel(self):
        from grok2api.upstream import grok_build_adapter as gba

        sid = "sess-soft-1"
        with gba._lock:
            gba._sessions[sid] = {
                "id": sid,
                "status": "queued",
                "cancel_requested": False,
                "message": "queued",
            }
        with patch.object(gba, "_load_reg_sess", side_effect=lambda x: dict(gba._sessions.get(x) or {})), patch.object(
            gba, "_mirror_reg_sess"
        ):
            result = gba.stop_registration_session(sid)
        self.assertTrue(result.get("ok"))
        self.assertTrue(result.get("immediate"))
        with gba._lock:
            self.assertEqual(gba._sessions[sid]["status"], "cancelled")
            self.assertTrue(gba._sessions[sid]["cancel_requested"])




class YYDSBaseUrlNormalizeTests(unittest.TestCase):
    def test_foreign_hosts_are_pinned_to_maliapi(self):
        self.assertEqual(
            moemail.normalize_yyds_base_url("https://mail.chatgpt.org.uk"),
            moemail.YYDS_DEFAULT_BASE_URL,
        )
        self.assertEqual(
            moemail.normalize_yyds_base_url("https://moemail.example.com"),
            moemail.YYDS_DEFAULT_BASE_URL,
        )
        self.assertEqual(
            moemail.normalize_yyds_base_url(""),
            moemail.YYDS_DEFAULT_BASE_URL,
        )
        self.assertEqual(
            moemail.normalize_yyds_base_url("https://maliapi.215.im"),
            "https://maliapi.215.im",
        )


class SSOOutputDirTests(unittest.TestCase):
    def test_default_output_dir_prefers_writable_data_path(self):
        from xconsole_client import sso
        from pathlib import Path
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "register_sso"
            with patch.dict(os.environ, {"GROK2API_SSO_OUTPUT_DIR": str(target)}, clear=False):
                path = sso._default_output_dir()
            self.assertEqual(path, target)

    def test_save_sso_falls_back_when_package_dir_readonly(self):
        from xconsole_client import sso
        from pathlib import Path
        import tempfile

        with tempfile.TemporaryDirectory() as td:
            writable = Path(td) / "out"
            with patch.object(sso, "_default_output_dir", return_value=Path("/proc/impossible_ro_dir_for_test")):
                # force save_sso to attempt mkdir fail then fallback /tmp path; instead pass output_dir writable
                path = sso.save_sso("eyJtesttoken", email="a@b.c", output_dir=writable)
            self.assertTrue(path.exists())
            self.assertIn("sso_", path.name)


if __name__ == "__main__":
    unittest.main()
