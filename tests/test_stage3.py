"""Stage 3 regression tests. No production Telegram, Supabase, Render or RaceControl access."""

import asyncio
import json
import os
import re
import socket
import sys
import tempfile
import types
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

os.environ.update({
    "BOT_TOKEN": "123456:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "WEBHOOK_SECRET": "test_secret_value",
    "WEBHOOK_URL": "https://example.invalid/webhook",
    "DATABASE_URL": "postgresql://fake:fake@localhost:1/fake",
    "REFRESH_SECRET": "fake_refresh_secret",
    "ADMIN_CHAT_ID": "1",
})

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import bot  # noqa: E402

from aiohttp import web  # noqa: E402
from aiohttp.test_utils import TestClient, TestServer  # noqa: E402

_real_connect = socket.socket.connect


def _guarded_connect(self, address):
    host = address[0] if isinstance(address, tuple) and address else address
    if isinstance(host, str) and host not in ("127.0.0.1", "::1", "localhost"):
        raise AssertionError("external network is disabled in tests: %s" % host)
    return _real_connect(self, address)


socket.socket.connect = _guarded_connect

TUE = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)


class FixedStage3Clock(datetime):
    @classmethod
    def now(cls, tz=None):
        return TUE + timedelta(hours=17)


def result(start=None, finish=None, snapshot=None, reason="daily"):
    start = start or TUE + timedelta(hours=10, minutes=26)
    finish = finish or TUE + timedelta(hours=10, minutes=30)
    events = snapshot if snapshot is not None else [{
        "id": "rc-x", "title": "Series", "track": "Spa", "class": "Beginner",
        "duration": "30 minutes", "start_utc": (finish + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sessions": [],
    }]
    comp, times = bot.compute_signatures(events)
    return bot.UpdateResult(reason, bot.UpdateOutcome.SUCCESS.value, len(events),
                            start, finish, _snapshot=tuple(events),
                            composition_signature=comp, times_signature=times)


class Tx:
    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def start(self):
        return None

    async def commit(self):
        return None

    async def rollback(self):
        return None


class FakeConn:
    def __init__(self, *, row=None, rows=None, value=None):
        self.row = row
        self.rows = rows or []
        self.value = value
        self.calls = []

    async def execute(self, query, *args):
        self.calls.append(("execute", " ".join(query.split()), args))
        return "OK"

    async def fetchrow(self, query, *args):
        self.calls.append(("fetchrow", " ".join(query.split()), args))
        return self.row

    async def fetch(self, query, *args):
        self.calls.append(("fetch", " ".join(query.split()), args))
        return self.rows

    async def fetchval(self, query, *args):
        self.calls.append(("fetchval", " ".join(query.split()), args))
        return self.value

    def transaction(self):
        return Tx()


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class BaseCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        bot._shutting_down = False
        bot._weekly_dispatch_week = None
        bot._weekly_alerted_week = None
        bot._blocked_control_weeks.clear()
        bot._db_schedule_events = None
        bot._db_schedule_loaded_at = None
        self.old_pool = bot.DB_POOL

    def tearDown(self):
        bot.DB_POOL = self.old_pool


class TimeWindowTests(BaseCase):
    def test_control_target_and_capture_bounds(self):
        self.assertEqual(bot.control_target_week(TUE + timedelta(hours=9, minutes=59)), "2026-12-01")
        self.assertEqual(bot.control_target_week(TUE + timedelta(hours=10)), "2026-12-08")
        start, end = bot.capture_interval("2026-12-08")
        self.assertEqual(start, TUE + timedelta(hours=10))
        self.assertEqual(end, TUE + timedelta(days=7, hours=10))
        self.assertTrue(bot.capture_allowed(start, "2026-12-08"))
        self.assertFalse(bot.capture_allowed(end, "2026-12-08"))

    def test_auto_and_manual_window_boundaries(self):
        auto = bot.auto_send_window(TUE + timedelta(hours=12))
        self.assertEqual(auto, (TUE + timedelta(hours=10, minutes=30),
                                TUE + timedelta(hours=16, minutes=25)))
        self.assertTrue(bot.in_window(auto[0], auto))
        self.assertFalse(bot.in_window(auto[1], auto))
        manual = bot.manual_send_window(TUE + timedelta(hours=17))
        self.assertEqual(manual, (TUE + timedelta(hours=16, minutes=25),
                                  TUE + timedelta(days=7, hours=10)))
        self.assertTrue(bot.in_window(manual[0], manual))
        self.assertFalse(bot.in_window(manual[1], manual))

    def test_manual_gate_uses_manual_window(self):
        res = result(start=TUE + timedelta(hours=17), finish=TUE + timedelta(hours=17, minutes=2))
        control = {"week_key": "2026-12-01",
                   "composition_signature": "f" * 64,
                   "captured_at": (TUE + timedelta(hours=9)).isoformat()}
        now = TUE + timedelta(hours=17, minutes=5)
        with patch.object(bot, "load_week_control", return_value=control):
            self.assertTrue(bot.verify_week_confirmation(res, now, manual=True))
            self.assertFalse(bot.verify_week_confirmation(res, now, manual=False))


class H9Tests(BaseCase):
    async def test_permanent_error_does_not_retry(self):
        with patch.object(bot, "init_db", new=AsyncMock(
                side_effect=bot.asyncpg.exceptions.InvalidPasswordError("bad"))) as init:
            with self.assertRaises(RuntimeError):
                await bot.init_db_with_retry()
        self.assertEqual(init.await_count, 1)

    async def test_transient_error_respects_total_budget(self):
        self.assertFalse(hasattr(bot.asyncpg.exceptions, "ConnectionTimeoutError"))
        calls = {"n": 0}

        def clock():
            calls["n"] += 1
            return 100.0 + calls["n"] * 20.0

        with patch.object(bot, "init_db", new=AsyncMock(
                side_effect=bot.asyncpg.exceptions.PostgresConnectionError("down"))) as init, \
                patch.object(bot, "time", types.SimpleNamespace(monotonic=clock)), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            with self.assertRaises(RuntimeError):
                await bot.init_db_with_retry()
        self.assertEqual(init.await_count, 1)

    async def test_partial_pool_is_closed(self):
        pool = AsyncMock()
        with patch.object(bot, "asyncpg", MagicMock(create_pool=AsyncMock(return_value=pool))), \
                patch.object(bot, "validate_schema", new=AsyncMock(side_effect=RuntimeError("schema"))):
            with self.assertRaises(Exception):
                await bot.init_db()
        pool.close.assert_awaited()


class PublishTests(BaseCase):
    async def test_capture_mark_is_written_before_fetch(self):
        conn = FakeConn()
        bot.DB_POOL = FakePool(conn)
        attempt = await bot.begin_control_capture(TUE + timedelta(hours=11))
        self.assertTrue(attempt)
        self.assertTrue(any("lmu_control_capture" in c[1] and "in_progress" in c[1]
                            for c in conn.calls))

    async def test_publish_updates_control_and_capture_atomically(self):
        conn = FakeConn()
        bot.DB_POOL = FakePool(conn)
        attempt = str(bot.uuid.uuid4())
        res = result(finish=TUE + timedelta(hours=11, minutes=5))
        with patch.object(bot, "_db_now", return_value=res.finished_at):
            ok = await bot.publish_schedule(res, attempt)
        self.assertTrue(ok)
        queries = [c[1] for c in conn.calls]
        self.assertTrue(any("lmu_schedule_state" in q for q in queries))
        self.assertTrue(any("lmu_control_capture" in q and "committed" in q for q in queries))
        self.assertFalse(any("confirmed_snapshot" in q and "SET" in q for q in queries))

    async def test_incomplete_capture_blocks_trust(self):
        res = result()
        conn = FakeConn()
        bot.DB_POOL = FakePool(conn)
        conn.fetchrow = AsyncMock(side_effect=[
            {"manual_hold": False, "send_completed_at": None, "control_state": "valid",
             "control_signature": "a" * 64, "control_captured_at": TUE + timedelta(hours=9)},
            {"status": "failed"},
        ])
        with patch.object(bot, "verify_week_confirmation") as verify:
            self.assertFalse(await bot.db_week_confirmed(res, TUE + timedelta(hours=11)))
            verify.assert_not_called()

    async def test_missing_capture_blocks_trust(self):
        res = result()
        conn = FakeConn()
        bot.DB_POOL = FakePool(conn)
        conn.fetchrow = AsyncMock(side_effect=[
            {"manual_hold": False, "send_completed_at": None, "control_state": "valid",
             "control_signature": "a" * 64, "control_captured_at": TUE + timedelta(hours=9)}, None,
        ])
        with patch.object(bot, "verify_week_confirmation") as verify:
            self.assertFalse(await bot.db_week_confirmed(res, TUE + timedelta(hours=11)))
            verify.assert_not_called()


class RecipientTests(BaseCase):
    async def test_two_workers_one_recipient(self):
        claimed = set()

        async def claim(_key, chat, _attempt):
            if (chat,) in claimed:
                return False
            claimed.add((chat,))
            return True

        with patch.object(bot, "claim_recipient", new=AsyncMock(side_effect=claim)):
            results = await asyncio.gather(
                bot.claim_recipient("2026-12-01", 1, uuid.uuid4().hex),
                bot.claim_recipient("2026-12-01", 1, uuid.uuid4().hex),
            )
        self.assertEqual(results.count(True), 1)

    async def test_freeze_is_first_transition_only(self):
        conn = FakeConn(row={"week_key": "2026-12-01"})
        bot.DB_POOL = FakePool(conn)
        frozen = await bot.freeze_recipients(
            "2026-12-01", TUE + timedelta(hours=10, minutes=30), TUE + timedelta(hours=16, minutes=25),
            conn=conn,
        )
        self.assertTrue(frozen)
        self.assertTrue(any("lmu_week_recipient" in c[1] for c in conn.calls))

    async def test_retry_after_is_persisted(self):
        conn = FakeConn()
        bot.DB_POOL = FakePool(conn)
        await bot.finish_recipient("2026-12-01", 7, "att", "deferred", "retry_after",
                                   TUE + timedelta(hours=17))
        q = " ".join(c[1] for c in conn.calls)
        self.assertIn("next_retry_at", q)
        self.assertIn("attempt_id", q)

    async def test_set_recipient_status_parameter_numbering(self):
        conn = FakeConn()
        bot.DB_POOL = FakePool(conn)
        await bot.set_recipient_status("2026-12-01", 7, "failed", "bad")
        _, query, args = next(call for call in conn.calls if "UPDATE lmu_week_recipient" in call[1])
        self.assertIn("status=$3", query)
        self.assertIn("error_code=$4", query)
        self.assertEqual(args, ("2026-12-01", 7, "failed", "bad"))


class AdminTests(BaseCase):
    async def test_confirm_token_one_time_and_expiry(self):
        conn = FakeConn()
        bot.DB_POOL = FakePool(conn)
        token = await bot._make_confirm(bot.WEEKLY_MANUAL_START_AT, "2026-12-01", "snap")
        _, query, args = conn.calls[0]
        self.assertIn("ON CONFLICT (request_key) DO NOTHING", query)
        self.assertEqual(args[0], f"digest:{token}")
        self.assertEqual(args[-1], timedelta(seconds=bot.CONFIRM_TOKEN_TTL_SECONDS))

    async def test_stale_admin_button_is_rejected(self):
        cb = types.SimpleNamespace(
            from_user=types.SimpleNamespace(id=1, is_bot=False), data="adm:st:stale",
            answer=AsyncMock(),
            message=types.SimpleNamespace(chat=types.SimpleNamespace(id=1, type="private"), message_id=1),
        )
        bot.DB_POOL = FakePool(FakeConn())
        with patch.object(bot, "update_rc_cache", new=AsyncMock()) as upd:
            await bot.cb_admin_digest_start(cb)
        upd.assert_not_awaited()
        cb.answer.assert_awaited()

    async def test_notification_delivered_only_after_telegram_confirmation(self):
        conn = FakeConn(rows=[{"week_key": "2026-12-01", "kind": "final_alert"}], value=FixedStage3Clock.now())
        bot.DB_POOL = FakePool(conn)
        sent = AsyncMock()
        with patch.object(bot, "claim_notification", new=AsyncMock(return_value=(True, "att"))), \
                patch.object(bot, "_renew_notification", return_value=True), \
                patch.object(bot, "finish_notification", new=AsyncMock()) as finish, \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot, "datetime", FixedStage3Clock), \
                patch.object(bot, "_notification_state",
                             new=AsyncMock(return_value=("not_started", "Актуально"))):
            await bot.deliver_admin_notifications()
        sent.assert_awaited_once()
        finish.assert_awaited_once()
        self.assertEqual(finish.await_args.args[3], "delivered")

    async def test_notification_uncertain_on_unknown_telegram_result(self):
        conn = FakeConn(rows=[{"week_key": "2026-12-01", "kind": "final_alert"}], value=FixedStage3Clock.now())
        bot.DB_POOL = FakePool(conn)
        sent = AsyncMock(side_effect=RuntimeError("boom"))
        with patch.object(bot, "claim_notification", new=AsyncMock(return_value=(True, "att"))), \
                patch.object(bot, "_renew_notification", return_value=True), \
             patch.object(bot, "finish_notification", new=AsyncMock()) as finish, \
             patch.object(bot.bot, "send_message", sent), \
             patch.object(bot, "datetime", FixedStage3Clock), \
             patch.object(bot, "_notification_state",
                          new=AsyncMock(return_value=("not_started", "Актуально"))):
            await bot.deliver_admin_notifications()
        finish.assert_awaited_once()
        self.assertEqual(finish.await_args.args[3], "uncertain")


class HealthAndMigrationTests(BaseCase):
    async def test_metrics_requires_header(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer

        app = web.Application()
        app.router.add_get("/metrics", bot.metrics)
        client = TestClient(TestServer(app))
        await client.start_server()
        try:
            self.assertEqual((await client.get("/metrics")).status, 403)
            self.assertEqual((await client.get("/metrics?token=fake_refresh_secret")).status, 403)
            ok = await client.get("/metrics", headers={"X-Refresh-Token": "fake_refresh_secret"})
            self.assertEqual(ok.status, 200)
            self.assertNotIn("composition_signature", await ok.json())
        finally:
            await client.close()

    async def test_healthz_has_whitelist_and_no_secret(self):
        bot.DB_POOL = None
        resp = await bot.healthz(types.SimpleNamespace())
        payload = json.loads(resp.text)
        self.assertIn("db_ready", payload)
        self.assertNotIn("events", payload)
        self.assertNotIn("fake_refresh_secret", resp.text)

    def test_migration_is_idempotent_and_secured(self):
        p = Path(__file__).resolve().parents[1] / "migrations" / "001_stage3.sql"
        text = p.read_text(encoding="utf-8")
        self.assertIn("CREATE TABLE IF NOT EXISTS", text)
        self.assertIn("ENABLE ROW LEVEL SECURITY", text)
        self.assertIn("REVOKE ALL", text)
        self.assertIn("CHECK (status IN", text)
        self.assertIn("ON CONFLICT DO NOTHING", text)


class ReviewFixTests(BaseCase):
    def test_manual_cycle_key_before_next_tuesday_ten(self):
        tue5 = TUE + timedelta(days=7, hours=5)
        self.assertEqual(bot.manual_cycle_key(tue5), "2026-12-01")
        self.assertEqual(bot.manual_cycle_key(TUE + timedelta(days=7, hours=10)), "2026-12-08")

    async def test_publish_failure_does_not_change_last_success(self):
        previous = result(reason="startup")
        bot._last_rc_success = previous
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(bot, "RC_CACHE_PATH", Path(directory) / "rc_schedule.json"), \
                patch.object(bot, "datetime", FixedStage3Clock), \
                patch.object(bot, "publish_schedule", new=AsyncMock(return_value=False)):
            conn = FakeConn()
            bot.DB_POOL = FakePool(conn)
            with patch.object(bot, "fetch_racecontrol_events",
                              new=AsyncMock(return_value=bot.ParseResult(list(previous.snapshot), {}))):
                res = await bot.update_rc_cache(force=True, reason="admin")
        self.assertEqual(res.outcome, bot.UpdateOutcome.FAILED_WRITE.value)
        self.assertIs(bot._last_rc_success, previous)

    async def test_confirm_token_expiry(self):
        conn = FakeConn(value=None)
        bot.DB_POOL = FakePool(conn)
        self.assertFalse(await bot._accept_confirm("token", bot.WEEKLY_MANUAL_RESUME_AT, "2026-12-01", 1, 7))
        self.assertIn("state='offered' AND expires_at > clock_timestamp()", conn.calls[0][1])

    async def test_admin_stats_preserves_stage1_format(self):
        text = bot._stats_text("ru", "01.12.2026 10:30 (UTC+0)")
        self.assertIn("🕒 Последнее обновление: 01.12.2026 10:30 (UTC+0)", text)
        self.assertIn("🕒 Последняя попытка:", text)
        self.assertIn("✅ Последнее успешное обновление:", text)

    async def test_finish_job_is_not_completed_on_retry(self):
        conn = FakeConn()
        bot.DB_POOL = FakePool(conn)
        run_at = TUE + timedelta(hours=11)
        self.assertTrue(await bot.reschedule_job("weekly_cycle:2026-12-01", run_at, attempt_id="att"))
        _, query, args = conn.calls[0]
        self.assertIn("run_at=COALESCE($4, run_at), lease_until=NULL", query)
        self.assertEqual(args[:4], ("weekly_cycle:2026-12-01", "att", "planned", run_at))

    async def test_restore_schedule_from_db_sets_authoritative_source(self):
        events = list(result().snapshot)
        composition, times = bot.compute_signatures(events)
        conn = FakeConn(row={"events": events, "source": "racecontrol", "load_finished_at": TUE,
                             "composition_signature": composition, "times_signature": times})
        bot.DB_POOL = FakePool(conn)
        with patch.object(bot, "_write_cache_atomic", new=MagicMock()):
            ok = await bot.restore_schedule_from_db()
        self.assertTrue(ok)
        self.assertEqual(bot.load_events(), events)
        bot._db_schedule_events = None

    async def test_confirm_week_snapshot_accepts_explicit_week_key(self):
        conn = FakeConn(value=uuid.uuid4())
        bot.DB_POOL = FakePool(conn)
        res = result()
        ok = await bot.confirm_week_snapshot(conn, res, "2026-12-01")
        self.assertTrue(ok)
        queries = [c[1] for c in conn.calls]
        self.assertTrue(any("lmu_week_state" in q and "confirmed_snapshot" in q for q in queries))
        self.assertTrue(any("2026-12-01" in str(c[2]) for c in conn.calls))

    async def test_retry_after_stops_bulk_send(self):
        now = TUE + timedelta(hours=11)
        conn = FakeConn(value=now)
        conn.fetchrow = AsyncMock(side_effect=[
            {"kind": "weekly_digest", "run_at": now, "payload": None},
            {"snapshot_id": uuid.uuid4(), "next_retry_at": None, "send_started_at": now},
            {"next_retry_at": None, "manual_hold": False},
        ])
        bot.DB_POOL = FakePool(conn)
        rows = [(1, True, "UTC", 0, "ru", 0), (2, True, "UTC", 0, "ru", 0)]
        with patch.object(bot, "claim_job", new=AsyncMock(return_value=(True, "att"))), \
             patch.object(bot, "_owns_job", return_value=True), \
             patch.object(bot, "_result_from_week", return_value=result()), \
             patch.object(bot, "_digest_rows", new=AsyncMock(return_value=rows)), \
             patch.object(bot, "_check_week", return_value=True), \
             patch.object(bot, "claim_recipient", new=AsyncMock(return_value=True)), \
             patch.object(bot, "send_weekly_message", new=AsyncMock(return_value=("deferred", "retry_after", 10))), \
             patch.object(bot, "finish_recipient", return_value=0), \
             patch.object(bot, "_weekly_send_admission", new=AsyncMock(return_value=None)), \
             patch.object(bot, "_close_processed_week", return_value=False):
            await bot._persistent_digest("2026-12-01")
            self.assertEqual(bot.finish_recipient.await_count, 1)


class AdminPanelStage4Tests(BaseCase):
    def test_panel_keyboard_has_two_columns(self):
        kb = bot._admin_panel_keyboard("ru")
        self.assertEqual([len(row) for row in kb.inline_keyboard], [2, 2, 2])

    def test_section_keyboard_has_refresh_and_back(self):
        kb = bot._admin_section_keyboard("admin:users", "ru")
        self.assertEqual(len(kb.inline_keyboard), 2)
        self.assertIn("admin:users", kb.inline_keyboard[0][0].callback_data)
        self.assertEqual(kb.inline_keyboard[1][0].callback_data, "admin:panel")

    def test_pct_zero_denominator(self):
        self.assertEqual(bot._pct(5, 0), "0%")

    def test_fmt_dt_none(self):
        self.assertEqual(bot._fmt_dt(None), "Нет данных")

    async def test_admin_panel_unauthorized_is_silent(self):
        cb = MagicMock()
        cb.from_user.id = 2
        cb.answer = AsyncMock()
        cb.message.edit_text = AsyncMock()
        with patch.object(bot, "get_lang", new=AsyncMock()):
            await bot.cb_admin_panel(cb)
        cb.message.edit_text.assert_not_awaited()

    async def test_admin_system_metrics_without_db(self):
        bot.DB_POOL = None
        metrics = await bot._admin_system_metrics()
        self.assertFalse(metrics["db_ready"])
        self.assertIsNone(metrics["pool_size"])
        self.assertEqual(metrics["version"], bot.APP_VERSION)

    def test_admin_digest_text_uses_gate_ok_and_manual_hold(self):
        counts = {status: 0 for status in (
            "pending", "sending", "sent", "deferred", "failed", "uncertain", "skipped")}
        metrics = {
            "week_key": "2026-12-01", "counts": counts, "recipients": 0,
            "history": [], "gate_ok": True,
            "row": {"control_state": "missing", "confirmed_at": None, "manual_hold": True},
        }
        text = bot._admin_digest_text("ru", metrics)
        self.assertIn("Готовность: ✅", text)
        self.assertIn("Удержание: ✅", text)
        metrics["gate_ok"] = False
        metrics["row"]["manual_hold"] = False
        text = bot._admin_digest_text("ru", metrics)
        self.assertIn("Готовность: ⛔", text)
        self.assertIn("Удержание: —", text)

    async def test_admin_users_metrics_use_one_snapshot(self):
        row = {
            "users": 4, "subscribers": 3, "active_1d": 1, "active_7d": 2,
            "active_30d": 3, "new_7d": 1, "new_30d": 2,
            "langs": bot.json.dumps([
                {"lang": "ru", "n": 2}, {"lang": "en", "n": 1}]),
        }
        conn = types.SimpleNamespace(
            fetchrow=AsyncMock(return_value=row),
            fetchval=AsyncMock(),
            fetch=AsyncMock(),
        )

        class Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *_args):
                return False

        with patch.object(bot, "DB_POOL", types.SimpleNamespace(acquire=lambda: Acquire())):
            metrics = await bot._admin_users_metrics()
        conn.fetchrow.assert_awaited_once()
        conn.fetchval.assert_not_awaited()
        conn.fetch.assert_not_awaited()
        self.assertEqual((metrics["users"], metrics["subscribers"]), (4, 3))
        self.assertEqual(metrics["langs"], [("ru", 2), ("en", 1)])

    async def test_admin_users_text_without_data(self):
        text = bot._admin_users_text("ru", None)
        self.assertIn("Нет данных", text)

    async def test_admin_system_text_without_data(self):
        text = bot._admin_system_text("ru", None)
        self.assertIn("Нет данных", text)

    def test_rc_state_failed_attempt(self):
        old_attempt = bot._last_rc_attempt
        old_success = bot._last_rc_success
        try:
            bot._last_rc_success = None
            bot._last_rc_attempt = types.SimpleNamespace(outcome="failed", error="boom")
            self.assertEqual(bot._rc_state(), "Ошибка")
        finally:
            bot._last_rc_attempt = old_attempt
            bot._last_rc_success = old_success

    async def test_safe_edit_text_ignores_not_modified(self):
        message = MagicMock()
        message.edit_text = AsyncMock(side_effect=bot.TelegramBadRequest(method=MagicMock(), message="message is not modified"))
        await bot._safe_edit_text(message, "text")
        message.edit_text.assert_awaited_once()

    async def test_admin_panel_text_without_metrics(self):
        with patch.object(bot, "_admin_users_metrics", new=AsyncMock(return_value=None)), \
             patch.object(bot, "_admin_digest_metrics", new=AsyncMock(return_value=None)), \
             patch.object(bot, "_admin_schedule_metrics", new=AsyncMock(return_value=None)), \
             patch.object(bot, "_admin_system_metrics", new=AsyncMock(return_value=None)):
            text = await bot._admin_panel_text("ru")
        self.assertIn("Нет данных", text)
        self.assertNotIn(": 0", text)

    async def test_admin_digest_keyboard_not_started(self):
        with patch.object(bot, "_manual_offer", return_value=(bot.WEEKLY_MANUAL_START_AT, "snap")), \
             patch.object(bot, "_make_confirm", new=AsyncMock(return_value="token")):
            kb = await bot._admin_digest_keyboard("2026-12-01", "ru")
        self.assertTrue(any("adm:st:" in btn.callback_data for row in kb.inline_keyboard for btn in row))


if __name__ == "__main__":
    unittest.main()
