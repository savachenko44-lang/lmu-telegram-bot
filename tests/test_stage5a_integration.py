"""Exercise Stage 5A with real PostgreSQL logins and a loopback webhook."""

import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import urlparse

import asyncpg
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestClient, TestServer

from test_stage3_integration import SKIP_REASON, TEST_DSN, TUE, WEEK_KEY, _test_dsn_ok, make_result
from test_stage5a import bot, callback_update, message_update


MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
STAGE3 = (MIGRATIONS / "001_stage3.sql").read_text(encoding="utf-8")
STAGE5A = (MIGRATIONS / "002_stage5a.sql").read_text(encoding="utf-8")
STAGE5B = (MIGRATIONS / "003_stage5b.sql").read_text(encoding="utf-8")
CLIENT_ROLES = ("anon", "authenticated", "service_role", "authenticator")
HEADERS = {"X-Telegram-Bot-Api-Secret-Token": "test_secret_value"}
B_TUE = datetime(2025, 1, 7, tzinfo=timezone.utc)
B_KEY = B_TUE.date().isoformat()


@unittest.skipUnless(_test_dsn_ok(), SKIP_REASON)
class Stage5aPostgresTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.name = "lmu_stage5a_" + uuid.uuid4().hex
        cls.password = uuid.uuid4().hex
        parsed = urlparse(TEST_DSN)._replace(path=f"/{cls.name}")
        endpoint = parsed.netloc.rsplit("@", 1)[-1]
        cls.owner_dsn = parsed.geturl()
        cls.app_dsn = parsed._replace(netloc=f"lmu_bot_app:{cls.password}@{endpoint}").geturl()
        cls.created_db = False
        cls.created_roles = []
        cls.addClassCleanup(lambda: asyncio.run(cls.drop_fixture()))
        asyncio.run(cls.create_fixture())

    @classmethod
    async def create_fixture(cls):
        manager = await asyncpg.connect(TEST_DSN)
        try:
            if await manager.fetchval("SELECT 1 FROM pg_roles WHERE rolname='lmu_bot_app'"):
                raise RuntimeError("an existing lmu_bot_app login would be modified by the fixture")
            await manager.execute(f"CREATE DATABASE {cls.name}")
            cls.created_db = True
            for role in CLIENT_ROLES:
                if not await manager.fetchval("SELECT 1 FROM pg_roles WHERE rolname=$1", role):
                    attributes = "NOLOGIN BYPASSRLS" if role == "service_role" else "NOLOGIN"
                    await manager.execute(f"CREATE ROLE {role} {attributes}")
                    cls.created_roles.append(role)
            owner = await asyncpg.connect(cls.owner_dsn)
            try:
                await owner.execute(STAGE3)
                await owner.execute(STAGE5A)
                await owner.execute(STAGE5B)
                cls.created_roles.append("lmu_bot_app")
                await owner.execute(f"ALTER ROLE lmu_bot_app LOGIN PASSWORD '{cls.password}'")
            finally:
                await owner.close()
        finally:
            await manager.close()

    @classmethod
    async def drop_fixture(cls):
        manager = await asyncpg.connect(TEST_DSN)
        try:
            if cls.created_db:
                await manager.execute(f"DROP DATABASE {cls.name}")
            for role in reversed(cls.created_roles):
                await manager.execute(f"DROP ROLE {role}")
        finally:
            await manager.close()

    async def asyncSetUp(self):
        self.owner = await asyncpg.connect(self.owner_dsn)
        self.addAsyncCleanup(self.owner.close)
        await self.owner.execute(
            "TRUNCATE subscribers, users, sent, lmu_schedule_state, lmu_week_state, lmu_control_capture, "
            "lmu_admin_action CASCADE"
        )
        await self.owner.execute(
            "DELETE FROM lmu_job WHERE week_key IS NULL; UPDATE lmu_schema_meta SET applied_at=NOW() WHERE version=1")
        self.app_pool = await asyncpg.create_pool(
            self.app_dsn, min_size=1, max_size=5, server_settings={"search_path": "pg_catalog, public, pg_temp"},
        )
        self.addAsyncCleanup(self.app_pool.close)
        self.enterContext(patch.object(bot, "DB_POOL", self.app_pool))
        self.enterContext(patch.object(bot, "_shutting_down", False))
        bot._SEEN_UPDATE_IDS.clear()
        bot._IN_FLIGHT_UPDATES.clear()
        bot._last_activity.clear()
        self.telegram = self.enterContext(patch.object(bot.Bot, "__call__", new=AsyncMock()))

    def stage5b_clock(self, now):
        self.clock = now
        test = self

        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return test.clock

        self.enterContext(patch.object(bot, "datetime", FixedClock))
        self.enterContext(patch.object(bot, "_db_now", side_effect=lambda conn: self.clock))
        self.enterContext(patch.object(bot, "_db_schedule_events", None))
        self.enterContext(patch.object(bot, "_db_schedule_loaded_at", None))
        self.enterContext(patch.object(bot, "_last_rc_success", None))
        self.enterContext(patch.object(bot, "_inflight_task", None))
        self.enterContext(patch.object(bot, "_write_cache_atomic"))

    async def stage5b_control(self, *, week_row=True):
        captured = B_TUE + timedelta(hours=9, minutes=45)
        control = make_result(start=captured, finish=captured, title="Control before update")
        if week_row:
            await self.owner.execute(
                "INSERT INTO lmu_week_state (week_key,control_state,control_signature,control_captured_at)"
                " VALUES ($1,'valid',$2,$3)", B_KEY, control.composition_signature, captured,
            )
        await self.owner.execute(
            "INSERT INTO lmu_control_capture (week_key,started_at,completed_at,status,composition_signature)"
            " VALUES ($1,$2,$2,'committed',$3)", B_KEY, captured, control.composition_signature,
        )

    async def stage5b_prepared(self, *chat_ids, result=None):
        await self.stage5b_control()
        await self.owner.execute(
            "UPDATE lmu_schema_meta SET applied_at=$1 WHERE version=1", B_TUE - timedelta(days=1),
        )
        for chat_id in chat_ids:
            await bot.subscribe(chat_id)
        if result is None:
            started = B_TUE + timedelta(hours=10, minutes=25)
            result = make_result(start=started, finish=started + timedelta(minutes=1), title="Confirmed release")
        with patch.object(bot, "update_rc_cache", return_value=result) as update:
            await bot.weekly_cycle()
        update.assert_awaited_once()
        return result

    async def open_webhook(self):
        app = web.Application()
        app.router.add_post("/webhook", bot.telegram_webhook)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    async def post(self, update):
        response = await self.client.post("/webhook", headers=HEADERS, json=update)
        return response.status

    async def test_reapplying_migration_preserves_settings_and_closes_direct_acl(self):
        # Simulate an existing schema, before ordering metadata and restrictive ACL.
        await self.owner.execute("""
            ALTER TABLE subscribers DROP COLUMN subscription_update_id, DROP COLUMN subscription_updated_at;
            DELETE FROM lmu_schema_meta WHERE version=2;
            INSERT INTO subscribers (chat_id, daily, lang, tz, offset_minutes, feedback_mode) VALUES
                (41, 1, 'en', 'UTC', -90, 1), (42, 0, 'uk', 'Europe/Kyiv', 0, 0);
            INSERT INTO users (chat_id) VALUES (41), (42);
            INSERT INTO sent VALUES ('legacy', 41, 'daily');
            GRANT SELECT (chat_id) ON subscribers TO PUBLIC;
            GRANT UPDATE (daily) ON subscribers TO anon;
            GRANT SELECT ON lmu_schedule_state TO authenticated;
            GRANT SELECT ON users TO service_role;
            GRANT SELECT ON sent TO authenticator;
            """)
        try:
            for _ in range(2):
                await self.owner.execute(STAGE3)
                await self.owner.execute(STAGE5A)
                await self.owner.execute(STAGE5B)
        finally:
            await self.owner.execute("ROLLBACK")
        self.assertTrue(await bot.validate_schema())
        self.assertEqual(
            await bot.all_subscribers(only_daily=True),
            [(41, 1, 1, 1, 1, "UTC", -90, "en")],
        )
        self.assertFalse(await bot.is_subscribed(42))
        self.assertEqual(await bot.get_lang(42), "uk")
        self.assertEqual(await bot.get_tz(42), "Europe/Kyiv")
        self.assertTrue(await bot.get_feedback_mode(41))
        self.assertTrue(await bot.already_sent("legacy", 41, "daily"))
        self.assertEqual(await self.owner.fetchval("SELECT count(*) FROM users"), 2)
        self.assertEqual(await self.owner.fetchval(
            "SELECT count(*) FROM subscribers WHERE subscription_update_id IS NULL"), 2)
        for role in CLIENT_ROLES:
            for table in ("subscribers", "lmu_schedule_state"):
                with self.subTest(role=role, table=table):
                    async with self.owner.transaction():
                        await self.owner.execute(f"SET LOCAL ROLE {role}")
                        with self.assertRaises(asyncpg.InsufficientPrivilegeError):
                            await self.owner.fetchval(f"SELECT count(*) FROM public.{table}")

    async def test_schema_guard_rejects_missing_columns_keys_policy_and_inactive_rls(self):
        cases = (
            ("ALTER TABLE users RENAME COLUMN last_seen TO missing_last_seen",
             "ALTER TABLE users RENAME COLUMN missing_last_seen TO last_seen", r"users\.last_seen"),
            ("ALTER TABLE lmu_control_capture DROP CONSTRAINT lmu_control_capture_pkey",
             "ALTER TABLE lmu_control_capture ADD PRIMARY KEY (week_key)", "constraint on lmu_control_capture"),
            ("DROP POLICY lmu_bot_access ON subscribers",
             "CREATE POLICY lmu_bot_access ON subscribers FOR ALL TO lmu_bot_app USING (true) WITH CHECK (true)",
             "RLS policies"),
            ("ALTER TABLE sent DISABLE ROW LEVEL SECURITY",
             "ALTER TABLE sent ENABLE ROW LEVEL SECURITY", "RLS is inactive"),
        )
        for change, restore, reason in cases:
            with self.subTest(change=change):
                await self.owner.execute(change)
                try:
                    with self.assertRaisesRegex(RuntimeError, reason):
                        await bot.validate_schema()
                finally:
                    await self.owner.execute(restore)
        self.assertTrue(await bot.validate_schema())

    async def test_startup_rejects_wrong_login_and_unexpected_or_missing_dml(self):
        with patch.object(bot, "DATABASE_URL", self.owner_dsn):
            with self.assertRaisesRegex(RuntimeError, "restricted lmu_bot_app"):
                await bot.init_db_with_retry()
        cases = (
            ("ALTER ROLE lmu_bot_app BYPASSRLS", "ALTER ROLE lmu_bot_app NOBYPASSRLS", "restricted lmu_bot_app"),
            ("GRANT authenticated TO lmu_bot_app WITH INHERIT FALSE", "REVOKE authenticated FROM lmu_bot_app",
             "restricted lmu_bot_app"),
            ("GRANT CREATE ON SCHEMA public TO lmu_bot_app", "REVOKE CREATE ON SCHEMA public FROM lmu_bot_app",
             "restricted lmu_bot_app"),
            ("GRANT DELETE ON subscribers TO lmu_bot_app", "REVOKE DELETE ON subscribers FROM lmu_bot_app",
             "subscribers DELETE"),
            ("REVOKE UPDATE ON lmu_job FROM lmu_bot_app", "GRANT UPDATE ON lmu_job TO lmu_bot_app",
             "lmu_job UPDATE"),
        )
        for change, restore, reason in cases:
            with self.subTest(change=change):
                await self.owner.execute(change)
                try:
                    with patch.object(bot, "DATABASE_URL", self.app_dsn):
                        with self.assertRaisesRegex(RuntimeError, reason):
                            await bot.init_db_with_retry()
                finally:
                    await self.owner.execute(restore)
        async with self.app_pool.acquire() as conn:
            for sql in ("DELETE FROM subscribers WHERE chat_id=0", "TRUNCATE lmu_job",
                        "ALTER TABLE users ADD COLUMN forbidden integer", "CREATE TABLE public.forbidden (id integer)"):
                with self.assertRaises(asyncpg.InsufficientPrivilegeError):
                    await conn.execute(sql)

    async def test_inherited_or_settable_client_column_grant_is_rejected(self):
        role = "lmu_acl_" + uuid.uuid4().hex
        await self.owner.execute(f"CREATE ROLE {role} NOLOGIN")
        try:
            await self.owner.execute(f"""
                GRANT SELECT (chat_id) ON subscribers TO {role};
                GRANT {role} TO authenticated WITH INHERIT FALSE;
                """)
            with self.assertRaisesRegex(RuntimeError, r"unexpected client privileges: authenticated on subscribers"):
                await bot.validate_schema()
            await self.owner.execute(f"GRANT {role} TO authenticated WITH INHERIT TRUE, SET FALSE")
            with self.assertRaisesRegex(RuntimeError, r"unexpected client privileges: authenticated on subscribers"):
                await bot.validate_schema()
        finally:
            await self.owner.execute(f"REVOKE SELECT (chat_id) ON subscribers FROM {role}")
            await self.owner.execute(f"DROP ROLE {role}")

    async def test_main_starts_and_performs_database_operations_under_the_real_app_login(self):
        ready = asyncio.Event()
        restored_action = asyncio.Event()
        signal_handlers = []
        sites = []
        real_site = web.TCPSite

        def local_site(runner, **kwargs):
            site = real_site(runner, host="127.0.0.1", port=0)
            sites.append(site)
            return site

        async def register(*args, **kwargs):
            ready.set()

        async def update_schedule(*, reason, force=False, job=None, before_request=None):
            if reason == "admin":
                restored_action.set()
            return make_result()

        await bot._enqueue_admin_action("message:1:990", "refresh", 1)
        loop = SimpleNamespace(add_signal_handler=lambda sig, handler: signal_handlers.append(handler))
        test_task = asyncio.current_task()
        scheduler = bot.AsyncIOScheduler(timezone="UTC")
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(bot, "DATABASE_URL", self.app_dsn), \
                patch.object(bot, "DATA_DIR", Path(directory)), \
                patch.object(bot, "DB_POOL", None), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "REAL_GET_RUNNING_LOOP", return_value=loop), \
                patch.object(bot, "REAL_ALL_TASKS", side_effect=lambda: asyncio.all_tasks() - {test_task}), \
                patch.object(bot.web, "TCPSite", side_effect=local_site), \
                patch.object(bot.bot, "set_webhook", new=AsyncMock(side_effect=register)) as registration, \
                patch.object(bot, "update_rc_cache", new=AsyncMock(side_effect=update_schedule)):
            task = asyncio.create_task(bot.main())
            try:
                await asyncio.wait_for(ready.wait(), 5)
                await asyncio.wait_for(restored_action.wait(), 5)
                port = sites[0]._server.sockets[0].getsockname()[1]
                url = f"http://127.0.0.1:{port}"
                async with ClientSession() as client:
                    async with client.get(url + "/healthz") as response:
                        self.assertEqual(response.status, 200)
                        status = await response.json()
                        self.assertTrue(status["db_ready"])
                        self.assertTrue(status["scheduler_running"])
                    async with client.post(url + "/webhook", headers=HEADERS, json=message_update(
                            1000, "/subscribe", chat_id=42, sender_id=42)) as response:
                        self.assertEqual(response.status, 200)
                registration.assert_awaited_once()
                async with bot.DB_POOL.acquire() as conn:
                    self.assertEqual(await conn.fetchval("SELECT current_user"), "lmu_bot_app")
                    self.assertTrue(await conn.fetchval("SELECT row_security_active('public.subscribers')"))
                self.assertTrue(await bot.is_subscribed(42))
                await bot.set_lang(42, "en")
                await bot.set_tz(42, "UTC", 120)
                self.assertEqual(await bot.get_lang(42), "en")
                self.assertEqual(await bot.get_offset_minutes(42), 120)
                await bot.mark_sent("event", 42, "digest")
                self.assertTrue(await bot.already_sent("event", 42, "digest"))
                capture = await bot.begin_control_capture(TUE + timedelta(hours=9, minutes=50))
                with patch.object(bot, "_db_now", return_value=make_result().finished_at):
                    self.assertTrue(await bot.publish_schedule(make_result(), capture))
                self.assertTrue(await bot.get_control_capture(WEEK_KEY))
                now = datetime.now(timezone.utc)
                allow, end = now - timedelta(hours=1), now + timedelta(hours=1)
                async with bot.DB_POOL.acquire() as conn:
                    async with conn.transaction():
                        await bot._lock_week(conn, WEEK_KEY)
                        self.assertTrue(await bot.confirm_week_snapshot(conn, make_result(), WEEK_KEY))
                        self.assertTrue(await bot.freeze_recipients(WEEK_KEY, allow, end, conn=conn))
                job_id = f"weekly_digest:{WEEK_KEY}"
                claimed, job_attempt = await bot.claim_job(job_id, "weekly_digest", WEEK_KEY, now)
                self.assertTrue(claimed)
                recipient_attempt = uuid.uuid4().hex
                self.assertTrue(await bot.claim_recipient(
                    WEEK_KEY, 42, recipient_attempt, job_id, job_attempt, allow, end))
                await bot.finish_recipient(WEEK_KEY, 42, recipient_attempt, "sent")
                await bot.finish_job(job_id, job_attempt)
                # main() уже доставил final_alert через scheduler: повторный
                # захват доставленного уведомления запрещён.
                await bot.ensure_notification(WEEK_KEY)
                reclaimed, _ = await bot.claim_notification(WEEK_KEY, "final_alert")
                self.assertFalse(reclaimed, "delivered alert must not be claimed twice")
                # Свежее уведомление захватывается штатно.
                await self.owner.execute(
                    "DELETE FROM lmu_admin_notification WHERE week_key=$1", WEEK_KEY)
                await bot.ensure_notification(WEEK_KEY)
                claimed, attempt = await bot.claim_notification(WEEK_KEY, "final_alert")
                self.assertTrue(claimed)
                await bot.finish_notification(WEEK_KEY, "final_alert", attempt, "delivered")
                await self.owner.execute("""
                    UPDATE users SET last_seen=NOW()-INTERVAL '120 days' WHERE chat_id=42;
                    INSERT INTO users (chat_id,last_seen) VALUES (43,NOW()-INTERVAL '120 days');
                    INSERT INTO lmu_week_state (week_key,send_completed_at,updated_at)
                        VALUES ('2026-01-06',NOW(),NOW()-INTERVAL '120 days');
                    INSERT INTO lmu_week_recipient (week_key, chat_id, status)
                        VALUES ('2026-01-06',42,'sent');
                    """)
                await bot.cleanup_inactive()
                await bot.cleanup_admin_actions()
                await bot.retention_cleanup()
                self.assertEqual([row["chat_id"] for row in await self.owner.fetch("SELECT chat_id FROM users")], [42])
                self.assertTrue(await bot.is_subscribed(42))
                self.assertIsNone(await bot.get_week_row("2026-01-06"))
                self.assertEqual(await self.owner.fetchval(
                    "SELECT count(*) FROM lmu_week_recipient WHERE week_key='2026-01-06'"), 0)
            finally:
                if signal_handlers:
                    signal_handlers[0]()
                await asyncio.wait_for(task, 10)

    async def test_commands_and_buttons_keep_the_latest_consent_across_retries_and_sequence_reset(self):
        await self.open_webhook()
        chat = {"chat_id": 42, "sender_id": 42}
        updates = (
            (message_update(210, "/unsubscribe", **chat), False),
            (callback_update(209, "menu:sub", **chat), False),
            (callback_update(212, "menu:sub", **chat), True),
            (message_update(211, "/unsubscribe", **chat), True),
            (callback_update(214, "menu:unsub", **chat), False),
            (message_update(213, "/subscribe", **chat), False),
        )
        for update, expected in updates:
            self.assertEqual(await self.post(update), 200)
            self.assertEqual(await bot.is_subscribed(42), expected)
        bot._SEEN_UPDATE_IDS.clear()  # Process restarted, PostgreSQL still remembers consent ordering.
        self.assertEqual(await self.post(updates[-1][0]), 200)
        self.assertFalse(await bot.is_subscribed(42))
        await self.owner.execute(
            "UPDATE subscribers SET subscription_updated_at=NOW()-INTERVAL '7 days' WHERE chat_id=42")
        self.assertEqual(await self.post(message_update(9, "/subscribe", **chat)), 200)
        self.assertTrue(await bot.is_subscribed(42))
        self.assertEqual(await self.owner.fetchval(
            "SELECT subscription_update_id FROM subscribers WHERE chat_id=42"), 9)

    async def test_real_database_failure_does_not_ack_or_consume_subscription_callback(self):
        await self.open_webhook()
        await bot.subscribe(42)
        payload = callback_update(310, "menu:unsub", chat_id=42, sender_id=42)
        await self.owner.execute("REVOKE UPDATE ON subscribers FROM lmu_bot_app")
        try:
            self.assertEqual(await self.post(payload), 503)
            self.telegram.assert_not_awaited()
            self.assertTrue(await bot.is_subscribed(42))
        finally:
            await self.owner.execute("GRANT UPDATE ON subscribers TO lmu_bot_app")
        self.assertEqual(await self.post(payload), 200)
        self.assertFalse(await bot.is_subscribed(42))

    async def test_concurrent_subscription_updates_keep_the_highest_id(self):
        await self.open_webhook()
        chat = {"chat_id": 42, "sender_id": 42}
        payloads = (
            callback_update(325, "menu:unsub", **chat),
            message_update(323, "/subscribe", **chat),
            callback_update(324, "menu:sub", **chat),
        )
        self.assertEqual(await asyncio.gather(*(self.post(payload) for payload in payloads)), [200] * 3)
        self.assertFalse(await bot.is_subscribed(42))
        self.assertEqual(await self.owner.fetchval(
            "SELECT subscription_update_id FROM subscribers WHERE chat_id=42"), 325)

    async def test_long_admin_actions_ack_after_commit_and_run_outside_webhook(self):
        await self.open_webhook()
        started = asyncio.Event()
        release = asyncio.Event()

        async def slow_action(action):
            started.set()
            await release.wait()

        refresh = message_update(401, "/refresh")
        actions = (refresh, callback_update(402, "admin:refresh"), message_update(403, "/broadcast text"))
        await self.owner.execute("REVOKE INSERT ON lmu_admin_action FROM lmu_bot_app")
        try:
            self.assertEqual(await self.post(refresh), 503)
            self.assertEqual(await self.owner.fetchval("SELECT count(*) FROM lmu_admin_action"), 0)
        finally:
            await self.owner.execute("GRANT INSERT ON lmu_admin_action TO lmu_bot_app")
        run = AsyncMock(side_effect=slow_action)
        with patch.object(bot, "_run_admin_action", run):
            for action in actions:
                self.assertEqual(await self.post(action), 200)
            run.assert_not_awaited()
            self.assertEqual(await self.owner.fetchval(
                "SELECT count(*) FROM lmu_admin_action WHERE state='pending'"), 3)
            worker = asyncio.create_task(bot.process_admin_action())
            try:
                await asyncio.wait_for(started.wait(), 2)
                self.assertEqual(await self.post(message_update(404, "/subscribe")), 200)
                self.assertTrue(await bot.is_subscribed(1))
                self.assertFalse(worker.done())
            finally:
                release.set()
                await worker
            bot._SEEN_UPDATE_IDS.clear()
            for action in actions:
                self.assertEqual(await self.post(action), 200)
            self.assertEqual(await self.owner.fetchval("SELECT count(*) FROM lmu_admin_action"), 3)
            run.assert_awaited_once()

    async def test_manual_admin_buttons_are_durable_expiring_and_single_use(self):
        await self.open_webhook()
        with patch.object(bot, "manual_cycle_key", return_value=WEEK_KEY):
            for index, (expected_kind, state) in enumerate((
                    (bot.WEEKLY_MANUAL_START_AT, "not_started"),
                    (bot.WEEKLY_MANUAL_RESUME_AT, "partial"))):
                with self.subTest(kind=expected_kind):
                    # Eligibility is exercised by Stage 5B; here test the durable
                    # webhook acceptance protocol independently of the chosen date.
                    with patch.object(bot, "_manual_offer", return_value=(expected_kind, None)):
                        keyboard = await bot._admin_keyboard(WEEK_KEY, state)
                    action = keyboard.inline_keyboard[1][0].callback_data
                    request_key = f"digest:{action.split(':')[2]}"
                    payload = callback_update(501 + index * 10, action)
                    await self.owner.execute("REVOKE UPDATE ON lmu_admin_action FROM lmu_bot_app")
                    try:
                        self.assertEqual(await self.post(payload), 503)
                        self.assertEqual(await self.owner.fetchval(
                            "SELECT state FROM lmu_admin_action WHERE request_key=$1", request_key), "offered")
                    finally:
                        await self.owner.execute("GRANT UPDATE ON lmu_admin_action TO lmu_bot_app")
                    self.assertEqual(await self.post(payload), 200)
                    self.assertEqual(await self.post(callback_update(502 + index * 10, action)), 200)
                    with patch.object(bot, "_run_manual_digest", new=AsyncMock()) as run:
                        self.assertTrue(await bot.process_admin_action())
                        self.assertFalse(await bot.process_admin_action())
                        self.assertEqual(run.await_args.args[0], expected_kind)
                        run.assert_awaited_once()
                    self.assertEqual(await self.post(callback_update(503 + index * 10, action)), 200)
                    self.assertEqual(await self.owner.fetchval(
                        "SELECT state FROM lmu_admin_action WHERE request_key=$1", request_key), "completed")
            token = await bot._make_confirm(bot.WEEKLY_MANUAL_START_AT, WEEK_KEY, "none")
            await self.owner.execute(
                "UPDATE lmu_admin_action SET expires_at=NOW()-INTERVAL '1 second' WHERE request_key=$1",
                f"digest:{token}")
            self.assertEqual(await self.post(callback_update(580, f"adm:st:{token}")), 200)
            self.assertFalse(await bot.process_admin_action())
            self.assertTrue(self.telegram.await_args.args[0].show_alert)

    async def test_real_broadcast_skips_subscriber_who_opts_out_after_the_recipient_list(self):
        await self.open_webhook()
        recipients = {41, 42, 43}
        for chat_id in recipients:
            await bot.subscribe(chat_id)
        delivered = []
        opted_out = []

        async def send(chat_id, text, **kwargs):
            if text != "local test":
                return
            delivered.append(chat_id)
            if not opted_out:
                opted_out.append(next(iter(recipients - {chat_id})))
                self.assertEqual(await self.post(message_update(
                    701, "/unsubscribe", chat_id=opted_out[0], sender_id=opted_out[0])), 200)

        with patch.object(bot.bot, "send_message", new=AsyncMock(side_effect=send)):
            self.assertEqual(await self.post(message_update(700, "/broadcast local test")), 200)
            self.assertTrue(await bot.process_admin_action())
        self.assertEqual(len(delivered), 2)
        self.assertEqual(set(delivered), recipients - set(opted_out))

    async def test_real_broadcast_does_not_send_if_the_database_denies_the_subscription_check(self):
        await self.open_webhook()
        for chat_id in (41, 42, 43):
            await bot.subscribe(chat_id)
        delivered = []

        async def send(chat_id, text, **kwargs):
            if text == "local test":
                delivered.append(chat_id)
                await self.owner.execute("REVOKE SELECT ON subscribers FROM lmu_bot_app")

        outbound = AsyncMock(side_effect=send)
        with patch.object(bot.bot, "send_message", outbound):
            self.assertEqual(await self.post(message_update(800, "/broadcast local test")), 200)
            try:
                self.assertTrue(await bot.process_admin_action())
            finally:
                await self.owner.execute("GRANT SELECT ON subscribers TO lmu_bot_app")
        self.assertEqual(len(delivered), 1)
        self.assertIn("ошибок: 2", outbound.await_args.args[1])

    async def test_5b_published_daily_is_visible_and_recovers_without_files(self):
        self.stage5b_clock(B_TUE + timedelta(hours=9, minutes=55))
        old = make_result(start=self.clock, finish=self.clock, title="Old Daily")
        await bot.publish_schedule(old)
        self.assertTrue(await bot.restore_schedule_from_db())
        new = make_result(start=self.clock, finish=self.clock, title="New Daily")
        with patch.object(bot, "fetch_racecontrol_events", return_value=bot.ParseResult(list(new.snapshot), {})):
            bot._write_cache_atomic.side_effect = bot.ScheduleWriteError("disk full")
            result = await bot.update_rc_cache(force=True)
        self.assertTrue(result.ok)
        self.assertEqual(bot.load_events()[0]["title"], "New Daily")
        self.clock += timedelta(days=3)
        bot._db_schedule_events = None
        bot._db_schedule_loaded_at = None
        self.assertTrue(await bot.restore_schedule_from_db())
        self.assertEqual(bot.load_events()[0]["title"], "New Daily")
        await self.owner.execute("UPDATE lmu_schedule_state SET source='WEC'")
        bot._db_schedule_events = None
        bot._db_schedule_loaded_at = None
        self.assertFalse(await bot.restore_schedule_from_db())
        self.assertEqual(bot.load_events(), [])

    async def test_5b_rejected_publication_preserves_file_and_command_cache(self):
        self.stage5b_clock(B_TUE + timedelta(hours=9, minutes=50))
        events = make_result(start=self.clock, finish=self.clock, title="Existing Daily")
        self.assertTrue(await bot.publish_schedule(events))
        self.assertTrue(await bot.restore_schedule_from_db())
        bot._write_cache_atomic.reset_mock()
        with patch.object(bot, "fetch_racecontrol_events", return_value=bot.ParseResult(list(events.snapshot), {})), \
                patch.object(bot, "publish_schedule", return_value=False):
            self.assertFalse((await bot.update_rc_cache(force=True)).ok)
        bot._write_cache_atomic.assert_not_called()
        self.assertEqual(bot.load_events()[0]["title"], "Existing Daily")
        self.assertIsNone(bot._last_rc_success)

    async def test_5b_control_clock_is_read_after_waiting_for_the_capture_row(self):
        self.stage5b_clock(B_TUE + timedelta(hours=9, minutes=59))
        capture_id = await bot.begin_control_capture(self.clock)
        result = make_result(start=self.clock, finish=self.clock, title="Crossing the boundary")
        reached = asyncio.Event()
        normal_lock = bot._lock_week

        async def locked(conn, key):
            await normal_lock(conn, key)
            reached.set()

        with patch.object(bot, "_lock_week", side_effect=locked), \
                patch.object(bot, "_db_now", side_effect=lambda conn: self.clock) as clock:
            async with self.owner.transaction():
                await self.owner.fetchval("SELECT 1 FROM lmu_control_capture WHERE week_key=$1 FOR UPDATE", B_KEY)
                publish = asyncio.create_task(bot.publish_schedule(result, capture_id))
                await asyncio.wait_for(reached.wait(), 2)
                self.assertFalse(publish.done())
                clock.assert_not_awaited()
                self.clock = B_TUE + timedelta(hours=10)
            self.assertTrue(await publish)
        self.assertEqual((await bot.get_control_capture(B_KEY))["status"], "failed")
        self.assertEqual((await bot.get_week_row(B_KEY))["control_state"], "missing")
        self.assertIsNone(await bot.get_control_capture(bot.control_target_week(self.clock)))
        self.assertTrue(await bot.restore_schedule_from_db())
        self.assertEqual(bot.load_events()[0]["title"], "Crossing the boundary")

    async def test_5b_due_time_and_fencing_survive_restart(self):
        now = await self.owner.fetchval("SELECT clock_timestamp()")
        job_id = f"weekly_cycle:{B_KEY}"
        claimed, attempt = await bot.claim_job(job_id, "weekly_cycle", B_KEY, now)
        self.assertTrue(claimed)
        future = now + timedelta(minutes=15)
        self.assertTrue(await bot.reschedule_job(job_id, future, attempt_id=attempt))
        row = await self.owner.fetchrow("SELECT * FROM lmu_job WHERE job_id=$1", job_id)
        self.assertEqual(row["run_at"], future)
        self.assertIsNone(row["lease_until"])
        self.assertFalse((await bot.claim_job(job_id, "weekly_cycle", B_KEY, now))[0])
        self.assertFalse(await bot.reschedule_job(job_id, now, attempt_id=attempt))
        await self.owner.execute("UPDATE lmu_job SET run_at=clock_timestamp() WHERE job_id=$1", job_id)
        first, second = await asyncio.gather(
            bot.claim_job(job_id, "weekly_cycle", B_KEY, now),
            bot.claim_job(job_id, "weekly_cycle", B_KEY, now),
        )
        self.assertEqual([first[0], second[0]].count(True), 1)

    async def test_5b_daily_retries_keep_attempt_and_deadline_after_restart(self):
        now = await self.owner.fetchval("SELECT clock_timestamp()")
        slot = now.replace(hour=0, minute=25, second=0, microsecond=0)
        day = slot.date().isoformat()
        self.stage5b_clock(max(slot, min(now, slot + timedelta(hours=22))))
        if now < slot:
            await self.owner.execute(
                "INSERT INTO lmu_job(job_id,kind,run_at,payload) VALUES "
                "('daily_update','daily_update',clock_timestamp(),jsonb_build_object('date',$1::text,'attempt',1))",
                day,
            )
        with patch.object(bot, "update_rc_cache", return_value=None) as update, \
                patch.object(bot, "alert_admin", new=AsyncMock()) as alert:
            await bot.daily_update_job()
            row = await self.owner.fetchrow("SELECT * FROM lmu_job WHERE job_id='daily_update'")
            self.assertEqual(bot._json(row["payload"]), {"date": day, "attempt": 2})
            self.assertEqual(row["state"], "planned")
            self.assertEqual(row["run_at"], self.clock + timedelta(minutes=10))
            self.assertIsNone(row["attempt_id"])
            await self.owner.execute(
                "UPDATE lmu_job SET run_at=clock_timestamp()+interval '1 minute' WHERE job_id='daily_update'")
            await bot._run_daily_retry(day)
            self.assertEqual(update.await_count, 1)
            for _ in range(2):
                await self.owner.execute("UPDATE lmu_job SET run_at=clock_timestamp() WHERE job_id='daily_update'")
                await bot._run_daily_retry(day)
            self.assertEqual(update.await_count, 3)
            alert.assert_awaited_once()
            self.assertEqual(await self.owner.fetchval("SELECT state FROM lmu_job WHERE job_id='daily_update'"),
                             "abandoned")

    async def test_5b_startup_recovers_daily_job_after_missed_cron(self):
        now = await self.owner.fetchval("SELECT clock_timestamp()")
        slot = now.replace(hour=0, minute=25, second=0, microsecond=0)
        day = slot.date().isoformat()
        self.stage5b_clock(slot - timedelta(seconds=1))
        with patch.object(bot, "scheduler") as scheduler, \
                patch.object(bot, "_job_update", return_value=None) as update:
            await bot.reconcile()
            self.assertIsNone(await self.owner.fetchrow("SELECT * FROM lmu_job WHERE job_id='daily_update'"))
            self.clock = slot + timedelta(minutes=15)
            await bot.reconcile()
            row = await self.owner.fetchrow("SELECT run_at,payload FROM lmu_job WHERE job_id='daily_update'")
            self.assertEqual(row["run_at"], slot)
            self.assertEqual(bot._json(row["payload"]), {"date": day, "attempt": 1})
            update.assert_not_awaited()
            if now < slot:
                # SQL claims still enforce the actual database deadline.
                await self.owner.execute("UPDATE lmu_job SET run_at=clock_timestamp() WHERE job_id='daily_update'")
                await bot.reconcile()
            wake = next(call for call in scheduler.add_job.call_args_list
                        if call.kwargs["args"][0] == "daily_update")
            await wake.args[0](*wake.kwargs["args"])
            update.assert_awaited_once()
            self.assertEqual(update.await_args.args[1], "daily")
            self.assertEqual(bot._json(await self.owner.fetchval(
                "SELECT payload FROM lmu_job WHERE job_id='daily_update'")), {"date": day, "attempt": 2})

    async def test_5b_daily_rollover_does_not_run_previous_date(self):
        now = await self.owner.fetchval("SELECT clock_timestamp()")
        yesterday = (now.date() - timedelta(days=1)).isoformat()
        self.stage5b_clock(now.replace(hour=0, minute=40, second=0, microsecond=0))
        await self.owner.execute(
            "INSERT INTO lmu_job (job_id,kind,run_at,payload) VALUES "
            "('daily_update','daily_update',clock_timestamp(),jsonb_build_object('date',$1::text,'attempt',3))",
            yesterday,
        )
        with patch.object(bot, "_job_update", new=AsyncMock()) as update, patch.object(bot, "scheduler"):
            await bot._run_daily_retry(yesterday)
            self.assertEqual(await self.owner.fetchval(
                "SELECT state FROM lmu_job WHERE job_id='daily_update'"), "abandoned")
            await bot.reconcile()
            await bot._run_daily_retry(yesterday)
        update.assert_not_awaited()
        row = await self.owner.fetchrow("SELECT state,payload FROM lmu_job WHERE job_id='daily_update'")
        self.assertEqual(row["state"], "planned")
        self.assertEqual(bot._json(row["payload"]), {"date": now.date().isoformat(), "attempt": 1})

    async def test_5b_stale_daily_worker_cannot_claim_new_utc_date(self):
        now = await self.owner.fetchval("SELECT clock_timestamp()")
        yesterday = (now.date() - timedelta(days=1)).isoformat()
        self.stage5b_clock(now.replace(hour=0, minute=40, second=0, microsecond=0))
        await self.owner.execute(
            "INSERT INTO lmu_job (job_id,kind,run_at,payload) VALUES "
            "('daily_update','daily_update',clock_timestamp(),jsonb_build_object('date',$1::text,'attempt',3))",
            yesterday,
        )
        claim = bot.claim_job

        async def rotate_before_claim(*args, **kwargs):
            await bot._ensure_daily_job()
            await self.owner.execute("UPDATE lmu_job SET run_at=clock_timestamp() WHERE job_id='daily_update'")
            return await claim(*args, **kwargs)

        with patch.object(bot, "claim_job", side_effect=rotate_before_claim), \
                patch.object(bot, "_job_update", new=AsyncMock()) as update:
            await bot._run_daily_retry(yesterday)
        update.assert_not_awaited()
        row = await self.owner.fetchrow("SELECT state,payload,attempt_id FROM lmu_job WHERE job_id='daily_update'")
        self.assertEqual(row["state"], "planned")
        self.assertEqual(bot._json(row["payload"]), {"date": now.date().isoformat(), "attempt": 1})
        self.assertIsNone(row["attempt_id"])

    async def test_5b_reconcile_after_cold_start_uses_confirmed_snapshot_not_latest(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        confirmed = await self.stage5b_prepared(41, 42)
        job_id = f"weekly_digest:{B_KEY}"
        job_before = await self.owner.fetchrow("SELECT * FROM lmu_job WHERE job_id=$1", job_id)
        self.assertEqual(job_before["run_at"], B_TUE + timedelta(hours=10, minutes=30))
        self.assertEqual(await self.owner.fetchval(
            "SELECT state FROM lmu_job WHERE job_id=$1", f"weekly_cycle:{B_KEY}"), "completed")
        await self.owner.execute("DELETE FROM lmu_job WHERE job_id=$1", job_id)
        newer = make_result(start=self.clock, finish=self.clock, title="Unconfirmed new release")
        await bot.publish_schedule(newer)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(bot, "WEEK_CONTROL_PATH", Path(directory) / "absent.json"), \
                patch.object(bot, "_blocked_control_weeks", {B_KEY}), \
                patch.object(bot, "scheduler") as scheduler, \
                patch.object(bot, "fetch_racecontrol_events", new=AsyncMock()) as fetch, \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.reconcile()
            self.assertEqual(bot.load_events()[0]["title"], "Unconfirmed new release")
            wake = scheduler.add_job.call_args
            await wake.args[0](*wake.kwargs["args"])
        fetch.assert_not_awaited()
        self.assertEqual([call.args[0] for call in outbound.await_args_list], [41, 42])
        self.assertTrue(all(confirmed.snapshot[0]["title"] in call.args[1] for call in outbound.await_args_list))

    async def test_5b_digest_does_not_abandon_a_job_woken_before_1030(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41)
        await self.owner.execute(
            "UPDATE lmu_job SET run_at=clock_timestamp() WHERE kind='weekly_digest'")
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_digest(key=B_KEY)
            outbound.assert_not_awaited()
            self.assertEqual(await self.owner.fetchval(
                "SELECT state FROM lmu_job WHERE kind='weekly_digest'"), "planned")
            self.clock = B_TUE + timedelta(hours=10, minutes=30)
            await bot.weekly_digest(key=B_KEY)
            outbound.assert_awaited_once()

    async def test_5b_stop_after_telegram_success_db_error_and_resume_only_remainder(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42, 43)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        failure = asyncpg.ConnectionDoesNotExistError()
        with patch.object(bot, "finish_recipient", side_effect=failure), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            with self.assertRaises(asyncpg.ConnectionDoesNotExistError):
                await bot.weekly_digest(key=B_KEY)
            outbound.assert_awaited_once()
        self.assertEqual(await self.owner.fetchval(
            "SELECT status FROM lmu_week_recipient WHERE chat_id=41"), "sending")
        await self.owner.execute(
            "UPDATE lmu_job SET lease_until=NOW()-interval '1 second' WHERE state='running'; "
            "UPDATE lmu_week_recipient SET lease_until=NOW()-interval '1 second' WHERE status='sending';"
        )
        await bot.expire_stale_claims()
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_digest(key=B_KEY)
        self.assertEqual([c.args[0] for c in outbound.await_args_list], [42, 43])
        self.assertEqual(await self.owner.fetchval("SELECT status FROM lmu_week_recipient WHERE chat_id=41"),
                         "uncertain")
        self.assertIsNotNone((await bot.get_week_row(B_KEY))["send_completed_at"])

    async def test_5b_system_error_count_is_durable_and_stops_before_rest_of_audience(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(*range(1, 14))
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        failures = 0

        async def fail_then_exit(chat_id, text):
            nonlocal failures
            failures += 1
            if failures == 5:
                raise asyncio.CancelledError()
            raise asyncio.TimeoutError()

        with patch.object(bot.bot, "send_message", side_effect=fail_then_exit):
            with self.assertRaises(asyncio.CancelledError):
                await bot.weekly_digest(key=B_KEY)
        self.assertEqual((await bot.get_week_row(B_KEY))["system_failures"], 4)
        await self.owner.execute(
            "UPDATE lmu_job SET lease_until=NOW()-interval '1 second' WHERE state='running'; "
            "UPDATE lmu_week_recipient SET lease_until=NOW()-interval '1 second' WHERE status='sending';"
        )
        await bot.expire_stale_claims()
        with patch.object(bot.bot, "send_message", side_effect=asyncio.TimeoutError) as outbound:
            await bot.weekly_digest(key=B_KEY)
            self.assertEqual([c.args[0] for c in outbound.await_args_list], [6, 7, 8, 9, 10, 11])
        self.assertEqual((await bot.get_week_row(B_KEY))["system_failures"], 10)
        self.assertEqual(await self.owner.fetchval(
            "SELECT count(*) FROM lmu_week_recipient WHERE status='pending'"), 2)

    async def test_5b_chat_refusal_does_not_reset_system_error_streak(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(*range(1, 13))
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        forbidden = bot.TelegramForbiddenError(method=None, message="local test")
        outcomes = [asyncio.TimeoutError()] * 9 + [forbidden, asyncio.TimeoutError(), None]
        with patch.object(bot.bot, "send_message", side_effect=outcomes) as outbound:
            await bot.weekly_digest(key=B_KEY)
        self.assertEqual([call.args[0] for call in outbound.await_args_list], list(range(1, 12)))
        self.assertEqual((await bot.get_week_row(B_KEY))["system_failures"], 10)
        rows = await self.owner.fetch("SELECT chat_id,status FROM lmu_week_recipient WHERE chat_id >= 10 "
                                      "ORDER BY chat_id")
        self.assertEqual([(r["chat_id"], r["status"]) for r in rows],
                         [(10, "skipped"), (11, "uncertain"), (12, "pending")])

    async def test_5b_last_expired_recipient_closes_week_and_cannot_resume(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        with patch.object(bot.bot, "send_message", side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await bot.weekly_digest(key=B_KEY)
        await self.owner.execute(
            "UPDATE lmu_week_recipient SET lease_until=NOW()-interval '1 second';"
        )
        await bot.expire_stale_claims()
        completed = (await bot.get_week_row(B_KEY))["send_completed_at"]
        self.assertIsNotNone(completed)
        await bot.expire_stale_claims()
        self.assertEqual((await bot.get_week_row(B_KEY))["send_completed_at"], completed)
        self.clock = B_TUE + timedelta(hours=17)
        self.assertIsNone(await bot._manual_offer(B_KEY))

    async def test_5b_retry_after_pauses_all_weekly_delivery(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        throttled = bot.TelegramRetryAfter(method=None, message="local test", retry_after=1800)
        with patch.object(bot.bot, "send_message", side_effect=throttled) as outbound:
            await bot.weekly_digest(key=B_KEY)
            self.clock += timedelta(minutes=29)
            await bot.weekly_digest(key=B_KEY)
            outbound.assert_awaited_once()
        job = await self.owner.fetchrow("SELECT state,run_at FROM lmu_job WHERE kind='weekly_digest'")
        self.assertEqual(job["state"], "planned")
        self.assertEqual(job["run_at"], self.clock + timedelta(minutes=1))
        self.clock += timedelta(minutes=1)
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_digest(key=B_KEY)
        self.assertEqual([c.args[0] for c in outbound.await_args_list], [41, 42])

    async def test_5b_heartbeat_keeps_job_and_recipient_while_telegram_is_waiting(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)

        async def slow_send(*args):
            before = await self.owner.fetchval("SELECT lease_until FROM lmu_week_recipient WHERE chat_id=41")

            async def renewed():
                while await self.owner.fetchval(
                    "SELECT lease_until FROM lmu_week_recipient WHERE chat_id=41"
                ) <= before:
                    await asyncio.sleep(0.01)
            await asyncio.wait_for(renewed(), 2)
            self.assertGreater(await self.owner.fetchval(
                "SELECT lease_until FROM lmu_job WHERE kind='weekly_digest'"), before)
            await bot.weekly_digest(key=B_KEY)

        with patch.object(bot, "HEARTBEAT_SECONDS", 0.01), \
                patch.object(bot.bot, "send_message", side_effect=slow_send) as outbound:
            await bot.weekly_digest(key=B_KEY)
        outbound.assert_awaited_once()
        self.assertEqual(await self.owner.fetchval("SELECT status FROM lmu_week_recipient"), "sent")

    async def test_5b_no_weekly_telegram_call_after_recipient_or_job_lease_expires(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        for claim_table in ("lmu_week_recipient", "lmu_job"):
            with self.subTest(claim_table=claim_table):
                await self.owner.execute("TRUNCATE subscribers,lmu_week_state,lmu_control_capture CASCADE")
                self.clock = B_TUE + timedelta(hours=10, minutes=27)
                await self.stage5b_prepared(41)
                self.clock = B_TUE + timedelta(hours=10, minutes=31)
                claim = bot.claim_recipient

                async def expire_before_send(*args, **kwargs):
                    reserved = await claim(*args, **kwargs)
                    self.assertTrue(reserved)
                    await self.owner.execute(
                        f"UPDATE {claim_table} SET lease_until=clock_timestamp()-interval '1 second' "
                        "WHERE lease_until IS NOT NULL")
                    return reserved

                with patch.object(bot, "claim_recipient", side_effect=expire_before_send), \
                        patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
                    await bot.weekly_digest(key=B_KEY)
                outbound.assert_not_awaited()

    async def test_5b_preparation_keeps_claim_while_racecontrol_is_waiting(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_control()
        release = make_result(start=self.clock, finish=self.clock, title="Slow weekly download")
        job_id = f"weekly_cycle:{B_KEY}"

        async def slow_download(*, before_request):
            await before_request()
            before = await self.owner.fetchval("SELECT lease_until FROM lmu_job WHERE job_id=$1", job_id)

            async def renewed():
                while await self.owner.fetchval("SELECT lease_until FROM lmu_job WHERE job_id=$1",
                                                job_id) <= before:
                    await asyncio.sleep(0.01)

            await asyncio.wait_for(renewed(), 2)
            second, _ = await bot.claim_job(job_id, "weekly_cycle", B_KEY, self.clock)
            self.assertFalse(second)
            return bot.ParseResult(list(release.snapshot), {})

        with patch.object(bot, "HEARTBEAT_SECONDS", 0.01), \
                patch.object(bot, "fetch_racecontrol_events", side_effect=slow_download) as fetch:
            await bot.weekly_cycle()
        fetch.assert_awaited_once()
        self.assertEqual((await bot.result_from_db(B_KEY)).snapshot, release.snapshot)
        self.assertEqual(await self.owner.fetchval("SELECT state FROM lmu_job WHERE job_id=$1", job_id),
                         "completed")

    async def test_5b_no_racecontrol_request_when_lease_expires_after_capture(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_control()
        job_id = f"weekly_cycle:{B_KEY}"
        http = AsyncMock()

        async def expire_on_connect():
            await self.owner.execute(
                "UPDATE lmu_job SET lease_until=clock_timestamp()-interval '1 second' WHERE job_id=$1",
                job_id,
            )
            return http

        client = AsyncMock()
        client.__aenter__.side_effect = expire_on_connect
        with patch.object(bot.httpx, "AsyncClient", return_value=client):
            await bot.weekly_cycle()
        client.__aenter__.assert_awaited_once()
        http.get.assert_not_awaited()
        self.assertIsNone(await bot.result_from_db(B_KEY))
        self.assertEqual((await bot.get_control_capture(bot.control_target_week(self.clock)))["status"],
                         "failed")

    async def test_5b_actual_manual_start_recovers_missing_week_at_0800(self):
        self.stage5b_clock(B_TUE + timedelta(days=7, hours=8))
        await self.stage5b_control(week_row=False)
        await bot.subscribe(41)
        await self.open_webhook()
        keyboard = await bot._admin_digest_keyboard(B_KEY, "ru")
        action = keyboard.inline_keyboard[0][0].callback_data
        self.assertTrue(action.startswith("adm:st:"))
        request_key = f"digest:{action.split(':')[2]}"
        await self.owner.execute("UPDATE lmu_admin_action SET payload=payload || '{\"snapshot_id\":\"none\"}' "
                                 "WHERE request_key=$1", request_key)
        self.assertEqual(await self.post(callback_update(801, action)), 200)
        self.assertEqual(await self.post(callback_update(802, action)), 200)
        result = make_result(start=self.clock - timedelta(minutes=1), finish=self.clock, title="Manual release")
        with patch.object(bot, "update_rc_cache", return_value=result), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            self.assertTrue(await bot.process_admin_action())
            self.assertFalse(await bot.process_admin_action())
        outbound.assert_awaited_once()
        self.assertEqual(outbound.await_args.args[0], 41)
        self.assertIsNotNone((await bot.get_week_row(B_KEY))["send_completed_at"])
        self.assertEqual((await bot.get_week_row(B_KEY))["control_state"], "valid")
        self.clock = B_TUE + timedelta(days=7, hours=10)
        self.assertIsNone(await bot._manual_offer(B_KEY))

    async def test_5b_manual_start_does_not_invent_an_unverifiable_control(self):
        self.stage5b_clock(B_TUE + timedelta(hours=17))
        await self.stage5b_control(week_row=False)
        await self.owner.execute("UPDATE lmu_control_capture SET composition_signature=NULL")
        self.assertIsNone(await bot._manual_offer(B_KEY))
        with patch.object(bot, "update_rc_cache", new=AsyncMock()) as update:
            reply = AsyncMock()
            await bot._run_manual_digest(bot.WEEKLY_MANUAL_START_AT,
                                         {"week_key": B_KEY, "snapshot_id": None}, reply)
        update.assert_not_awaited()
        reply.assert_awaited_once()
        self.assertIsNone(await bot.get_week_row(B_KEY))

    async def test_5b_resume_keeps_old_version_and_does_not_expand_cohort(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        original = await self.stage5b_prepared(41, 42)
        old_id = (await bot.get_week_row(B_KEY))["snapshot_id"]
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        sent = ("sent", None, None)
        deferred = ("deferred", "retry_after", 20)
        with patch.object(bot, "send_weekly_message", side_effect=[sent, deferred]):
            await bot.weekly_digest(key=B_KEY)
        await bot.subscribe(43)
        self.clock = B_TUE + timedelta(hours=17)
        await bot._reconcile_week(B_KEY, B_TUE - timedelta(days=1))
        self.assertEqual(await bot._manual_offer(B_KEY), (bot.WEEKLY_MANUAL_RESUME_AT, str(old_id)))
        new = make_result(start=self.clock - timedelta(minutes=1), finish=self.clock,
                          title=original.snapshot[0]["title"])
        payload = {"week_key": B_KEY, "snapshot_id": str(old_id)}
        with patch.object(bot, "update_rc_cache", return_value=new), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot._run_manual_digest(bot.WEEKLY_MANUAL_RESUME_AT, payload, AsyncMock())
        outbound.assert_awaited_once()
        self.assertEqual(outbound.await_args.args[0], 42)
        row = await bot.get_week_row(B_KEY)
        self.assertNotEqual(row["snapshot_id"], old_id)
        self.assertEqual(bot._json(row["snapshot_history"])[str(old_id)]["events"], list(original.snapshot))
        recipients = await self.owner.fetch("SELECT chat_id,snapshot_ids FROM lmu_week_recipient ORDER BY chat_id")
        self.assertEqual([(r["chat_id"], r["snapshot_ids"]) for r in recipients],
                         [(41, [old_id]), (42, [old_id, row["snapshot_id"]])])

    async def test_5b_empty_week_and_last_unsubscribed_recipient_close(self):
        for chat_ids in ((), (41,)):
            with self.subTest(chat_ids=chat_ids):
                await self.owner.execute("TRUNCATE subscribers,lmu_week_state,lmu_control_capture CASCADE")
                self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
                await self.stage5b_prepared(*chat_ids)
                self.clock = B_TUE + timedelta(hours=10, minutes=31)
                digest_rows = bot._digest_rows

                async def unsubscribe_after_read(key):
                    rows = await digest_rows(key)
                    if rows:
                        await bot.unsubscribe(rows[0][0])
                    return rows

                with patch.object(bot, "_digest_rows", side_effect=unsubscribe_after_read), \
                        patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
                    await bot.weekly_digest(key=B_KEY)
                outbound.assert_not_awaited()
                self.assertIsNotNone((await bot.get_week_row(B_KEY))["send_completed_at"])
                self.assertEqual(await self.owner.fetch("SELECT state FROM lmu_job WHERE state='planned'"), [])
                if chat_ids:
                    self.assertEqual(await self.owner.fetchval("SELECT status FROM lmu_week_recipient"), "skipped")

    async def test_5b_late_notice_uses_original_week_and_does_not_duplicate(self):
        self.stage5b_clock(B_TUE + timedelta(days=7, hours=17))
        await bot.ensure_notification(B_KEY)
        await self.owner.execute(
            "INSERT INTO lmu_admin_notification (week_key,kind,state) VALUES ($1,'partial_digest','pending')",
            B_KEY,
        )
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await asyncio.gather(bot.deliver_admin_notifications(), bot.deliver_admin_notifications())
            await bot.deliver_admin_notifications()
        outbound.assert_awaited_once()
        self.assertIn(B_KEY, outbound.await_args.args[1])
        self.assertIsNone(outbound.await_args.kwargs["reply_markup"])
        states = await self.owner.fetch("SELECT kind,state FROM lmu_admin_notification ORDER BY kind")
        self.assertEqual([(r["kind"], r["state"]) for r in states],
                         [("final_alert", "delivered"), ("partial_digest", "suppressed")])

    async def test_5b_legacy_delivery_evidence_is_not_replayed(self):
        self.stage5b_clock(B_TUE + timedelta(hours=17))
        await bot.ensure_notification(B_KEY)
        await self.owner.execute(
            "INSERT INTO lmu_admin_notification (week_key,kind,state) VALUES ($1,'partial_digest','uncertain')",
            B_KEY,
        )
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.deliver_admin_notifications()
        outbound.assert_not_awaited()
        self.assertEqual(await self.owner.fetchval(
            "SELECT state FROM lmu_admin_notification WHERE kind='final_alert'"), "suppressed")

    async def test_5b_notice_429_is_deferred_and_completed_cycle_suppresses_it(self):
        self.stage5b_clock(B_TUE + timedelta(hours=17))
        await bot.ensure_notification(B_KEY)
        throttled = bot.TelegramRetryAfter(method=None, message="local test", retry_after=180)
        with patch.object(bot.bot, "send_message", side_effect=throttled) as outbound:
            await bot.deliver_admin_notifications()
        outbound.assert_awaited_once()
        row = await self.owner.fetchrow("SELECT state,next_retry_at FROM lmu_admin_notification")
        self.assertEqual(row["state"], "pending")
        self.assertEqual(row["next_retry_at"], self.clock + timedelta(seconds=180))
        await self.owner.execute("UPDATE lmu_week_state SET send_completed_at=NOW()")
        self.clock += timedelta(minutes=3)
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.deliver_admin_notifications()
        outbound.assert_not_awaited()
        self.assertEqual(await self.owner.fetchval("SELECT state FROM lmu_admin_notification"), "suppressed")

    async def test_5b_no_admin_notification_when_heartbeat_is_lost_during_final_renewal(self):
        self.stage5b_clock(B_TUE + timedelta(hours=17))
        await bot.ensure_notification(B_KEY)
        lost = asyncio.Event()
        renew = bot._renew_notification

        @asynccontextmanager
        async def monitor(_renew):
            yield lost

        async def renewal(*args):
            lost.set()
            return await renew(*args)

        with patch.object(bot, "_keep_lease", side_effect=monitor), \
                patch.object(bot, "_renew_notification", side_effect=renewal), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.deliver_admin_notifications()
        outbound.assert_not_awaited()
        self.assertEqual(await self.owner.fetchval("SELECT state FROM lmu_admin_notification"), "reserved")

    async def test_5b_cleanup_removes_closed_cycle_and_corresponding_capture(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        with patch.object(bot.bot, "send_message", new=AsyncMock()):
            await bot.weekly_digest(key=B_KEY)
        await self.owner.execute(
            "UPDATE lmu_week_state SET updated_at=NOW()-interval '91 days'; "
            "UPDATE lmu_job SET state='planned' WHERE kind='weekly_cycle'; "
            "INSERT INTO lmu_week_state (week_key,manual_hold,updated_at) "
            "VALUES ('2025-01-14',TRUE,NOW()-interval '91 days');"
        )
        self.clock += timedelta(days=100)
        await bot._reconcile_week(B_KEY, B_TUE - timedelta(days=1))
        await bot.retention_cleanup()
        self.assertIsNone(await bot.get_week_row(B_KEY))
        self.assertIsNone(await bot.get_control_capture(B_KEY))
        self.assertIsNotNone(await bot.get_week_row("2025-01-14"))

    async def test_5c_sol_manual_hold_after_claim_blocks_telegram(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)

        async def pause(_seconds):
            await self.owner.execute(
                "UPDATE lmu_week_state SET manual_hold=TRUE WHERE week_key=$1", B_KEY)

        with patch.object(bot, "REAL_SLEEP", side_effect=pause), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_digest(key=B_KEY)
        outbound.assert_not_awaited()
        row = await self.owner.fetchrow(
            "SELECT status, next_retry_at, lease_until FROM lmu_week_recipient WHERE chat_id=41")
        self.assertEqual(row["status"], "deferred")
        self.assertIsNotNone(row["next_retry_at"])
        self.assertIsNone(row["lease_until"])

    async def test_5c_sol_unsubscribe_after_claim_skips_only_that_recipient(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)

        async def pause(_seconds):
            await self.owner.execute("UPDATE subscribers SET daily=0 WHERE chat_id=41")

        with patch.object(bot, "REAL_SLEEP", side_effect=pause), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_digest(key=B_KEY)
        self.assertEqual([c.args[0] for c in outbound.await_args_list], [42])
        row = await self.owner.fetchrow(
            "SELECT status, error_code FROM lmu_week_recipient WHERE chat_id=41")
        self.assertEqual((row["status"], row["error_code"]), ("skipped", "unsubscribed"))

    async def test_5c_sol_window_closed_after_claim_blocks_telegram(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)

        async def pause(_seconds):
            self.clock = B_TUE + timedelta(hours=16, minutes=26)

        with patch.object(bot, "REAL_SLEEP", side_effect=pause), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_digest(key=B_KEY)
        outbound.assert_not_awaited()
        row = await self.owner.fetchrow(
            "SELECT status, next_retry_at FROM lmu_week_recipient WHERE chat_id=41")
        self.assertEqual(row["status"], "deferred")
        self.assertIsNotNone(row["next_retry_at"])

    async def test_5c_sol_broadcast_stops_after_stop_signal(self):
        await bot.subscribe(41)
        await bot.subscribe(42)
        calls = []

        async def send(chat_id, text):
            calls.append(chat_id)
            if len(calls) == 1:
                bot._request_stop()

        with patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_shutdown_deadline", None), \
                patch.object(bot, "_stop_event", None), \
                patch.object(bot.bot, "send_message", new=AsyncMock(side_effect=send)):
            reply = AsyncMock()
            await bot._broadcast("hello", reply)
        self.assertEqual(calls, [41])
        reply.assert_any_await("Рассылка остановлена")

    async def test_5c_sol_broadcast_stops_when_disabled_mid_run(self):
        await bot.subscribe(41)
        await bot.subscribe(42)
        calls = []

        async def send(chat_id, text):
            calls.append(chat_id)
            if len(calls) == 1:
                os.environ["DISABLE_AUTO_DIGEST"] = "1"

        with patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_shutdown_deadline", None), \
                patch.dict(os.environ, {"DISABLE_AUTO_DIGEST": "0"}), \
                patch.object(bot.bot, "send_message", new=AsyncMock(side_effect=send)):
            reply = AsyncMock()
            await bot._broadcast("hello", reply)
        self.assertEqual(calls, [41])
        reply.assert_any_await("Рассылка остановлена")

    async def test_5c_sol_m04_signal_during_send_persists_confirmed_result(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        started = asyncio.Event()
        release = asyncio.Event()

        async def send(chat_id, text, lang=None):
            started.set()
            await release.wait()
            return ("sent", None, None)

        with patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_shutdown_deadline", None), \
                patch.object(bot, "_stop_event", None), \
                patch.object(bot, "send_weekly_payload", new=AsyncMock(side_effect=send)):
            task = asyncio.create_task(bot.weekly_digest(key=B_KEY))
            try:
                await asyncio.wait_for(started.wait(), 5)
                bot._request_stop()
                release.set()
                await asyncio.wait_for(task, 10)
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        row = await self.owner.fetchrow(
            "SELECT status, error_code FROM lmu_week_recipient WHERE chat_id=41")
        self.assertEqual((row["status"], row["error_code"]), ("sent", None))
        self.assertIsNotNone((await bot.get_week_row(B_KEY))["send_completed_at"])

    async def test_5c_recheck_m10_active_webhook_over_real_http(self):
        started = asyncio.Event()
        release = asyncio.Event()
        cleanup_calls = []

        async def feed(*_args, **_kwargs):
            started.set()
            await release.wait()

        app = web.Application()
        app.router.add_post("/webhook", bot.telegram_webhook)
        runner = web.AppRunner(app)
        await runner.setup()
        original_cleanup = web.AppRunner.cleanup

        async def tracked_cleanup(_runner_self):
            cleanup_calls.append(1)
            await original_cleanup(_runner_self)

        site = web.TCPSite(runner, host="127.0.0.1", port=0)
        await site.start()
        port = site._server.sockets[0].getsockname()[1]
        test_task = asyncio.current_task()
        try:
            with patch.object(bot, "_shutting_down", False), \
                    patch.object(bot, "_shutdown_deadline", None), \
                    patch.object(bot, "_stop_event", None), \
                    patch.object(bot, "_app_runner", runner), \
                    patch.object(bot, "scheduler", MagicMock()), \
                    patch.object(bot, "DB_POOL", None), \
                    patch.object(bot, "REAL_ALL_TASKS",
                                 side_effect=lambda: asyncio.all_tasks() - {test_task}), \
                    patch.object(bot, "bot") as tg, \
                    patch.object(bot.dp, "feed_update", new=AsyncMock(side_effect=feed)), \
                    patch.object(web.AppRunner, "cleanup", new=tracked_cleanup):
                tg.session.close = AsyncMock()
                async with ClientSession() as client:
                    request = asyncio.create_task(client.post(
                        f"http://127.0.0.1:{port}/webhook", headers=HEADERS,
                        json=message_update(1200, "/start", chat_id=41, sender_id=41)))
                    shutdown_task = None
                    try:
                        await asyncio.wait_for(started.wait(), 5)
                        bot._request_stop()
                        shutdown_task = asyncio.create_task(bot.shutdown())
                        await asyncio.sleep(0)
                        release.set()
                        await asyncio.wait_for(shutdown_task, 10)
                        self.assertEqual(cleanup_calls, [1])
                        response = await asyncio.wait_for(request, 5)
                        self.assertEqual(response.status, 200)
                    finally:
                        for pending in (request, shutdown_task):
                            if pending is not None and not pending.done():
                                pending.cancel()
                                await asyncio.gather(pending, return_exceptions=True)
        finally:
            if not cleanup_calls:
                await original_cleanup(runner)

    async def test_5c_recheck_c01_signal_during_final_sql_blocks_weekly(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        original = bot._weekly_send_admission

        async def stop_after_sql(*args, **kwargs):
            denial = await original(*args, **kwargs)
            bot._request_stop()
            return denial

        with patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_shutdown_deadline", None), \
                patch.object(bot, "_stop_event", None), \
                patch.object(bot, "_weekly_send_admission", new=stop_after_sql), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_digest(key=B_KEY)
        outbound.assert_not_awaited()
        row = await self.owner.fetchrow(
            "SELECT status FROM lmu_week_recipient WHERE chat_id=41")
        self.assertEqual(row["status"], "deferred")

    async def test_5c_recheck_c01_signal_during_last_broadcast_sql(self):
        await bot.subscribe(41)
        await bot.subscribe(42)
        original = bot.is_subscribed

        async def stop_after_sql(chat_id):
            subscribed = await original(chat_id)
            if chat_id == 41:
                bot._request_stop()
            return subscribed

        with patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_shutdown_deadline", None), \
                patch.object(bot, "_stop_event", None), \
                patch.object(bot, "is_subscribed", new=stop_after_sql), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot._broadcast("hello", AsyncMock())
        outbound.assert_not_awaited()

    async def test_5c_h13_unauthorized_stops_and_keeps_recoverable_cohort(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42, 43)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        error = bot.TelegramUnauthorizedError(method=None, message="Unauthorized")
        with patch.object(bot.bot, "send_message", new=AsyncMock(side_effect=error)) as outbound:
            await bot.weekly_digest(key=B_KEY)
        outbound.assert_awaited_once()
        rows = await self.owner.fetch(
            "SELECT chat_id, status FROM lmu_week_recipient ORDER BY chat_id")
        # A 401 is a service-wide refusal, not a recipient fault: chat 41 stays
        # claimable for a normal resume and keeps its personal attempts.
        self.assertEqual([(r["chat_id"], r["status"]) for r in rows],
                         [(41, "pending"), (42, "pending"), (43, "pending")])
        self.assertEqual(await self.owner.fetchval(
            "SELECT attempts FROM lmu_week_recipient WHERE chat_id=41"), 0)
        week = await bot.get_week_row(B_KEY)
        self.assertGreaterEqual(week["system_failures"], 1)
        self.assertIsNone(week["send_completed_at"])

    async def test_5c_recheck_h13_repeated_401_keeps_normal_resume(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        for cycle in range(bot.RECIPIENT_MAX_ATTEMPTS + 1):
            with patch.object(bot, "send_weekly_message",
                              new=AsyncMock(return_value=("system", "unauthorized", None))) as send:
                await bot.weekly_digest(key=B_KEY)
            self.assertEqual(send.await_count, 1, f"cycle {cycle}")
            # Keep the service-level retry gate aligned with the logical test
            # clock (2025) instead of the real DB clock, and stay before the
            # confirmed snapshot's start time (11:26).
            await self.owner.execute(
                "UPDATE lmu_week_state SET next_retry_at=$2 WHERE week_key=$1",
                B_KEY, self.clock - timedelta(minutes=1))
            self.clock += timedelta(minutes=3)
        recipient = await self.owner.fetchrow(
            "SELECT status, attempts, error_code FROM lmu_week_recipient WHERE chat_id=41")
        self.assertEqual(recipient["status"], "pending")
        self.assertLess(recipient["attempts"], bot.RECIPIENT_MAX_ATTEMPTS)
        self.assertEqual(recipient["error_code"], "service_unavailable")
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_digest(key=B_KEY)
        outbound.assert_awaited_once()
        self.assertEqual(outbound.await_args.args[0], 41)
        self.assertEqual(await self.owner.fetchval(
            "SELECT status FROM lmu_week_recipient WHERE chat_id=41"), "sent")

    async def test_5c_h13_decode_error_is_uncertain_without_resend(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42, 43)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        error = bot.ClientDecodeError("cannot decode", ValueError("bad json"), None)
        with patch.object(bot.bot, "send_message", new=AsyncMock(side_effect=error)) as outbound:
            await bot.weekly_digest(key=B_KEY)
        outbound.assert_awaited_once()
        rows = await self.owner.fetch(
            "SELECT chat_id, status FROM lmu_week_recipient ORDER BY chat_id")
        self.assertEqual([(r["chat_id"], r["status"]) for r in rows],
                         [(41, "uncertain"), (42, "pending"), (43, "pending")])
        week = await bot.get_week_row(B_KEY)
        self.assertGreaterEqual(week["system_failures"], 1)
        # The undecodable chat must never receive a second automatic attempt.
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as resumed:
            await bot.weekly_digest(key=B_KEY)
        self.assertEqual(sorted(call.args[0] for call in resumed.await_args_list), [42, 43])

    async def test_5c_main_connects_to_postgres_and_stops_on_signal(self):
        ready = asyncio.Event()
        handlers = []
        sites = []
        real_site = web.TCPSite

        def local_site(runner, **kwargs):
            site = real_site(runner, host="127.0.0.1", port=0)
            sites.append(site)
            return site

        loop = SimpleNamespace(add_signal_handler=lambda sig, handler: handlers.append(handler))
        test_task = asyncio.current_task()
        scheduler = bot.AsyncIOScheduler(timezone="UTC")
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(bot, "DATABASE_URL", self.app_dsn), \
                patch.object(bot, "DATA_DIR", Path(directory)), \
                patch.object(bot, "DB_POOL", None), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "REAL_GET_RUNNING_LOOP", return_value=loop), \
                patch.object(bot, "REAL_ALL_TASKS", side_effect=lambda: asyncio.all_tasks() - {test_task}), \
                patch.object(bot.web, "TCPSite", side_effect=local_site), \
                patch.object(bot.bot, "set_webhook", new=AsyncMock(side_effect=lambda *a, **k: ready.set())), \
                patch.object(bot, "update_rc_cache", new=AsyncMock(return_value=make_result())):
            task = asyncio.create_task(bot.main())
            try:
                await asyncio.wait_for(ready.wait(), 5)
                async with bot.DB_POOL.acquire() as conn:
                    self.assertEqual(await conn.fetchval("SELECT current_user"), "lmu_bot_app")
                self.assertEqual(len(handlers), 2)
                handlers[0]()
                await asyncio.wait_for(task, 10)
                self.assertTrue(bot._shutting_down)
                self.assertIsNone(bot.DB_POOL)
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)

    async def test_5c_weekly_cycle_digest_reconcile_chain_sends_once(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        with patch.object(bot, "deliver_admin_notifications", new=AsyncMock()), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await bot.weekly_cycle()
            await bot.weekly_digest(key=B_KEY)
            await bot.reconcile()
        self.assertEqual([c.args[0] for c in outbound.await_args_list], [41, 42])
        self.assertIsNotNone((await bot.get_week_row(B_KEY))["send_completed_at"])
        with patch.object(bot, "deliver_admin_notifications", new=AsyncMock()), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as again:
            await bot.reconcile()
            await bot.weekly_digest(key=B_KEY)
        again.assert_not_awaited()

    async def test_5c_two_instances_claim_once_per_recipient(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            await asyncio.gather(
                bot.weekly_digest(key=B_KEY),
                bot.weekly_digest(key=B_KEY),
            )
        self.assertEqual(sorted(c.args[0] for c in outbound.await_args_list), [41, 42])
        rows = await self.owner.fetch("SELECT status FROM lmu_week_recipient ORDER BY chat_id")
        self.assertEqual([r["status"] for r in rows], ["sent", "sent"])

    async def test_5c_m10_two_independent_processes_claim_once_per_recipient(self):
        # Two separate OS processes, each with its own PostgreSQL pool and its
        # own bot module instance; only the SQL claim can prevent duplicates.
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42, 43)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "sent.jsonl"
            ready = [Path(directory) / f"ready-{index}" for index in range(2)]
            go = Path(directory) / "go"
            env = os.environ.copy()
            env.update({
                "M10_DSN": self.app_dsn,
                "M10_WEEK_KEY": B_KEY,
                "M10_CLOCK": self.clock.isoformat(),
                "M10_OUT": str(output),
                "M10_READY": "",
                "M10_GO": str(go),
                "PYTHONPATH": str(Path(__file__).resolve().parents[1]),
            })
            worker = Path(__file__).with_name("_m10_worker.py")
            # Startup/import budget is measured here, not hard-coded: a pinned
            # venv imports bot much slower than system Python. Two workers start
            # concurrently, so twice the measured import time is the barrier.
            probe_started = time.monotonic()
            probe = await asyncio.create_subprocess_exec(
                sys.executable, "-c", "import bot", env=env,
                stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
            await probe.wait()
            import_baseline = time.monotonic() - probe_started
            self.assertEqual(probe.returncode, 0, "worker import probe failed")
            ready_budget = import_baseline * 2

            processes = []
            for index in range(2):
                worker_env = dict(env, M10_READY=str(ready[index]))
                processes.append(await asyncio.create_subprocess_exec(
                    sys.executable, str(worker), env=worker_env,
                    stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE))
            # Both processes must be alive and ready before either starts work.
            ready_deadline = time.monotonic() + ready_budget
            while not all(path.exists() for path in ready):
                self.assertLess(time.monotonic(), ready_deadline,
                                "workers did not reach the barrier")
                await asyncio.sleep(0.01)
            go.write_text("go", encoding="utf-8")
            # Post-GO completion has its own timeout; the ready budget above is
            # only about startup/import and never bounds delivery.
            exit_deadline = time.monotonic() + 10
            try:
                results = await asyncio.wait_for(
                    asyncio.gather(*(p.communicate() for p in processes)),
                    timeout=max(0.1, exit_deadline - time.monotonic()))
            except asyncio.TimeoutError:
                for process in processes:
                    if process.returncode is None:
                        process.kill()
                await asyncio.gather(*(p.wait() for p in processes))
                self.fail("workers did not exit after GO within 10 s")
            sent = [json.loads(line) for line in
                    output.read_text(encoding="utf-8").splitlines() if line]
        for process, (stdout, stderr) in zip(processes, results):
            self.assertEqual(process.returncode, 0, stderr.decode("utf-8", "replace"))
        self.assertEqual(sorted(item["chat_id"] for item in sent), [41, 42, 43])
        rows = await self.owner.fetch("SELECT status FROM lmu_week_recipient ORDER BY chat_id")
        self.assertEqual([r["status"] for r in rows], ["sent", "sent", "sent"])

    async def test_5c_manual_resume_via_callback_sends_only_remainder(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        original = await self.stage5b_prepared(41, 42)
        old_id = (await bot.get_week_row(B_KEY))["snapshot_id"]
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        sent = ("sent", None, None)
        deferred = ("deferred", "retry_after", 20)
        with patch.object(bot, "send_weekly_message", side_effect=[sent, deferred]):
            await bot.weekly_digest(key=B_KEY)
        self.clock = B_TUE + timedelta(hours=17)
        await bot._reconcile_week(B_KEY, B_TUE - timedelta(days=1))
        self.assertEqual(await bot._manual_offer(B_KEY), (bot.WEEKLY_MANUAL_RESUME_AT, str(old_id)))
        keyboard = await bot._admin_digest_keyboard(B_KEY, "ru")
        callback = next(button.callback_data for row in keyboard.inline_keyboard
                        for button in row if button.callback_data.startswith("adm:rs:"))
        await self.open_webhook()
        self.assertEqual(await self.post(callback_update(901, callback)), 200)
        new = make_result(start=self.clock - timedelta(minutes=1), finish=self.clock,
                          title=original.snapshot[0]["title"])
        with patch.object(bot, "update_rc_cache", return_value=new), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            self.assertTrue(await bot.process_admin_action())
            self.assertFalse(await bot.process_admin_action())
        outbound.assert_awaited_once()
        self.assertEqual(outbound.await_args.args[0], 42)
        self.assertIsNotNone((await bot.get_week_row(B_KEY))["send_completed_at"])

    async def test_5c_telegram_success_db_failure_keeps_uncertain_and_resumes_remainder(self):
        self.stage5b_clock(B_TUE + timedelta(hours=10, minutes=27))
        await self.stage5b_prepared(41, 42, 43)
        self.clock = B_TUE + timedelta(hours=10, minutes=31)
        with patch.object(bot, "finish_recipient", side_effect=RuntimeError("db down")), \
                patch.object(bot.bot, "send_message", new=AsyncMock()) as outbound:
            with self.assertRaises(RuntimeError):
                await bot.weekly_digest(key=B_KEY)
            outbound.assert_awaited_once()
        self.assertEqual(await self.owner.fetchval(
            "SELECT status FROM lmu_week_recipient WHERE chat_id=41"), "sending")
        await self.owner.execute(
            "UPDATE lmu_job SET lease_until=NOW()-interval '1 second' WHERE state='running'; "
            "UPDATE lmu_week_recipient SET lease_until=NOW()-interval '1 second' WHERE status='sending';"
        )
        await bot.expire_stale_claims()
        with patch.object(bot.bot, "send_message", new=AsyncMock()) as resumed:
            await bot.weekly_digest(key=B_KEY)
        self.assertEqual([c.args[0] for c in resumed.await_args_list], [42, 43])
        self.assertEqual(await self.owner.fetchval(
            "SELECT status FROM lmu_week_recipient WHERE chat_id=41"), "uncertain")
        self.assertIsNotNone((await bot.get_week_row(B_KEY))["send_completed_at"])
