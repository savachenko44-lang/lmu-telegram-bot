"""Exercise Stage 5A with real PostgreSQL logins and a loopback webhook."""

import asyncio
import tempfile
import unittest
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from urllib.parse import urlparse

import asyncpg
from aiohttp import ClientSession, web
from aiohttp.test_utils import TestClient, TestServer

from test_stage3_integration import SKIP_REASON, TEST_DSN, TUE, WEEK_KEY, _test_dsn_ok, make_result
from test_stage5a import bot, callback_update, message_update


MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
STAGE3 = (MIGRATIONS / "001_stage3.sql").read_text(encoding="utf-8")
STAGE5A = (MIGRATIONS / "002_stage5a.sql").read_text(encoding="utf-8")
CLIENT_ROLES = ("anon", "authenticated", "service_role", "authenticator")
HEADERS = {"X-Telegram-Bot-Api-Secret-Token": "test_secret_value"}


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

        async def update_schedule(*, reason, force=False):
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
                self.assertTrue(await bot.publish_schedule(make_result(), capture))
                self.assertTrue(await bot.get_control_capture(WEEK_KEY))
                self.assertTrue(await bot.confirm_week_snapshot(make_result(), WEEK_KEY))
                now = datetime.now(timezone.utc)
                allow, end = now - timedelta(hours=1), now + timedelta(hours=1)
                self.assertTrue(await bot.freeze_recipients(WEEK_KEY, allow, end))
                job_id = f"weekly_digest:{WEEK_KEY}"
                claimed, job_attempt = await bot.claim_job(job_id, "weekly_digest", WEEK_KEY, now)
                self.assertTrue(claimed)
                recipient_attempt = uuid.uuid4().hex
                self.assertTrue(await bot.claim_recipient(
                    WEEK_KEY, 42, recipient_attempt, job_id, job_attempt, allow, end))
                await bot.finish_recipient(WEEK_KEY, 42, recipient_attempt, "sent")
                await bot.finish_job(job_id, job_attempt)
                await bot.ensure_notification(WEEK_KEY, "partial_digest")
                claimed, attempt = await bot.claim_notification(WEEK_KEY, "partial_digest")
                self.assertTrue(claimed)
                await bot.finish_notification(WEEK_KEY, "partial_digest", attempt, "delivered")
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
