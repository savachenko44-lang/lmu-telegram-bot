"""Stage 3 integration tests against an explicitly confirmed local PostgreSQL.

Skipped unless LMU_TEST_DATABASE_URL is set, LMU_TEST_DB_CONFIRMED=1, and the URL
points to an explicit loopback host/port different from production DATABASE_URL.
No production Telegram, Supabase, Render or RaceControl calls are permitted.
"""

import asyncio
import os
import socket
import sys
import unittest
import uuid
from unittest.mock import patch
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlparse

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

import asyncpg  # noqa: E402


_real_connect = socket.socket.connect


def _guarded_connect(self, address):
    host = address[0] if isinstance(address, tuple) and address else address
    if isinstance(host, str) and host not in ("127.0.0.1", "::1", "localhost"):
        raise AssertionError("external network is disabled in integration tests: %s" % host)
    return _real_connect(self, address)


socket.socket.connect = _guarded_connect


TEST_DSN = os.getenv("LMU_TEST_DATABASE_URL", "")
CONFIRMED = os.getenv("LMU_TEST_DB_CONFIRMED") == "1"


def _test_dsn_ok():
    if not CONFIRMED or not TEST_DSN:
        return False
    if TEST_DSN == os.getenv("DATABASE_URL"):
        return False
    parsed = urlparse(TEST_DSN)
    if parsed.scheme != "postgresql":
        return False
    if parsed.hostname not in ("127.0.0.1", "::1", "localhost"):
        return False
    if parsed.port != 55432 or parsed.path != "/lmu_stage3_test":
        return False
    if "supabase" in TEST_DSN.lower() or TEST_DSN == os.getenv("DATABASE_URL"):
        return False
    return True


SKIP_REASON = ("LMU_TEST_DATABASE_URL / LMU_TEST_DB_CONFIRMED are not set or "
               "the URL is not an explicitly confirmed loopback instance")

TUE = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
WEEK_KEY = "2026-12-01"
NEXT_KEY = "2026-12-08"


def make_result(start=None, finish=None, title="Series", category="Beginner"):
    start = start or TUE + timedelta(hours=9, minutes=50)
    finish = finish or TUE + timedelta(hours=9, minutes=55)
    events = [{
        "id": "rc-int-1", "title": title, "track": "Spa", "class": category,
        "duration": "30 minutes",
        "start_utc": (finish + timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sessions": [],
    }]
    comp, times = bot.compute_signatures(events)
    return bot.UpdateResult("daily", bot.UpdateOutcome.SUCCESS.value, 1,
                            start, finish, _snapshot=tuple(events),
                            composition_signature=comp, times_signature=times)


@unittest.skipUnless(_test_dsn_ok(), SKIP_REASON)
class PostgresIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.pool = await asyncpg.create_pool(TEST_DSN, min_size=1, max_size=5)
        bot.DB_POOL = self.pool
        migration = (Path(__file__).resolve().parents[1] /
                     "migrations" / "001_stage3.sql").read_text(encoding="utf-8")
        stage5b = (Path(__file__).resolve().parents[1] /
                   "migrations" / "003_stage5b.sql").read_text(encoding="utf-8")
        async with self.pool.acquire() as conn:
            await conn.execute(migration)
            # These original owner-role tests deliberately do not create the Stage 5A login.
            # The full migration and its GRANT are exercised under the actual login separately.
            await conn.execute(stage5b.replace("GRANT DELETE ON public.lmu_control_capture TO lmu_bot_app;", ""))
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS subscribers ("
                "chat_id BIGINT PRIMARY KEY, daily INTEGER DEFAULT 0, "
                "tz TEXT DEFAULT 'UTC', offset_minutes INTEGER DEFAULT 0, lang TEXT DEFAULT 'ru')")
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS users ("
                "chat_id BIGINT PRIMARY KEY, first_seen TIMESTAMPTZ DEFAULT NOW(), "
                "last_seen TIMESTAMPTZ DEFAULT NOW())")
            await conn.execute(
                "TRUNCATE lmu_admin_notification, lmu_week_recipient, lmu_job, "
                "lmu_control_capture, lmu_schedule_state, lmu_week_state, "
                "lmu_schema_meta RESTART IDENTITY CASCADE"
            )

    async def asyncTearDown(self):
        bot.DB_POOL = None
        await self.pool.close()

    async def _migration(self):
        path = Path(__file__).resolve().parents[1] / "migrations" / "001_stage3.sql"
        return path.read_text(encoding="utf-8")

    async def test_migration_is_idempotent(self):
        sql = await self._migration()
        async with self.pool.acquire() as conn:
            await conn.execute(sql)
            await conn.execute(sql)
            version = await conn.fetchval("SELECT count(*) FROM lmu_schema_meta WHERE version=1")
            self.assertEqual(version, 1)

    async def test_rls_and_public_privileges(self):
        async with self.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT tablename FROM pg_tables "
                "WHERE schemaname = current_schema() AND tablename LIKE 'lmu_%' "
                "AND rowsecurity = true"
            )
            names = {r["tablename"] for r in rows}
            self.assertIn("lmu_week_state", names)
            self.assertIn("lmu_week_recipient", names)
            self.assertIn("lmu_admin_notification", names)
            public_can_read = await conn.fetchval(
                "SELECT has_table_privilege('public', 'lmu_week_state', 'SELECT')")
            self.assertFalse(public_can_read)

    async def test_constraints_reject_invalid_status(self):
        async with self.pool.acquire() as conn:
            await conn.execute("INSERT INTO lmu_week_state(week_key) VALUES ($1)", WEEK_KEY)
            with self.assertRaises(asyncpg.exceptions.CheckViolationError):
                await conn.execute(
                    "INSERT INTO lmu_week_recipient(week_key, chat_id, status) "
                    "VALUES ($1, 42, 'bogus')", WEEK_KEY)

    async def test_control_capture_and_atomic_publish(self):
        at = TUE + timedelta(hours=9, minutes=50)
        attempt = await bot.begin_control_capture(at)
        self.assertTrue(attempt)
        result = make_result(finish=TUE + timedelta(hours=9, minutes=55))
        with patch.object(bot, "_db_now", return_value=result.finished_at):
            ok = await bot.publish_schedule(result, attempt)
        self.assertTrue(ok)
        async with self.pool.acquire() as conn:
            control = await conn.fetchrow(
                "SELECT control_state, control_signature FROM lmu_week_state WHERE week_key=$1",
                WEEK_KEY)
            capture = await conn.fetchrow(
                "SELECT status FROM lmu_control_capture WHERE week_key=$1", WEEK_KEY)
            schedule = await conn.fetchrow(
                "SELECT snapshot_id FROM lmu_schedule_state WHERE id=1")
        self.assertEqual(control["control_state"], "valid")
        self.assertEqual(control["control_signature"], result.composition_signature)
        self.assertEqual(capture["status"], "committed")
        self.assertIsNotNone(schedule["snapshot_id"])

    async def test_in_progress_capture_can_be_recovered(self):
        at = TUE + timedelta(hours=9, minutes=50)
        first = await bot.begin_control_capture(at)
        self.assertTrue(first)
        second = await bot.begin_control_capture(at)
        self.assertTrue(second)
        self.assertNotEqual(first, second)
        result = make_result(finish=TUE + timedelta(hours=9, minutes=55))
        with patch.object(bot, "_db_now", return_value=result.finished_at):
            self.assertTrue(await bot.publish_schedule(result, second))
        async with self.pool.acquire() as conn:
            capture = await conn.fetchrow(
                "SELECT status, attempt_id FROM lmu_control_capture WHERE week_key=$1",
                WEEK_KEY)
        self.assertEqual(capture["status"], "committed")
        self.assertEqual(str(capture["attempt_id"]), second)

    async def test_publish_schedule_rolls_back_on_conditional_failure(self):
        at = TUE + timedelta(hours=9, minutes=50)
        attempt = await bot.begin_control_capture(at)
        self.assertTrue(attempt)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE lmu_control_capture SET status='failed' WHERE week_key=$1", WEEK_KEY)
        result = make_result(finish=TUE + timedelta(hours=9, minutes=55))
        with patch.object(bot, "_db_now", return_value=result.finished_at):
            ok = await bot.publish_schedule(result, attempt)
        self.assertFalse(ok)
        async with self.pool.acquire() as conn:
            schedule_count = await conn.fetchval(
                "SELECT count(*) FROM lmu_schedule_state WHERE id=1")
            capture_status = await conn.fetchval(
                "SELECT status FROM lmu_control_capture WHERE week_key=$1", WEEK_KEY)
        self.assertEqual(schedule_count, 0)
        self.assertEqual(capture_status, "failed")

    async def test_after_ten_capture_targets_next_week(self):
        at = TUE + timedelta(hours=10, minutes=1)
        attempt = await bot.begin_control_capture(at)
        self.assertTrue(attempt)
        result = make_result(start=at, finish=at + timedelta(minutes=5))
        with patch.object(bot, "_db_now", return_value=result.finished_at):
            self.assertTrue(await bot.publish_schedule(result, attempt))
        async with self.pool.acquire() as conn:
            old = await conn.fetchval(
                "SELECT control_state FROM lmu_week_state WHERE week_key=$1", WEEK_KEY)
            new = await conn.fetchval(
                "SELECT control_state FROM lmu_week_state WHERE week_key=$1", NEXT_KEY)
        self.assertEqual(old, "missing")
        self.assertEqual(new, "valid")

    async def test_two_workers_claim_one_job(self):
        async with self.pool.acquire() as conn:
            await conn.execute("INSERT INTO lmu_week_state(week_key) VALUES ($1)", WEEK_KEY)
            await conn.execute(
                "INSERT INTO lmu_job(job_id, week_key, kind, run_at, state) "
                "VALUES ('weekly_cycle:2026-12-01', $1, 'weekly_cycle', NOW(), 'planned')",
                WEEK_KEY)
        jid = "weekly_cycle:2026-12-01"
        a, b = await asyncio.gather(
            bot.claim_job(jid, "weekly_cycle", WEEK_KEY, TUE + timedelta(hours=10, minutes=25)),
            bot.claim_job(jid, "weekly_cycle", WEEK_KEY, TUE + timedelta(hours=10, minutes=25)),
        )
        self.assertEqual([a[0], b[0]].count(True), 1)

    async def test_two_different_digest_jobs_same_week_one_runs(self):
        async with self.pool.acquire() as conn:
            await conn.execute("INSERT INTO lmu_week_state(week_key) VALUES ($1)", WEEK_KEY)
            await conn.execute(
                "INSERT INTO lmu_job(job_id, week_key, kind, run_at, state) "
                "VALUES ('weekly_digest:2026-12-01:a', $1, 'weekly_digest', NOW(), 'planned')",
                WEEK_KEY)
            await conn.execute(
                "INSERT INTO lmu_job(job_id, week_key, kind, run_at, state) "
                "VALUES ('weekly_digest:2026-12-01:b', $1, 'weekly_digest', NOW(), 'planned')",
                WEEK_KEY)
        a, b = await asyncio.gather(
            bot.claim_job("weekly_digest:2026-12-01:a", "weekly_digest", WEEK_KEY,
                          TUE + timedelta(hours=10, minutes=30)),
            bot.claim_job("weekly_digest:2026-12-01:b", "weekly_digest", WEEK_KEY,
                          TUE + timedelta(hours=10, minutes=30)),
        )
        self.assertEqual([a[0], b[0]].count(True), 1)

    async def test_recipient_lease_retry_after_and_history(self):
        job_id = f"weekly_digest:{WEEK_KEY}"
        jid = uuid.uuid4().hex
        allow = datetime.now(timezone.utc) - timedelta(hours=1)
        end = datetime.now(timezone.utc) + timedelta(hours=1)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO lmu_week_state(week_key, confirmed_at, send_started_at) "
                "VALUES ($1, NOW(), NOW())", WEEK_KEY)
            await conn.execute(
                "INSERT INTO subscribers(chat_id, daily) VALUES (42, 1) ON CONFLICT DO NOTHING")
            await conn.execute(
                "INSERT INTO lmu_week_recipient(week_key, chat_id, status) "
                "VALUES ($1, 42, 'pending')", WEEK_KEY)
            await conn.execute(
                "INSERT INTO lmu_job(job_id, week_key, kind, run_at, state, attempt_id, lease_until) "
                "VALUES ($2, $1, 'weekly_digest', NOW(), 'running', $3, NOW() + INTERVAL '3 minutes')",
                WEEK_KEY, job_id, jid)
        attempt_id = uuid.uuid4().hex
        first = await bot.claim_recipient(WEEK_KEY, 42, attempt_id, job_id, jid, allow, end)
        second = await bot.claim_recipient(WEEK_KEY, 42, uuid.uuid4().hex, job_id, jid, allow, end)
        self.assertTrue(first)
        self.assertFalse(second)
        retry_at = datetime.now(timezone.utc) + timedelta(minutes=15)
        await bot.finish_recipient(WEEK_KEY, 42, attempt_id,
                                   "deferred", "retry_after", retry_at)
        before = await bot.claim_recipient(WEEK_KEY, 42, uuid.uuid4().hex, job_id, jid, allow, end)
        self.assertFalse(before)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE lmu_week_recipient SET next_retry_at=NOW() - INTERVAL '1 minute' "
                "WHERE week_key=$1 AND chat_id=42", WEEK_KEY)
            await conn.execute(
                "UPDATE lmu_week_state SET next_retry_at=NULL WHERE week_key=$1", WEEK_KEY)
        resume_id = uuid.uuid4().hex
        after = await bot.claim_recipient(WEEK_KEY, 42, resume_id, job_id, jid, allow, end)
        self.assertTrue(after)
        await bot.finish_recipient(WEEK_KEY, 42, resume_id, "sent")
        async with self.pool.acquire() as conn:
            status = await conn.fetchval(
                "SELECT status FROM lmu_week_recipient WHERE week_key=$1 AND chat_id=42",
                WEEK_KEY)
            completed = await conn.fetchval(
                "SELECT send_completed_at FROM lmu_week_state WHERE week_key=$1", WEEK_KEY)
        self.assertEqual(status, "sent")
        self.assertIsNotNone(completed)

    async def test_retry_after_sets_global_week_delay(self):
        job_id = f"weekly_digest:{WEEK_KEY}"
        job_attempt = uuid.uuid4().hex
        allow = datetime.now(timezone.utc) - timedelta(hours=1)
        end = datetime.now(timezone.utc) + timedelta(hours=1)
        future = datetime.now(timezone.utc) + timedelta(minutes=30)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO lmu_week_state(week_key, confirmed_at, send_started_at) "
                "VALUES ($1, NOW(), NOW())", WEEK_KEY)
            await conn.execute(
                "INSERT INTO subscribers(chat_id, daily) VALUES (77, 1) ON CONFLICT DO NOTHING")
            await conn.execute(
                "INSERT INTO lmu_week_recipient(week_key, chat_id, status) "
                "VALUES ($1, 77, 'pending')", WEEK_KEY)
            await conn.execute(
                "INSERT INTO lmu_job(job_id, week_key, kind, run_at, state, attempt_id, lease_until) "
                "VALUES ($1, $2, 'weekly_digest', NOW(), 'running', $3, NOW() + INTERVAL '3 minutes')",
                job_id, WEEK_KEY, job_attempt)
        attempt_id = uuid.uuid4().hex
        self.assertTrue(await bot.claim_recipient(
            WEEK_KEY, 77, attempt_id, job_id, job_attempt, allow, end))
        await bot.finish_recipient(WEEK_KEY, 77, attempt_id, "deferred",
                                   "retry_after", future)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE lmu_week_recipient SET next_retry_at=NOW() - INTERVAL '1 minute' "
                "WHERE week_key=$1 AND chat_id=77", WEEK_KEY)
            week_delay = await conn.fetchval(
                "SELECT next_retry_at FROM lmu_week_state WHERE week_key=$1", WEEK_KEY)
        self.assertIsNotNone(week_delay)
        self.assertFalse(await bot.claim_recipient(
            WEEK_KEY, 77, uuid.uuid4().hex, job_id, job_attempt, allow, end))

    async def test_finish_recipient_atomic_on_stale_attempt(self):
        job_id = f"weekly_digest:{WEEK_KEY}"
        job_attempt = uuid.uuid4().hex
        attempt_id = uuid.uuid4().hex
        future = datetime.now(timezone.utc) + timedelta(minutes=30)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO lmu_week_state(week_key, confirmed_at, send_started_at) "
                "VALUES ($1, NOW(), NOW())", WEEK_KEY)
            await conn.execute(
                "INSERT INTO subscribers(chat_id, daily) VALUES (88, 1) ON CONFLICT DO NOTHING")
            await conn.execute(
                "INSERT INTO lmu_week_recipient(week_key, chat_id, status, attempt_id) "
                "VALUES ($1, 88, 'sending', $2)", WEEK_KEY, attempt_id)
        await bot.finish_recipient(WEEK_KEY, 88, uuid.uuid4().hex, "deferred",
                                   "retry_after", future)
        async with self.pool.acquire() as conn:
            status = await conn.fetchval(
                "SELECT status FROM lmu_week_recipient WHERE week_key=$1 AND chat_id=88",
                WEEK_KEY)
            week_delay = await conn.fetchval(
                "SELECT next_retry_at FROM lmu_week_state WHERE week_key=$1", WEEK_KEY)
        self.assertEqual(status, "sending")
        self.assertIsNone(week_delay)

    async def test_two_independent_connections_one_recipient(self):
        job_id = f"weekly_digest:{WEEK_KEY}"
        job_attempt = uuid.uuid4().hex
        allow = datetime.now(timezone.utc) - timedelta(hours=1)
        end = datetime.now(timezone.utc) + timedelta(hours=1)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO lmu_week_state(week_key, confirmed_at) VALUES ($1, NOW())",
                WEEK_KEY)
            await conn.execute(
                "INSERT INTO subscribers(chat_id, daily) VALUES (99, 1) ON CONFLICT DO NOTHING")
            await conn.execute(
                "INSERT INTO lmu_week_recipient(week_key, chat_id, status) "
                "VALUES ($1, 99, 'pending')", WEEK_KEY)
            await conn.execute(
                "INSERT INTO lmu_job(job_id, week_key, kind, run_at, state, attempt_id, lease_until) "
                "VALUES ($1, $2, 'weekly_digest', NOW(), 'running', $3, NOW() + INTERVAL '3 minutes')",
                job_id, WEEK_KEY, job_attempt)
        first, second = await asyncio.gather(
            bot.claim_recipient(WEEK_KEY, 99, uuid.uuid4().hex, job_id, job_attempt, allow, end),
            bot.claim_recipient(WEEK_KEY, 99, uuid.uuid4().hex, job_id, job_attempt, allow, end),
        )
        self.assertEqual([first, second].count(True), 1)
    async def test_notification_uncertain_on_lease_expiry(self):
        await bot.ensure_notification(WEEK_KEY)
        claimed, attempt = await bot.claim_notification(WEEK_KEY, "final_alert")
        self.assertTrue(claimed)
        async with self.pool.acquire() as conn:
            await conn.execute(
                "UPDATE lmu_admin_notification SET lease_until=NOW() - INTERVAL '1 minute' "
                "WHERE week_key=$1 AND kind='final_alert'", WEEK_KEY)
        await bot.expire_stale_claims()
        async with self.pool.acquire() as conn:
            state = await conn.fetchval(
                "SELECT state FROM lmu_admin_notification "
                "WHERE week_key=$1 AND kind='final_alert'", WEEK_KEY)
        self.assertEqual(state, "uncertain")

    async def test_separate_app_role_is_respectful_of_rls(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='lmu_app_test') THEN "
                "EXECUTE 'CREATE ROLE lmu_app_test LOGIN PASSWORD ''local_test_only'''; "
                "END IF; END $$;")
            await conn.execute(
                "DO $$ BEGIN EXECUTE 'GRANT USAGE ON SCHEMA public TO lmu_app_test'; "
                "EXECUTE 'GRANT SELECT ON lmu_week_state TO lmu_app_test'; END $$;")
            await conn.execute("INSERT INTO lmu_week_state(week_key) VALUES ($1)", WEEK_KEY)
        parsed = urlparse(TEST_DSN)
        app_dsn = TEST_DSN.replace(
            f"{parsed.username}:{parsed.password}@", "lmu_app_test:local_test_only@")
        conn = await asyncpg.connect(app_dsn)
        try:
            visible = await conn.fetchval(
                "SELECT count(*) FROM lmu_week_state WHERE week_key=$1", WEEK_KEY)
        finally:
            await conn.close()
        self.assertEqual(visible, 0)  # RLS: app role without policy sees nothing
        # Role is intentionally kept in the isolated test cluster; no system-wide changes.

    async def test_separate_app_role_allowed_operations_with_policy(self):
        async with self.pool.acquire() as conn:
            await conn.execute(
                "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='lmu_app_test') THEN "
                "EXECUTE 'CREATE ROLE lmu_app_test LOGIN PASSWORD ''local_test_only'''; "
                "END IF; END $$;")
            await conn.execute("DROP POLICY IF EXISTS lmu_week_state_app_policy ON lmu_week_state")
            await conn.execute(
                "DO $$ BEGIN EXECUTE 'GRANT USAGE ON SCHEMA public TO lmu_app_test'; "
                "EXECUTE 'GRANT SELECT, INSERT, UPDATE, DELETE ON lmu_week_state TO lmu_app_test'; END $$;")
            await conn.execute(
                "CREATE POLICY lmu_week_state_app_policy ON lmu_week_state "
                "FOR ALL TO lmu_app_test USING (true) WITH CHECK (true)")
            await conn.execute(
                "INSERT INTO lmu_week_state(week_key) VALUES ($1) ON CONFLICT DO NOTHING",
                "rls-allowed")
        parsed = urlparse(TEST_DSN)
        app_dsn = TEST_DSN.replace(
            f"{parsed.username}:{parsed.password}@", "lmu_app_test:local_test_only@")
        conn = await asyncpg.connect(app_dsn)
        try:
            self.assertEqual(
                await conn.fetchval(
                    "SELECT count(*) FROM lmu_week_state WHERE week_key=$1", "rls-allowed"),
                1)
            await conn.execute(
                "INSERT INTO lmu_week_state(week_key) VALUES ($1)", "rls-inserted")
            await conn.execute(
                "UPDATE lmu_week_state SET manual_hold=TRUE WHERE week_key=$1", "rls-inserted")
            await conn.execute(
                "DELETE FROM lmu_week_state WHERE week_key=$1", "rls-inserted")
        finally:
            await conn.close()
        async with self.pool.acquire() as conn:
            await conn.execute("DROP POLICY IF EXISTS lmu_week_state_app_policy ON lmu_week_state")

    async def test_retention_keeps_active_cycles(self):
        old_key, active_key = "2024-01-02", "2024-01-09"
        async with self.pool.acquire() as conn:
            await conn.execute(
                "INSERT INTO lmu_week_state(week_key, send_completed_at, updated_at) "
                "VALUES ($1, NOW(), NOW() - INTERVAL '120 days')", old_key)
            await conn.execute(
                "INSERT INTO lmu_week_state(week_key, send_started_at, updated_at) "
                "VALUES ($1, NOW(), NOW() - INTERVAL '120 days')", active_key)
            await conn.execute(
                "INSERT INTO lmu_week_recipient (week_key, chat_id, status) VALUES ($1, 42, 'pending')",
                active_key,
            )
        await bot.retention_cleanup()
        async with self.pool.acquire() as conn:
            rows = await conn.fetch("SELECT week_key FROM lmu_week_state ORDER BY week_key")
        self.assertEqual([r["week_key"] for r in rows], [active_key])

    async def test_missing_week_state_is_recovered_by_notification(self):
        await bot.ensure_notification(WEEK_KEY)
        async with self.pool.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT state FROM lmu_admin_notification "
                "WHERE week_key=$1 AND kind='final_alert'", WEEK_KEY)
        self.assertEqual(row["state"], "pending")


    async def test_admin_users_aggregates(self):
        async with self.pool.acquire() as conn:
            await conn.execute("TRUNCATE users, subscribers RESTART IDENTITY CASCADE")
            await conn.execute(
                "INSERT INTO users(chat_id, first_seen, last_seen) VALUES "
                "(1, NOW() - INTERVAL '2 days', NOW()), (2, NOW() - INTERVAL '40 days', NOW() - INTERVAL '40 days')")
            await conn.execute(
                "INSERT INTO subscribers(chat_id, daily, lang) VALUES (1, 1, 'ru'), (2, 0, 'en') "
                "ON CONFLICT (chat_id) DO UPDATE SET daily=EXCLUDED.daily, lang=EXCLUDED.lang")
        metrics = await bot._admin_users_metrics()
        self.assertEqual(metrics["users"], 2)
        self.assertEqual(metrics["subscribers"], 1)
        self.assertEqual(metrics["active_30d"], 1)
        self.assertEqual(metrics["new_7d"], 1)

    async def test_admin_digest_history_excludes_future_weeks(self):
        async with self.pool.acquire() as conn:
            await conn.execute("TRUNCATE lmu_week_state, lmu_week_recipient CASCADE")
            await conn.execute("INSERT INTO lmu_week_state(week_key, send_started_at, snapshot_id) VALUES ('2026-11-24', NOW(), gen_random_uuid()), ('2026-12-01', NOW(), gen_random_uuid())")
            await conn.execute("INSERT INTO lmu_week_state(week_key) VALUES ('2026-12-08')")
        with patch.object(bot, "manual_cycle_key", return_value="2026-12-01"), \
             patch.object(bot, "racing_week_start", return_value=datetime(2026, 12, 1, tzinfo=timezone.utc)):
            metrics = await bot._admin_digest_metrics()
        self.assertEqual([h[0] for h in metrics["history"]], ["2026-12-01", "2026-11-24"])

    async def test_admin_users_metrics_consistent_under_concurrent_changes(self):
        async with self.pool.acquire() as conn:
            await conn.execute("TRUNCATE users, subscribers RESTART IDENTITY CASCADE")
            await conn.execute("INSERT INTO users(chat_id) SELECT generate_series(1, 20)")
            await conn.execute(
                "INSERT INTO subscribers(chat_id, daily, lang) "
                "SELECT generate_series(1, 20), 1, 'ru'")
        stop = asyncio.Event()

        async def churn():
            index = 0
            while not stop.is_set():
                index += 1
                await self.pool.execute(
                    "UPDATE subscribers SET daily=$2 WHERE chat_id=$1",
                    1 + (index % 20), index % 2)
                # Change the composition, not only the daily flag: a pair of
                # separate queries could mix these two snapshots.
                await self.pool.execute(
                    "INSERT INTO users(chat_id) VALUES ($1) ON CONFLICT DO NOTHING",
                    1000 + index)
                await self.pool.execute(
                    "INSERT INTO subscribers(chat_id, daily, lang) VALUES ($1, 1, 'en') "
                    "ON CONFLICT (chat_id) DO NOTHING", 1000 + index)
                await self.pool.execute(
                    "DELETE FROM subscribers WHERE chat_id=$1", 2000 + index)
                await asyncio.sleep(0)

        task = asyncio.create_task(churn())
        try:
            for _ in range(20):
                metrics = await bot._admin_users_metrics()
                self.assertIsNotNone(metrics)
                self.assertGreaterEqual(metrics["users"], 20)
                self.assertLessEqual(metrics["subscribers"], metrics["users"])
        finally:
            stop.set()
            await task

    async def test_admin_system_metrics_with_db(self):
        metrics = await bot._admin_system_metrics()
        self.assertTrue(metrics["db_ready"])
        self.assertGreaterEqual(metrics["jobs"], 0)


if __name__ == "__main__":
    unittest.main()
