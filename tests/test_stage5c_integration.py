"""Stage 5C M-08 admin metrics against an explicitly confirmed local PostgreSQL.

Skipped unless LMU_TEST_DATABASE_URL / LMU_TEST_DB_CONFIRMED point at the
dedicated loopback instance. No production service or network call is made.
"""

import asyncio
import unittest
import uuid
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlparse

import asyncpg

from test_stage3_integration import SKIP_REASON, TEST_DSN, _test_dsn_ok, make_result
from test_stage5a import bot

MIGRATIONS = Path(__file__).resolve().parents[1] / "migrations"
STAGE3 = (MIGRATIONS / "001_stage3.sql").read_text(encoding="utf-8")
# Do not create/modify the shared lmu_bot_app role used by other fixtures.
STAGE5B = (MIGRATIONS / "003_stage5b.sql").read_text(encoding="utf-8").replace(
    "GRANT DELETE ON public.lmu_control_capture TO lmu_bot_app;", "")

UTC = timezone.utc


@unittest.skipUnless(_test_dsn_ok(), SKIP_REASON)
class Stage5cAdminMetricsTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        cls.name = "lmu_stage5c_" + uuid.uuid4().hex
        cls.dsn = urlparse(TEST_DSN)._replace(path=f"/{cls.name}").geturl()
        cls.created = False
        cls.addClassCleanup(lambda: asyncio.run(cls.drop_fixture()))
        asyncio.run(cls.create_fixture())

    @classmethod
    async def create_fixture(cls):
        manager = await asyncpg.connect(TEST_DSN)
        try:
            await manager.execute(f"CREATE DATABASE {cls.name}")
            cls.created = True
        finally:
            await manager.close()
        owner = await asyncpg.connect(cls.dsn)
        try:
            await owner.execute(STAGE3)
            await owner.execute(STAGE5B)
        finally:
            await owner.close()

    @classmethod
    async def drop_fixture(cls):
        manager = await asyncpg.connect(TEST_DSN)
        try:
            if cls.created:
                await manager.execute(f"DROP DATABASE {cls.name}")
        finally:
            await manager.close()

    async def asyncSetUp(self):
        self.pool = await asyncpg.create_pool(self.dsn, min_size=1, max_size=5)
        self.addAsyncCleanup(self.pool.close)
        self.owner = await asyncpg.connect(self.dsn)
        self.addAsyncCleanup(self.owner.close)
        self.enterContext(patch.object(bot, "DB_POOL", self.pool))
        async with self.pool.acquire() as conn:
            await conn.execute(
                "TRUNCATE subscribers, users, sent, lmu_schedule_state, lmu_week_state, "
                "lmu_control_capture CASCADE")
            await conn.execute("DELETE FROM lmu_job")

    def set_clock(self, now):
        test = self

        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return test.clock

        self.clock = now
        self.enterContext(patch.object(bot, "datetime", FixedClock))

    async def stage_control(self, key, captured, *, status="committed", control_state="valid"):
        signature = make_result().composition_signature
        await self.owner.execute(
            "INSERT INTO lmu_week_state (week_key, control_state, control_signature, control_captured_at) "
            "VALUES ($1,$2,$3,$4)", key, control_state, signature, captured)
        await self.owner.execute(
            "INSERT INTO lmu_control_capture (week_key, started_at, completed_at, status, composition_signature) "
            "VALUES ($1,$2,$2,$3,$4)", key, captured, status, signature)

    async def test_history_includes_failed_cycle_and_skips_control_stubs(self):
        # Tuesday 09:59 UTC: the manual/control cycle is still the previous week.
        self.set_clock(datetime(2026, 12, 1, 9, 59, tzinfo=UTC))
        await self.stage_control("2026-11-24", datetime(2026, 11, 23, 12, tzinfo=UTC))
        await self.stage_control("2026-11-17", datetime(2026, 11, 16, 12, tzinfo=UTC))
        await self.stage_control("2026-11-10", datetime(2026, 11, 9, 12, tzinfo=UTC))
        # A real failed cycle: no snapshot_id and no send_started_at, but a
        # job/attempt/recipient exist.
        await self.owner.execute(
            "UPDATE lmu_week_state SET attempt_count=1, next_retry_at=$2 WHERE week_key=$1",
            "2026-11-10", datetime(2026, 11, 10, 11, tzinfo=UTC))
        await self.owner.execute(
            "INSERT INTO lmu_job (job_id, week_key, kind, run_at, state) "
            "VALUES ('fail-1', $1, 'weekly_digest', $2, 'expired')",
            "2026-11-10", datetime(2026, 11, 10, 10, 30, tzinfo=UTC))
        await self.owner.execute(
            "INSERT INTO lmu_week_recipient (week_key, chat_id, status) VALUES ($1, 7, 'pending')",
            "2026-11-10")

        metrics = await bot._admin_digest_metrics()
        self.assertIsNotNone(metrics)
        self.assertEqual(metrics["week_key"], "2026-11-24")
        keys = [row[0] for row in metrics["history"]]
        self.assertIn("2026-11-10", keys)
        self.assertNotIn("2026-11-17", keys)
        self.assertNotIn("2026-11-24", keys)
        failed = [row for row in metrics["history"] if row[0] == "2026-11-10"][0]
        self.assertEqual(failed[1:3], (1, 0))

    async def test_gate_ok_uses_db_gate_not_only_capture_status(self):
        self.set_clock(datetime(2026, 12, 1, 9, 59, tzinfo=UTC))
        await self.stage_control("2026-11-24", datetime(2026, 11, 23, 12, tzinfo=UTC))
        self.assertTrue((await bot._admin_digest_metrics())["gate_ok"])

        await self.owner.execute(
            "UPDATE lmu_week_state SET manual_hold=TRUE WHERE week_key='2026-11-24'")
        self.assertFalse((await bot._admin_digest_metrics())["gate_ok"])

        await self.owner.execute(
            "UPDATE lmu_week_state SET manual_hold=FALSE WHERE week_key='2026-11-24'")
        await self.owner.execute(
            "UPDATE lmu_control_capture SET status='failed' WHERE week_key='2026-11-24'")
        self.assertFalse((await bot._admin_digest_metrics())["gate_ok"])

        await self.owner.execute(
            "UPDATE lmu_control_capture SET status='committed' WHERE week_key='2026-11-24'")
        await self.owner.execute(
            "UPDATE lmu_week_state SET control_state='error' WHERE week_key='2026-11-24'")
        self.assertFalse((await bot._admin_digest_metrics())["gate_ok"])

    async def test_tuesday_1000_switches_current_week_and_history_limit(self):
        self.set_clock(datetime(2026, 12, 1, 10, 1, tzinfo=UTC))
        await self.stage_control("2026-12-01", datetime(2026, 11, 30, 12, tzinfo=UTC))
        await self.stage_control("2026-11-24", datetime(2026, 11, 23, 12, tzinfo=UTC))
        await self.stage_control("2026-11-17", datetime(2026, 11, 16, 12, tzinfo=UTC))
        await self.owner.execute(
            "UPDATE lmu_week_state SET attempt_count=1 WHERE week_key='2026-11-17'")

        metrics = await bot._admin_digest_metrics()
        self.assertEqual(metrics["week_key"], "2026-12-01")
        self.assertTrue(metrics["gate_ok"])
        keys = [row[0] for row in metrics["history"]]
        self.assertIn("2026-11-17", keys)
        self.assertNotIn("2026-11-24", keys)
        self.assertNotIn("2026-12-01", keys)

    async def test_user_union_and_subscriber_share(self):
        await self.owner.execute("INSERT INTO users (chat_id) VALUES (1), (2), (3)")
        await self.owner.execute(
            "INSERT INTO subscribers (chat_id, daily) VALUES (1, 1), (2, 1), (3, 0), (99, 1)")

        metrics = await bot._admin_users_metrics()
        self.assertEqual(metrics["users"], 4)
        self.assertEqual(metrics["subscribers"], 3)
        self.assertLessEqual(metrics["subscribers"], metrics["users"])
        self.assertIn("75%", bot._admin_users_text("ru", metrics))


if __name__ == "__main__":
    unittest.main()
