import ast
import asyncio
import os
import statistics
import subprocess
import sys
import tempfile
import time
import unittest
import uuid
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch, MagicMock

import bot


class Stage5cRegressionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self._old_env = os.environ.get("DISABLE_AUTO_DIGEST")
        os.environ.pop("DISABLE_AUTO_DIGEST", None)

    async def asyncTearDown(self):
        if self._old_env is None:
            os.environ.pop("DISABLE_AUTO_DIGEST", None)
        else:
            os.environ["DISABLE_AUTO_DIGEST"] = self._old_env

    def test_inline_id_short_passthrough(self):
        short = "rc-event-1"
        self.assertEqual(bot._inline_id(short), short)

    def test_inline_id_long_hashed(self):
        long_id = "x" * 100
        short = bot._inline_id(long_id)
        self.assertLessEqual(len(short.encode("utf-8")), 64)
        self.assertEqual(short, bot._inline_id(long_id))

    async def test_healthz_degraded_returns_503(self):
        old_pool = bot.DB_POOL
        bot.DB_POOL = None
        try:
            resp = await bot.healthz(__import__("types").SimpleNamespace())
            self.assertEqual(resp.status, 503)
        finally:
            bot.DB_POOL = old_pool

    def test_mass_send_disabled_env(self):
        os.environ["DISABLE_AUTO_DIGEST"] = "1"
        self.assertTrue(bot._mass_send_disabled())
        os.environ["DISABLE_AUTO_DIGEST"] = "0"
        self.assertFalse(bot._mass_send_disabled())

    async def test_mass_send_blocks_reconcile(self):
        # Reconcile must still do its non-send maintenance work while the
        # deployment switch is on; only weekly jobs may be withheld.
        class Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *_args):
                return False

        jobs = [{"job_id": "weekly", "kind": "weekly_digest",
                 "week_key": "2026-11-24", "payload": {}}]
        conn = SimpleNamespace(
            fetchval=AsyncMock(return_value=1),
            fetch=AsyncMock(side_effect=[[], jobs]),
        )
        pool = SimpleNamespace(acquire=lambda: Acquire())
        scheduler = MagicMock()
        with patch.object(bot, "DB_POOL", pool), \
                patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_mass_send_disabled", return_value=True), \
                patch.object(bot, "expire_stale_claims", new=AsyncMock()) as expire, \
                patch.object(bot, "restore_schedule_from_db", new=AsyncMock()) as restore, \
                patch.object(bot, "_db_now", new=AsyncMock(
                    return_value=datetime(2026, 11, 24, 11, tzinfo=timezone.utc))), \
                patch.object(bot, "_reconcile_week", new=AsyncMock()) as reconcile_week, \
                patch.object(bot, "_ensure_daily_job", new=AsyncMock()) as ensure_daily, \
                patch.object(bot, "deliver_admin_notifications", new=AsyncMock()) as notify, \
                patch.object(bot, "retention_cleanup", new=AsyncMock()) as cleanup, \
                patch.object(bot, "scheduler", scheduler):
            await bot.reconcile()
        expire.assert_awaited_once()
        restore.assert_awaited_once()
        reconcile_week.assert_awaited()
        ensure_daily.assert_awaited_once()
        notify.assert_awaited_once()
        cleanup.assert_awaited_once()
        scheduler.add_job.assert_not_called()

    async def test_long_schedule_sends_document(self):
        long_text = "x" * 5000
        with patch.object(bot, "bot") as b:
            b.send_document = AsyncMock(return_value=None)
            status, ec, ra = await bot.send_weekly_payload(1, long_text, "ru")
            self.assertEqual(status, "sent")
            b.send_document.assert_awaited_once()

    async def test_retry_after_returns_deferred(self):
        import aiogram.exceptions
        with patch.object(bot, "bot") as b:
            b.send_message = AsyncMock(side_effect=bot.TelegramRetryAfter(method=None, message="retry", retry_after=5))
            status, ec, ra = await bot.send_weekly_message(1, "hi")
            self.assertEqual(status, "deferred")
            self.assertEqual(ec, "retry_after")

    async def test_incomplete_html_raises(self):
        html = "<div class='scheduled-race-card'><h4>Race</h4></div>"
        with self.assertRaises(Exception):
            bot.parse_rc_html(html)

    async def test_refresh_503_on_failure(self):
        # refresh_endpoint returns 503 when update fails; isolate the rate limiter
        # so the test does not inherit state from other modules' refresh tests.
        req = MagicMock()
        req.headers = {"X-Refresh-Token": "secret"}
        with patch.object(bot, "REFRESH_SECRET", "secret"), \
                patch.object(bot, "_last_refresh_monotonic", None), \
                patch.object(bot, "_refresh_in_progress", False), \
                patch.object(bot, "update_rc_cache", new=AsyncMock(
                    return_value=MagicMock(outcome="failed_fetch", count=0, error="boom"))):
            resp = await bot.refresh_endpoint(req)
        self.assertEqual(resp.status, 503)

    async def test_admin_digest_metrics_no_crash(self):
        # Same shape as the real query: counts, history and DB gate.
        captured = datetime(2026, 11, 23, 12, tzinfo=timezone.utc)
        signature = "a" * 64
        week = {"manual_hold": False, "send_completed_at": None,
                "control_state": "valid", "control_signature": signature,
                "control_captured_at": captured}
        capture = {"status": "committed", "started_at": captured, "completed_at": captured,
                   "composition_signature": signature}
        conn = SimpleNamespace(
            fetchrow=AsyncMock(side_effect=[week, capture]),
            fetch=AsyncMock(side_effect=[
                [{"status": "sent", "n": 2}, {"status": "pending", "n": 1}],
                [{"week_key": "2026-11-17", "send_started_at": None, "send_completed_at": None}],
                [{"week_key": "2026-11-17", "status": "sent", "n": 1}],
            ]),
        )

        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime(2026, 12, 1, 9, 59, tzinfo=timezone.utc)

        class Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *_args):
                return False

        with patch.object(bot, "datetime", FixedClock), \
                patch.object(bot, "DB_POOL", SimpleNamespace(acquire=lambda: Acquire())):
            metrics = await bot._admin_digest_metrics()
        self.assertEqual(metrics["week_key"], "2026-11-24")
        self.assertEqual(metrics["counts"]["sent"], 2)
        self.assertEqual(metrics["counts"]["pending"], 1)
        self.assertEqual(metrics["recipients"], 3)
        self.assertEqual(metrics["history"], [("2026-11-17", 1, 1, None, None)])
        self.assertTrue(metrics["gate_ok"])


class Stage5cShutdownTests(unittest.IsolatedAsyncioTestCase):
    """Regressions for the single shutdown budget (M-04)."""

    async def asyncSetUp(self):
        self._saved = {
            "shutting_down": bot._shutting_down,
            "deadline": bot._shutdown_deadline,
            "stop_event": bot._stop_event,
            "app_runner": bot._app_runner,
            "pool": bot.DB_POOL,
        }
        bot._shutting_down = False
        bot._shutdown_deadline = None
        bot._stop_event = None
        bot._app_runner = None
        bot.DB_POOL = None

    async def asyncTearDown(self):
        bot._shutting_down = self._saved["shutting_down"]
        bot._shutdown_deadline = self._saved["deadline"]
        bot._stop_event = self._saved["stop_event"]
        bot._app_runner = self._saved["app_runner"]
        bot.DB_POOL = self._saved["pool"]

    @staticmethod
    async def _worker(events):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            events.append("task_cancel")
            raise

    async def test_request_stop_sets_single_deadline_and_event(self):
        bot._stop_event = asyncio.Event()
        with patch.object(bot, "SHUTDOWN_BUDGET_SECONDS", 25.0):
            bot._request_stop()
            deadline = bot._shutdown_deadline
            self.assertTrue(bot._shutting_down)
            self.assertTrue(bot._stop_event.is_set())
            self.assertGreaterEqual(deadline - time.monotonic(), 24.0)
            bot._request_stop()
            self.assertEqual(bot._shutdown_deadline, deadline)

    async def test_shutdown_order_and_task_grace(self):
        events = []
        worker = asyncio.create_task(self._worker(events))
        await asyncio.sleep(0)
        pool = SimpleNamespace(close=AsyncMock(side_effect=lambda: events.append("pool_close")),
                               terminate=MagicMock())
        bot.DB_POOL = pool
        bot._app_runner = SimpleNamespace(
            cleanup=AsyncMock(side_effect=lambda: events.append("http")))
        scheduler = MagicMock()
        scheduler.shutdown.side_effect = lambda **kwargs: events.append("scheduler")
        with patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "SHUTDOWN_BUDGET_SECONDS", 1.0), \
                patch.object(bot, "SHUTDOWN_GRACE_SECONDS", 0.05), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[worker]), \
                patch.object(bot, "REAL_CURRENT_TASK", return_value=object()), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock(side_effect=lambda: events.append("telegram"))
            started = time.monotonic()
            await bot.shutdown()
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.0)
        self.assertEqual(events, ["http", "task_cancel", "scheduler", "telegram", "pool_close"])
        scheduler.pause.assert_called_once_with()
        pool.terminate.assert_not_called()
        self.assertIsNone(bot.DB_POOL)
        self.assertIsNone(bot._app_runner)

    async def test_shutdown_terminates_pool_when_budget_exhausted(self):
        async def slow():
            await asyncio.sleep(5)

        pool = SimpleNamespace(close=AsyncMock(side_effect=slow), terminate=MagicMock())
        bot.DB_POOL = pool
        bot._shutdown_deadline = time.monotonic() + 0.05
        with patch.object(bot, "scheduler", MagicMock()), \
                patch.object(bot, "SHUTDOWN_GRACE_SECONDS", 0.01), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[]), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock()
            started = time.monotonic()
            await bot.shutdown()
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.0)
        pool.terminate.assert_called_once_with()
        self.assertIsNone(bot.DB_POOL)

    async def test_shutdown_reuses_deadline_set_by_signal(self):
        bot._stop_event = asyncio.Event()
        bot._request_stop()
        deadline = bot._shutdown_deadline
        with patch.object(bot, "scheduler", MagicMock()), \
                patch.object(bot, "SHUTDOWN_BUDGET_SECONDS", 25.0), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[]), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock()
            await bot.shutdown()
        self.assertEqual(bot._shutdown_deadline, deadline)

    async def test_init_db_closes_pool_on_schema_error(self):
        pool = SimpleNamespace(close=AsyncMock(), terminate=MagicMock())
        with patch.object(bot.asyncpg, "create_pool", new=AsyncMock(return_value=pool)), \
                patch.object(bot, "validate_schema",
                             new=AsyncMock(side_effect=RuntimeError("bad schema"))), \
                patch.object(bot, "SHUTDOWN_GRACE_SECONDS", 0.05):
            with self.assertRaisesRegex(RuntimeError, "bad schema"):
                await bot.init_db()
        pool.close.assert_awaited_once()
        pool.terminate.assert_not_called()
        self.assertIsNone(bot.DB_POOL)

    async def test_init_db_terminates_pool_when_close_times_out(self):
        async def slow():
            await asyncio.sleep(5)

        pool = SimpleNamespace(close=AsyncMock(side_effect=slow), terminate=MagicMock())
        with patch.object(bot.asyncpg, "create_pool", new=AsyncMock(return_value=pool)), \
                patch.object(bot, "validate_schema",
                             new=AsyncMock(side_effect=RuntimeError("bad schema"))), \
                patch.object(bot, "SHUTDOWN_GRACE_SECONDS", 0.05):
            with self.assertRaisesRegex(RuntimeError, "bad schema"):
                await bot.init_db()
        pool.terminate.assert_called_once_with()
        self.assertIsNone(bot.DB_POOL)

    async def test_main_cleans_up_when_startup_fails(self):
        pool = SimpleNamespace(close=AsyncMock(), terminate=MagicMock())
        bot.DB_POOL = pool
        restore = AsyncMock()
        webhook = AsyncMock()
        scheduler = MagicMock()
        with patch.object(bot, "validate_config"), \
                patch.object(bot, "DATA_DIR", MagicMock()), \
                patch.object(bot, "REAL_GET_RUNNING_LOOP",
                             return_value=SimpleNamespace(add_signal_handler=lambda *args: None)), \
                patch.object(bot, "init_db_with_retry",
                             new=AsyncMock(side_effect=RuntimeError("startup boom"))), \
                patch.object(bot, "restore_schedule_from_db", new=restore), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[]), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock()
            tg.set_webhook = webhook
            with self.assertRaisesRegex(RuntimeError, "startup boom"):
                await bot.main()
        restore.assert_not_awaited()
        webhook.assert_not_awaited()
        scheduler.start.assert_not_called()
        tg.session.close.assert_awaited_once()
        pool.close.assert_awaited_once()
        self.assertIsNone(bot.DB_POOL)

    async def test_signal_during_startup_aborts_before_webhook(self):
        handlers = []
        pool = SimpleNamespace(close=AsyncMock(), terminate=MagicMock())
        bot.DB_POOL = pool
        restore = AsyncMock()
        scheduler = MagicMock()

        async def init_and_stop():
            bot._request_stop()

        with patch.object(bot, "validate_config"), \
                patch.object(bot, "DATA_DIR", MagicMock()), \
                patch.object(bot, "REAL_GET_RUNNING_LOOP", return_value=SimpleNamespace(
                    add_signal_handler=lambda sig, handler: handlers.append(handler))), \
                patch.object(bot, "init_db_with_retry", new=AsyncMock(side_effect=init_and_stop)), \
                patch.object(bot, "restore_schedule_from_db", new=restore), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[]), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock()
            tg.set_webhook = AsyncMock()
            await bot.main()
        self.assertEqual(len(handlers), 2)
        self.assertIs(handlers[0], bot._request_stop)
        restore.assert_not_awaited()
        tg.set_webhook.assert_not_awaited()
        scheduler.start.assert_not_called()
        tg.session.close.assert_awaited_once()
        pool.close.assert_awaited_once()


class Stage5cCleanupCancellationTests(unittest.IsolatedAsyncioTestCase):
    """M-04: cleanup coroutines that suppress repeated CancelledError must not
    stretch the single shutdown budget. wait_for() cancels its inner task on
    timeout and then awaits it, so such a coroutine holds shutdown past the
    deadline; asyncio.wait() returns at the bound instead."""

    BUDGET = 0.1
    TOLERANCE = 0.1
    STUBBORN = 0.5

    async def asyncSetUp(self):
        self._saved = {
            "shutting_down": bot._shutting_down,
            "deadline": bot._shutdown_deadline,
            "stop_event": bot._stop_event,
            "app_runner": bot._app_runner,
            "pool": bot.DB_POOL,
        }
        bot._shutting_down = False
        bot._shutdown_deadline = None
        bot._stop_event = None
        bot._app_runner = None
        bot.DB_POOL = None

    async def asyncTearDown(self):
        bot._shutting_down = self._saved["shutting_down"]
        bot._shutdown_deadline = self._saved["deadline"]
        bot._stop_event = self._saved["stop_event"]
        bot._app_runner = self._saved["app_runner"]
        bot.DB_POOL = self._saved["pool"]

    def _stubborn_cleanup(self, label, events, stop):
        """Catch cancellation, then keep running for a measurable extra time."""

        async def cleanup():
            events.append("start:" + label)
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                events.append("cancel:" + label)
                end = time.monotonic() + self.STUBBORN
                while time.monotonic() < end and not stop.is_set():
                    try:
                        await asyncio.sleep(0.005)
                    except asyncio.CancelledError:
                        events.append("recancel:" + label)
            events.append("done:" + label)

        return cleanup

    @staticmethod
    def _capture_created_tasks(stack):
        """Record tasks created by the bounded waits so tests can drain them."""
        created = []

        def ensure(awaitable):
            task = asyncio.ensure_future(awaitable)
            created.append(task)
            return task

        stack.enter_context(patch.object(bot, "REAL_ENSURE_FUTURE", new=ensure))
        return created

    @staticmethod
    async def _drain_created(stop, created):
        stop.set()
        if created:
            await asyncio.wait(created, timeout=0.2)

    async def _timer_baseline(self):
        """Measure this event loop's delay for a budget-sized timer.

        An absolute wall-clock limit is sensitive to transient load (subprocess
        spawns, GC in the full suite). Comparing against a sleep of the same
        duration on the same loop keeps the budget check strict while removing
        that measurement noise.
        """
        started = time.monotonic()
        await asyncio.sleep(self.BUDGET)
        return time.monotonic() - started

    @staticmethod
    async def _old_await_within(awaitable, timeout, label):
        """The old wait_for-based cleanup wait, used to prove the regressions."""
        return await asyncio.wait_for(awaitable, timeout=timeout)

    async def _run_cleanup_shutdown(self, label, old_style=False):
        events = []
        stop = asyncio.Event()
        cleanup = AsyncMock(side_effect=self._stubborn_cleanup(label, events, stop))
        pool = SimpleNamespace(close=AsyncMock(), terminate=MagicMock())
        if label == "pool":
            pool.close = cleanup
        bot.DB_POOL = pool
        bot._app_runner = SimpleNamespace(cleanup=cleanup if label == "http" else AsyncMock())
        bot._shutdown_deadline = time.monotonic() + self.BUDGET
        with ExitStack() as stack:
            stack.enter_context(patch.object(bot, "scheduler", MagicMock()))
            stack.enter_context(patch.object(bot, "REAL_ALL_TASKS", return_value=[]))
            created = self._capture_created_tasks(stack)
            if old_style:
                stack.enter_context(patch.object(bot, "_await_within", new=self._old_await_within))
            tg = stack.enter_context(patch.object(bot, "bot"))
            tg.session.close = cleanup if label == "telegram" else AsyncMock()
            started = time.monotonic()
            await bot.shutdown()
            elapsed = time.monotonic() - started
        await self._drain_created(stop, created)
        return elapsed, events, pool

    async def test_stubborn_cleanup_never_exceeds_budget(self):
        for label in ("pool", "http", "telegram"):
            with self.subTest(label=label):
                elapsed, events, pool = await self._run_cleanup_shutdown(label)
                self.assertLess(elapsed, self.BUDGET + self.TOLERANCE)
                self.assertIn("cancel:" + label, events)
                if label == "pool":
                    pool.terminate.assert_called_once_with()
                self.assertIsNone(bot.DB_POOL)

    async def test_old_wait_for_exceeds_budget_for_every_cleanup_path(self):
        """Proof the regressions above detect the old wait_for behaviour."""
        for label in ("pool", "http", "telegram"):
            with self.subTest(label=label):
                elapsed, _, _ = await self._run_cleanup_shutdown(label, old_style=True)
                # The bounded assertion in the regression above fails on old code.
                self.assertGreater(elapsed, self.BUDGET + self.TOLERANCE)
                self.assertGreater(elapsed, self.BUDGET + 0.2)

    async def test_asyncgen_close_suppressing_cancellation_is_bounded(self):
        baseline = await self._timer_baseline()
        events = []
        stop = asyncio.Event()
        loop = SimpleNamespace(shutdown_asyncgens=AsyncMock(
            side_effect=self._stubborn_cleanup("asyncgen", events, stop)))
        bot._shutdown_deadline = time.monotonic() + self.BUDGET
        with ExitStack() as stack:
            created = self._capture_created_tasks(stack)
            started = time.monotonic()
            await bot._drain_entry(loop, [], bot._shutdown_deadline)
            elapsed = time.monotonic() - started
        await self._drain_created(stop, created)
        self.assertLess(elapsed, baseline + self.TOLERANCE)
        self.assertIn("cancel:asyncgen", events)

    async def test_old_wait_for_exceeds_budget_for_asyncgen(self):
        baseline = await self._timer_baseline()
        events = []
        stop = asyncio.Event()
        loop = SimpleNamespace(shutdown_asyncgens=AsyncMock(
            side_effect=self._stubborn_cleanup("asyncgen", events, stop)))
        bot._shutdown_deadline = time.monotonic() + self.BUDGET
        with ExitStack() as stack:
            created = self._capture_created_tasks(stack)
            stack.enter_context(patch.object(bot, "_await_within", new=self._old_await_within))
            started = time.monotonic()
            await bot._drain_entry(loop, [], bot._shutdown_deadline)
            elapsed = time.monotonic() - started
        await self._drain_created(stop, created)
        self.assertGreater(elapsed, baseline + self.TOLERANCE)


class Stage5cMassSendGuardTests(unittest.IsolatedAsyncioTestCase):
    """C-01: the deployment switch must hold in every send path, at run time."""

    async def asyncSetUp(self):
        self._old_env = os.environ.get("DISABLE_AUTO_DIGEST")
        os.environ["DISABLE_AUTO_DIGEST"] = "1"
        self._old_shutting_down = bot._shutting_down
        bot._shutting_down = False

    async def asyncTearDown(self):
        if self._old_env is None:
            os.environ.pop("DISABLE_AUTO_DIGEST", None)
        else:
            os.environ["DISABLE_AUTO_DIGEST"] = self._old_env
        bot._shutting_down = self._old_shutting_down

    async def test_queued_broadcast_is_blocked_when_executed(self):
        reply = AsyncMock()
        with patch.object(bot, "all_subscribers", new=AsyncMock()) as subscribers, \
                patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock()
            await bot._broadcast("hello", reply)
        reply.assert_awaited_once_with("Массовые отправки отключены")
        subscribers.assert_not_awaited()
        tg.send_message.assert_not_awaited()

    async def test_queued_manual_digest_is_blocked_when_executed(self):
        reply = AsyncMock()
        payload = {"week_key": "2026-01-06", "snapshot_id": None}
        with patch.object(bot, "DB_POOL", MagicMock()), \
                patch.object(bot, "_manual_offer", new=AsyncMock()) as offer, \
                patch.object(bot, "update_rc_cache", new=AsyncMock()) as update, \
                patch.object(bot, "_persistent_digest", new=AsyncMock()) as digest:
            await bot._run_manual_digest(bot.WEEKLY_MANUAL_START_AT, payload, reply)
        reply.assert_awaited_once_with("Массовые отправки отключены")
        offer.assert_not_awaited()
        update.assert_not_awaited()
        digest.assert_not_awaited()

    async def test_dbless_weekly_digest_is_blocked(self):
        old_pool = bot.DB_POOL
        bot.DB_POOL = None
        try:
            with patch.object(bot, "all_subscribers", new=AsyncMock()) as subscribers, \
                    patch.object(bot, "safe_send", new=AsyncMock()) as send:
                await bot.weekly_digest()
            subscribers.assert_not_awaited()
            send.assert_not_awaited()
        finally:
            bot.DB_POOL = old_pool

    async def test_weekly_cycle_is_blocked_in_both_paths(self):
        with patch.object(bot, "DB_POOL", MagicMock()), \
                patch.object(bot, "_prepare_week", new=AsyncMock()) as prepare, \
                patch.object(bot, "update_rc_cache", new=AsyncMock()) as update:
            await bot.weekly_cycle()
        prepare.assert_not_awaited()
        update.assert_not_awaited()

    async def test_due_jobs_skip_weekly_but_keep_daily(self):
        with patch.object(bot, "_run_daily_retry", new=AsyncMock()) as daily, \
                patch.object(bot, "_prepare_week", new=AsyncMock()) as prepare, \
                patch.object(bot, "weekly_digest", new=AsyncMock()) as weekly, \
                patch.object(bot, "_persistent_digest", new=AsyncMock()) as resume:
            await bot._run_due_job("daily_update", "2026-01-06", "daily_update", {"date": "2026-01-06"})
            await bot._run_due_job("weekly_cycle", "2026-01-06", "w", {})
            await bot._run_due_job("weekly_digest", "2026-01-06", "w", {})
            await bot._run_due_job("digest_resume", "2026-01-06", "w", {})
        daily.assert_awaited_once_with("2026-01-06")
        prepare.assert_not_awaited()
        weekly.assert_not_awaited()
        resume.assert_not_awaited()

    async def test_reconcile_skips_disabled_weekly_jobs_only(self):
        class Acquire:
            def __init__(self, conn):
                self.conn = conn

            async def __aenter__(self):
                return self.conn

            async def __aexit__(self, *_args):
                return False

        jobs = [
            {"job_id": "daily_update", "kind": "daily_update", "week_key": "daily_update", "payload": {}},
            {"job_id": "weekly", "kind": "weekly_digest", "week_key": "2026-01-06", "payload": {}},
        ]
        conn = SimpleNamespace(
            fetchval=AsyncMock(return_value=1),
            fetch=AsyncMock(side_effect=[[], jobs]),
        )
        pool = SimpleNamespace(acquire=lambda: Acquire(conn))
        scheduler = MagicMock()
        with patch.object(bot, "DB_POOL", pool), \
                patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "expire_stale_claims", new=AsyncMock()), \
                patch.object(bot, "restore_schedule_from_db", new=AsyncMock()), \
                patch.object(bot, "_db_now", new=AsyncMock(return_value=datetime(2026, 1, 6, 11, tzinfo=timezone.utc))), \
                patch.object(bot, "_reconcile_week", new=AsyncMock()), \
                patch.object(bot, "_ensure_daily_job", new=AsyncMock()), \
                patch.object(bot, "deliver_admin_notifications", new=AsyncMock()), \
                patch.object(bot, "retention_cleanup", new=AsyncMock()), \
                patch.object(bot, "scheduler", scheduler):
            await bot.reconcile()
        kinds = [call.args[0] for call in scheduler.add_job.call_args_list]
        self.assertEqual(kinds, [bot._run_due_job])
        args = [call.kwargs["args"] for call in scheduler.add_job.call_args_list]
        self.assertEqual([a[0] for a in args], ["daily_update"])

    async def test_daily_update_still_runs_under_disable(self):
        result = MagicMock(ok=True)
        scheduler = MagicMock()
        with patch.object(bot, "DB_POOL", None), \
                patch.object(bot, "update_rc_cache", new=AsyncMock(return_value=result)) as update, \
                patch.object(bot, "scheduler", scheduler):
            await bot.daily_update_job()
        update.assert_awaited_once_with(force=True, reason="daily")
        scheduler.add_job.assert_not_called()

    async def test_user_commands_still_work_under_disable(self):
        msg = MagicMock()
        msg.chat.id = 42
        msg.answer = AsyncMock()
        with patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "get_tz", new=AsyncMock(return_value="UTC")), \
                patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)), \
                patch.object(bot, "load_events", return_value=[]), \
                patch.object(bot, "is_subscribed", new=AsyncMock(return_value=True)), \
                patch.object(bot, "_is_admin_sender", return_value=False):
            await bot.cmd_next(msg)
            await bot.cmd_start(msg)
        self.assertEqual(msg.answer.await_count, 2)


class Stage5cParserCompletenessTests(unittest.IsolatedAsyncioTestCase):
    """M-05: confirmed RaceControl card structure, no fixed race/container count."""

    NOW = datetime(2026, 11, 29, 0, 0, tzinfo=timezone.utc)

    @staticmethod
    def card(title, *, tier="Beginner", track="Spa", duration="30 minutes",
             containers=(("29 Nov at 10:10am",),)):
        """Confirmed 29.11 structure: tier span, h4, img[alt], race-header, marquee."""
        html = (
            '<div class="scheduled-race-card">'
            f'<span class="badge tier-badge">{tier}</span>'
            f'<h4>{title}</h4>'
            f'<img alt="{title}">'
            f'<div class="race-header"><span>Track</span><span>{track}</span></div>'
            f'<div class="race-header"><span>Duration</span><span>{duration}</span></div>'
        )
        for group in containers:
            badges = "".join(f'<span class="badge">{b}</span>' for b in group)
            html += f'<div class="marquee-content">{badges}</div>'
        return html + '</div>'

    def test_all_marquee_containers_are_parsed(self):
        html = self.card("Series A", containers=(
            ("29 Nov at 10:10am",), ("29 Nov at 11:15am",), ("29 Nov at 12:20pm",)))
        parsed = bot.parse_rc_html(html, now=self.NOW)
        self.assertEqual(len(parsed.events), 3)
        self.assertEqual(parsed.diagnostics["containers_found"], 3)
        self.assertEqual(parsed.diagnostics["containers_with_badges"], 3)
        self.assertEqual(parsed.diagnostics["containers_empty"], 0)
        self.assertEqual(parsed.diagnostics["badges_seen"], 3)
        self.assertEqual(parsed.diagnostics["badges_parsed"], 3)
        self.assertEqual({e["start_utc"] for e in parsed.events}, {
            "2026-11-29T10:10:00Z", "2026-11-29T11:15:00Z", "2026-11-29T12:20:00Z"})

    def test_multiple_cards_with_different_container_counts(self):
        html = (self.card("Series A", containers=(("29 Nov at 10:10am",),))
                + self.card("Series B", tier="Advanced", track="Monza",
                            containers=(("29 Nov at 1:30pm",), ("29 Nov at 2:45pm",))))
        parsed = bot.parse_rc_html(html, now=self.NOW)
        self.assertEqual(len(parsed.events), 3)
        self.assertEqual(parsed.diagnostics["cards_found"], 2)
        self.assertEqual(parsed.diagnostics["cards_processed"], 2)
        self.assertEqual(parsed.diagnostics["containers_found"], 3)

    def test_empty_container_is_rejected(self):
        html = self.card("Series A", containers=(
            ("29 Nov at 10:10am",), ()))
        with self.assertRaisesRegex(bot.ScheduleParseError, "empty marquee container"):
            bot.parse_rc_html(html, now=self.NOW)

    def test_missing_container_is_rejected(self):
        html = (
            '<div class="scheduled-race-card">'
            '<span class="badge tier-badge">Beginner</span><h4>Series A</h4>'
            '<div class="race-header"><span>Track</span><span>Spa</span></div>'
            '<div class="race-header"><span>Duration</span><span>30 minutes</span></div>'
            '</div>'
        )
        with self.assertRaisesRegex(bot.ScheduleParseError, "card without marquee container"):
            bot.parse_rc_html(html, now=self.NOW)

    def test_partial_badge_set_is_rejected(self):
        html = self.card("Series A", containers=(
            ("29 Nov at 10:10am", "not a badge"),))
        with self.assertRaisesRegex(bot.ScheduleParseError, "partial badge parsing"):
            bot.parse_rc_html(html, now=self.NOW)

    def test_changed_card_class_is_rejected_as_partial_schedule(self):
        html = (self.card("Series A", containers=(("29 Nov at 10:10am",),))
                + self.card("Series B", tier="Advanced", track="Monza",
                            containers=(("29 Nov at 11:15am",),)))
        html = html.replace('class="scheduled-race-card"',
                            'class="scheduled-race-card-old"', 1)
        with self.assertRaisesRegex(bot.ScheduleParseError, "race card missing from selector"):
            bot.parse_rc_html(html, now=self.NOW)

    def test_changed_number_of_cards_is_accepted(self):
        html = "".join([
            self.card("A", containers=((badge,),))
            for badge in ("29 Nov at 10:10am", "29 Nov at 11:15am", "29 Nov at 12:20pm")
        ])
        parsed = bot.parse_rc_html(html, now=self.NOW)
        self.assertEqual(parsed.diagnostics["cards_found"], 3)
        self.assertEqual(parsed.diagnostics["structure_mismatch"], 0)
        self.assertEqual(len(parsed.events), 3)

    async def test_partial_parse_blocks_week_control(self):
        old_attempt, old_success = bot._last_rc_attempt, bot._last_rc_success
        try:
            bot._last_rc_attempt = None
            bot._last_rc_success = None
            with patch.object(bot, "_blocked_control_weeks", set()), \
                    patch.object(bot, "DB_POOL", None), \
                    patch.object(bot, "fetch_racecontrol_events",
                                 new=AsyncMock(side_effect=bot.ScheduleParseError("partial"))):
                result = await bot.update_rc_cache(force=True, reason="http")
            self.assertEqual(result.outcome, bot.UpdateOutcome.FAILED_PARSE.value)
            self.assertEqual(len(bot._blocked_control_weeks), 1)
        finally:
            bot._last_rc_attempt = old_attempt
            bot._last_rc_success = old_success

    async def test_parse_failure_keeps_previous_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory) / "rc_schedule.json"
            previous = [{"id": "old", "title": "Old", "start_utc": "2026-11-28T10:00:00Z"}]
            cache.write_text(bot.json.dumps(previous), encoding="utf-8")
            old_success = bot._last_rc_success
            old_attempt = bot._last_rc_attempt
            try:
                bot._last_rc_success = None
                bot._last_rc_attempt = None
                broken = self.card("Series A", containers=(("29 Nov at 10:10am",), ()))
                with patch.object(bot, "DB_POOL", None), \
                        patch.object(bot, "RC_CACHE_PATH", cache), \
                        patch.object(bot, "_write_cache_atomic", new=MagicMock()) as write_cache, \
                        patch.object(bot, "fetch_racecontrol_events",
                                     new=AsyncMock(side_effect=lambda: bot.parse_rc_html(broken, now=self.NOW))):
                    result = await bot.update_rc_cache(force=True, reason="http")
                    self.assertEqual(result.outcome, bot.UpdateOutcome.FAILED_PARSE.value)
                    write_cache.assert_not_called()
                    self.assertEqual(bot.load_events(), previous)
                    self.assertIsNone(bot._last_rc_success)
            finally:
                bot._last_rc_success = old_success
                bot._last_rc_attempt = old_attempt

    async def test_changed_class_parse_failure_keeps_previous_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = Path(directory) / "rc_schedule.json"
            previous = [{"id": "old", "title": "Old", "start_utc": "2026-11-28T10:00:00Z"}]
            cache.write_text(bot.json.dumps(previous), encoding="utf-8")
            old_success, old_attempt = bot._last_rc_success, bot._last_rc_attempt
            try:
                bot._last_rc_success = None
                bot._last_rc_attempt = None
                broken = (self.card("A", containers=(("29 Nov at 10:10am",),))
                          + self.card("B", containers=(("29 Nov at 11:15am",),)))
                broken = broken.replace('class="scheduled-race-card"',
                                        'class="scheduled-race-card-old"', 1)
                with patch.object(bot, "DB_POOL", None), \
                        patch.object(bot, "RC_CACHE_PATH", cache), \
                        patch.object(bot, "_write_cache_atomic", new=MagicMock()) as write_cache, \
                        patch.object(bot, "fetch_racecontrol_events",
                                     new=AsyncMock(side_effect=lambda: bot.parse_rc_html(
                                         broken, now=self.NOW))):
                    result = await bot.update_rc_cache(force=True, reason="http")
                    self.assertEqual(result.outcome, bot.UpdateOutcome.FAILED_PARSE.value)
                    write_cache.assert_not_called()
                    self.assertEqual(bot.load_events(), previous)
                    self.assertIsNone(bot._last_rc_success)
            finally:
                bot._last_rc_success = old_success
                bot._last_rc_attempt = old_attempt


class _AsyncValue:
    def __init__(self, value):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *_args):
        return False


class Stage5cTelegramLimitsTests(unittest.IsolatedAsyncioTestCase):
    """M-07: Telegram limits, strict-once, single query and proactive pacing."""

    NOW = datetime(2026, 12, 1, 11, tzinfo=timezone.utc)
    KEY = "2026-12-01"

    def digest_pool(self, *, lose_lease=False, admission=None, on_admission=None):
        """Fake DB for _persistent_digest up to the point of the Telegram call."""
        now = self.NOW
        job_row = {"kind": "weekly_digest", "run_at": now, "payload": {}}
        week_row = {"snapshot_id": None, "next_retry_at": None, "send_started_at": now}
        final_row = {"manual_hold": False, "next_retry_at": None, "send_completed_at": None}
        conn = SimpleNamespace(
            fetchrow=AsyncMock(side_effect=[job_row, week_row, final_row]),
            fetchval=AsyncMock(return_value=True),
            execute=AsyncMock(),
        )
        conn.transaction = lambda: _AsyncValue(conn)
        pool = SimpleNamespace(acquire=lambda: _AsyncValue(conn))

        lost_job = asyncio.Event()
        lost_recipient = asyncio.Event()
        if lose_lease:
            lost_recipient.set()
        leases = iter([lost_job, lost_recipient])
        renew = AsyncMock(return_value=True)
        finish = AsyncMock(return_value=0)

        def keep_lease(*_args, **_kwargs):
            return _AsyncValue(next(leases))

        with ExitStack() as stack:
            def p(name, *args, **kwargs):
                return stack.enter_context(patch.object(bot, name, *args, **kwargs))

            p("DB_POOL", pool)
            p("_shutting_down", False)
            p("_db_now", new=AsyncMock(return_value=now))
            p("_result_from_week", return_value=SimpleNamespace(snapshot=()))
            p("future_starts", return_value=[
                (now, {"title": "Race", "track": "Spa", "class": "A"})])
            p("_digest_rows", new=AsyncMock(return_value=[(42, True, "UTC", 0, "ru", 0)]))
            p("claim_job", new=AsyncMock(return_value=(True, "attempt")))
            p("_renew_job", new=AsyncMock(return_value=True))
            p("_renew_recipient", new=renew)
            p("_lock_week", new=AsyncMock())
            p("_owns_job", new=AsyncMock(return_value=True))
            p("_check_week", new=AsyncMock(return_value=True))
            p("claim_recipient", new=AsyncMock(return_value=True))
            p("set_recipient_status", new=AsyncMock())
            p("_close_processed_week", new=AsyncMock(return_value=False))
            p("_transition_job", new=AsyncMock())
            p("finish_recipient", new=finish)
            if on_admission is None:
                p("_weekly_send_admission", new=AsyncMock(return_value=admission))
            else:
                p("_weekly_send_admission", new=AsyncMock(side_effect=on_admission))
            p("_keep_lease", new=keep_lease)
            sleep = p("REAL_SLEEP", new=AsyncMock())
            send = p("send_weekly_payload", new=AsyncMock(return_value=("sent", None, None)))
            yield sleep, send, renew, finish

    async def test_message_limit_is_characters_not_bytes(self):
        text = "é" * 4096  # 8192 UTF-8 bytes but 4096 Telegram characters
        with patch.object(bot, "send_weekly_message", new=AsyncMock(return_value=("sent", None, None))) as message, \
                patch.object(bot, "send_weekly_document", new=AsyncMock()) as document:
            result = await bot.send_weekly_payload(1, text)
        self.assertEqual(result[0], "sent")
        message.assert_awaited_once_with(1, text)
        document.assert_not_awaited()

    async def test_long_payload_sends_one_full_document(self):
        text = "x" * 4097
        with patch.object(bot, "send_weekly_message", new=AsyncMock()) as message, \
                patch.object(bot, "send_weekly_document",
                             new=AsyncMock(return_value=("sent", None, None))) as document:
            result = await bot.send_weekly_payload(1, text, "ru")
        self.assertEqual(result[0], "sent")
        message.assert_not_awaited()
        document.assert_awaited_once_with(1, text, "ru")

        captured = []

        def make_file(data, filename):
            captured.append((data, filename))
            return SimpleNamespace(data=data, filename=filename)

        with patch.object(bot, "bot") as tg, \
                patch.object(bot, "BufferedInputFile", new=make_file):
            tg.send_document = AsyncMock(return_value=None)
            status, _, _ = await bot.send_weekly_document(1, text, "ru")
        self.assertEqual(status, "sent")
        tg.send_document.assert_awaited_once()
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0][0], text.encode("utf-8"))

    async def test_retry_after_is_single_attempt(self):
        error = bot.TelegramRetryAfter(method=None, message="slow down", retry_after=5)
        with patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock(side_effect=error)
            status, code, after = await bot.send_weekly_message(1, "hi")
            self.assertEqual((status, code, after), ("deferred", "retry_after", 5))
            tg.send_message.assert_awaited_once()

    async def test_uncertain_delivery_is_not_resent(self):
        error = bot.TelegramNetworkError(method=None, message="network")
        with patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock(side_effect=error)
            status, _, _ = await bot.send_weekly_message(1, "hi")
            self.assertEqual(status, "uncertain")
            tg.send_message.assert_awaited_once()

    def test_inline_id_stays_within_64_bytes_and_is_reversible(self):
        raw = "a" * 64
        long_id = "b" * 200
        unicode_id = "гонка-" * 20
        self.assertEqual(bot._inline_id(raw), raw)
        for value in (long_id, unicode_id):
            short = bot._inline_id(value)
            self.assertLessEqual(len(short.encode("utf-8")), 64)
            self.assertEqual(short, bot._inline_id(value))
        events = [{"id": raw}, {"id": long_id}]
        self.assertIn(bot._inline_id(long_id), [bot._inline_id(e["id"]) for e in events])

    async def test_admin_callback_data_within_64_bytes(self):
        with patch.object(bot, "DB_POOL", MagicMock()), \
                patch.object(bot, "ADMIN_CHAT_ID", "1"), \
                patch.object(bot, "_manual_offer", new=AsyncMock(
                    return_value=(bot.WEEKLY_MANUAL_START_AT, "snap"))), \
                patch.object(bot, "_make_confirm", new=AsyncMock(return_value=uuid.uuid4().hex)):
            keyboard = await bot._admin_keyboard(self.KEY, "pending")
        self.assertIsNotNone(keyboard)
        for row in keyboard.inline_keyboard:
            for button in row:
                self.assertLessEqual(len(button.callback_data.encode("utf-8")), 64)

    async def test_recipient_settings_read_with_one_query(self):
        row = {"chat_id": 42, "attempts": 0, "daily": 1, "tz": "UTC",
               "offset_minutes": 0, "lang": "ru"}
        conn = SimpleNamespace(fetch=AsyncMock(return_value=[row]))
        pool = SimpleNamespace(acquire=lambda: _AsyncValue(conn))
        with patch.object(bot, "DB_POOL", pool):
            rows = await bot._digest_rows(self.KEY)
        conn.fetch.assert_awaited_once()
        sql = conn.fetch.await_args.args[0]
        self.assertEqual(sql.count("SELECT"), 1)
        self.assertIn("JOIN subscribers", sql)
        self.assertEqual(rows, [(42, True, "UTC", 0, "ru", 0)])

    async def test_persistent_digest_paces_before_single_send(self):
        with patch.object(bot, "_mass_send_disabled", return_value=False):
            generator = self.digest_pool()
            sleep, send, renew, _finish = next(generator)
            try:
                await bot._persistent_digest(self.KEY, "job")
            finally:
                generator.close()
        send.assert_awaited_once()
        sleep.assert_awaited_once_with(bot.WEEKLY_SEND_PAUSE_SECONDS)

    async def test_lost_recipient_lease_blocks_telegram_call(self):
        with patch.object(bot, "_mass_send_disabled", return_value=False):
            generator = self.digest_pool(lose_lease=True)
            sleep, send, _renew, _finish = next(generator)
            try:
                await bot._persistent_digest(self.KEY, "job")
            finally:
                generator.close()
        send.assert_not_awaited()
        sleep.assert_not_awaited()

    async def test_dbless_digest_respects_shutting_down_guard(self):
        now = datetime(2026, 12, 1, 10, 31, tzinfo=timezone.utc)
        result = SimpleNamespace(snapshot=[{
            "id": "future", "title": "Race", "track": "Spa", "class": "A",
            "duration": "30 minutes", "start_utc": "2026-12-02T10:00:00Z", "sessions": [],
        }])
        subs = [(42, 1, 1, 1, 1, "UTC", 0, "ru")]

        class FixedClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return now

        with patch.object(bot, "DB_POOL", None), \
                patch.object(bot, "datetime", FixedClock), \
                patch.object(bot, "_mass_send_disabled", return_value=False), \
                patch.object(bot, "_shutting_down", True), \
                patch.object(bot, "_weekly_dispatch_week", None), \
                patch.object(bot, "verify_week_confirmation", return_value=True), \
                patch.object(bot, "alert_admin", new=AsyncMock()) as alert, \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=subs)) as subscribers, \
                patch.object(bot, "send_weekly_payload", new=AsyncMock()) as send:
            await bot.weekly_digest(result)
        # The flow must reach the recipient loop and the final guard, not die
        # earlier while parsing the confirmed snapshot.
        subscribers.assert_awaited_once()
        alert.assert_not_awaited()
        send.assert_not_awaited()

    async def test_stop_signal_during_final_sql_blocks_weekly_send(self):
        def on_admission(*_args, **_kwargs):
            bot._shutting_down = True
            return None

        with patch.object(bot, "_shutting_down", False):
            generator = self.digest_pool(on_admission=on_admission)
            _sleep, send, _renew, finish = next(generator)
            try:
                await bot._persistent_digest(self.KEY, "job")
            finally:
                generator.close()
        send.assert_not_awaited()
        finish.assert_awaited_once()
        self.assertEqual(finish.await_args.args[3], "deferred")

    async def test_ban_during_final_sql_blocks_weekly_send(self):
        def on_admission(*_args, **_kwargs):
            os.environ["DISABLE_AUTO_DIGEST"] = "1"
            return None

        with patch.dict(os.environ, {"DISABLE_AUTO_DIGEST": "0"}):
            generator = self.digest_pool(on_admission=on_admission)
            _sleep, send, _renew, _finish = next(generator)
            try:
                await bot._persistent_digest(self.KEY, "job")
            finally:
                generator.close()
        send.assert_not_awaited()

    async def test_stop_signal_during_last_broadcast_sql_blocks_send(self):
        subs = [(41,), (42,)]

        def check(chat_id):
            if chat_id == 41:
                bot._shutting_down = True
            return True

        with patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=subs)), \
                patch.object(bot, "is_subscribed", new=AsyncMock(side_effect=check)), \
                patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock()
            await bot._broadcast("hello", AsyncMock())
        tg.send_message.assert_not_awaited()

    async def test_ban_during_last_broadcast_sql_blocks_send(self):
        subs = [(41,), (42,)]

        def check(chat_id):
            if chat_id == 41:
                os.environ["DISABLE_AUTO_DIGEST"] = "1"
            return True

        with patch.dict(os.environ, {"DISABLE_AUTO_DIGEST": "0"}), \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=subs)), \
                patch.object(bot, "is_subscribed", new=AsyncMock(side_effect=check)), \
                patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock()
            await bot._broadcast("hello", AsyncMock())
        tg.send_message.assert_not_awaited()

    async def test_mass_send_enabled_mid_digest_blocks_telegram_call(self):
        generator = self.digest_pool(admission="mass_send_disabled")
        sleep, send, _renew, finish = next(generator)
        try:
            await bot._persistent_digest(self.KEY, "job")
        finally:
            generator.close()
        sleep.assert_awaited_once()
        send.assert_not_awaited()
        finish.assert_awaited_once()
        self.assertEqual(finish.await_args.args[3], "deferred")


class Stage5cStartupInterruptTests(unittest.IsolatedAsyncioTestCase):
    """Sol M-04: a stop signal interrupts startup and shutdown meets its deadline."""

    async def asyncSetUp(self):
        self._saved = {
            "shutting_down": bot._shutting_down,
            "deadline": bot._shutdown_deadline,
            "stop_event": bot._stop_event,
            "app_runner": bot._app_runner,
            "pool": bot.DB_POOL,
        }
        bot._shutting_down = False
        bot._shutdown_deadline = None
        bot._stop_event = None
        bot._app_runner = None
        bot.DB_POOL = None

    async def asyncTearDown(self):
        bot._shutting_down = self._saved["shutting_down"]
        bot._shutdown_deadline = self._saved["deadline"]
        bot._stop_event = self._saved["stop_event"]
        bot._app_runner = self._saved["app_runner"]
        bot.DB_POOL = self._saved["pool"]

    async def test_hung_schema_check_is_cancelled_by_stop_signal(self):
        handlers = []
        loop = SimpleNamespace(add_signal_handler=lambda sig, handler: handlers.append(handler))
        gate = asyncio.Event()
        started_stage = asyncio.Event()

        async def hung(*_args):
            started_stage.set()
            await gate.wait()

        with patch.object(bot, "validate_config"), \
                patch.object(bot, "DATA_DIR", MagicMock()), \
                patch.object(bot, "REAL_GET_RUNNING_LOOP", return_value=loop), \
                patch.object(bot, "init_db_with_retry", new=AsyncMock(side_effect=hung)), \
                patch.object(bot, "shutdown", new=AsyncMock()) as shutdown:
            task = asyncio.create_task(bot.main())
            try:
                await asyncio.wait_for(started_stage.wait(), 2)
                self.assertEqual(len(handlers), 2)
                started = time.monotonic()
                handlers[0]()
                await asyncio.wait_for(task, 2)
                elapsed = time.monotonic() - started
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            shutdown.assert_awaited_once()
        self.assertLess(elapsed, 1.0)
        self.assertTrue(bot._shutting_down)

    async def test_delayed_cancellation_keeps_startup_inside_budget(self):
        started = asyncio.Event()
        handlers = []
        loop = SimpleNamespace(add_signal_handler=lambda sig, handler: handlers.append(handler))

        async def hung(*_args):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                # Deliberately slow cancellation cleanup.
                await asyncio.sleep(0.3)

        with patch.object(bot, "validate_config"), \
                patch.object(bot, "DATA_DIR", MagicMock()), \
                patch.object(bot, "REAL_GET_RUNNING_LOOP", return_value=loop), \
                patch.object(bot, "SHUTDOWN_BUDGET_SECONDS", 0.05), \
                patch.object(bot, "init_db_with_retry", new=AsyncMock(side_effect=hung)), \
                patch.object(bot, "shutdown", new=AsyncMock()):
            task = asyncio.create_task(bot.main())
            try:
                await asyncio.wait_for(started.wait(), 2)
                begin = time.monotonic()
                handlers[0]()
                await asyncio.wait_for(task, 2)
                elapsed = time.monotonic() - begin
            finally:
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        # 50 ms budget + a small allowance for scheduler jitter. The old
        # wait_for(gather(...)) behaviour took 188-203 ms and fails this.
        self.assertLess(elapsed, 0.13)

    async def test_delayed_task_cancellation_stays_inside_budget(self):
        """A task whose cleanup is delayed must not push shutdown past the
        shared budget."""
        async def stubborn():
            try:
                await asyncio.Event().wait()
            finally:
                # Deliberately slow cancellation cleanup.
                await asyncio.sleep(0.3)

        task = asyncio.create_task(stubborn())
        await asyncio.sleep(0)
        bot._shutdown_deadline = time.monotonic() + 0.05
        with patch.object(bot, "scheduler", MagicMock()), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[task]), \
                patch.object(bot, "REAL_CURRENT_TASK", return_value=object()), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock()
            begin = time.monotonic()
            await bot.shutdown()
            elapsed = time.monotonic() - begin
        self.assertLess(elapsed, 0.13)

    async def test_active_webhook_finishes_before_shutdown_cancel(self):
        finished = []

        async def webhook():
            await asyncio.sleep(0.05)
            finished.append("webhook_done")

        task = asyncio.create_task(webhook())
        bot._app_runner = SimpleNamespace(cleanup=AsyncMock())
        with patch.object(bot, "scheduler", MagicMock()), \
                patch.object(bot, "SHUTDOWN_BUDGET_SECONDS", 1.0), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[task]), \
                patch.object(bot, "REAL_CURRENT_TASK", return_value=object()), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock()
            await bot.shutdown()
        self.assertEqual(finished, ["webhook_done"])
        self.assertTrue(task.done())
        self.assertFalse(task.cancelled())

    async def test_scheduler_shutdown_waits_for_task_grace(self):
        order = []
        worker = asyncio.create_task(self._cancel_recorder(order))
        await asyncio.sleep(0)
        scheduler = MagicMock()
        scheduler.pause.side_effect = lambda: order.append("pause")
        scheduler.shutdown.side_effect = lambda **kwargs: order.append("shutdown")
        bot._app_runner = SimpleNamespace(
            cleanup=AsyncMock(side_effect=lambda: order.append("http")))
        with patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "SHUTDOWN_BUDGET_SECONDS", 1.0), \
                patch.object(bot, "SHUTDOWN_GRACE_SECONDS", 0.05), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[worker]), \
                patch.object(bot, "REAL_CURRENT_TASK", return_value=object()), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock(side_effect=lambda: order.append("telegram"))
            await bot.shutdown()
        self.assertEqual(order, ["pause", "http", "task_cancel", "shutdown", "telegram"])

    @staticmethod
    async def _cancel_recorder(order):
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            order.append("task_cancel")
            raise

    async def test_deadline_covers_http_telegram_and_postgres(self):
        async def slow():
            await asyncio.sleep(5)

        async def quick_http():
            await asyncio.sleep(0.01)

        pool = SimpleNamespace(close=AsyncMock(side_effect=slow), terminate=MagicMock())
        bot.DB_POOL = pool
        bot._app_runner = SimpleNamespace(cleanup=AsyncMock(side_effect=quick_http))
        bot._shutdown_deadline = time.monotonic() + 0.2
        with patch.object(bot, "scheduler", MagicMock()), \
                patch.object(bot, "REAL_ALL_TASKS", return_value=[]), \
                patch.object(bot, "bot") as tg:
            tg.session.close = AsyncMock(side_effect=slow)
            started = time.monotonic()
            await bot.shutdown()
            elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.0)
        pool.terminate.assert_called_once_with()
        tg.session.close.assert_awaited_once()
        self.assertIsNone(bot.DB_POOL)


class Stage5cTelegramFailureTests(unittest.IsolatedAsyncioTestCase):
    """H-13: real aiogram exception classes must not become per-chat failures."""

    @staticmethod
    def _unauthorized():
        return bot.TelegramUnauthorizedError(method=None, message="Unauthorized")

    @staticmethod
    def _decode():
        return bot.ClientDecodeError("cannot decode", ValueError("bad json"), None)

    async def test_message_unauthorized_is_system_failure(self):
        with patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock(side_effect=self._unauthorized())
            result = await bot.send_weekly_message(1, "hi")
        self.assertEqual(result[:2], ("system", "unauthorized"))
        tg.send_message.assert_awaited_once()

    async def test_document_unauthorized_is_system_failure(self):
        with patch.object(bot, "bot") as tg:
            tg.send_document = AsyncMock(side_effect=self._unauthorized())
            result = await bot.send_weekly_document(1, "hi", "ru")
        self.assertEqual(result[:2], ("system", "unauthorized"))
        tg.send_document.assert_awaited_once()

    async def test_message_decode_error_is_uncertain(self):
        with patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock(side_effect=self._decode())
            result = await bot.send_weekly_message(1, "hi")
        self.assertEqual(result[:2], ("uncertain", "client_decode_error"))
        tg.send_message.assert_awaited_once()

    async def test_document_decode_error_is_uncertain(self):
        with patch.object(bot, "bot") as tg:
            tg.send_document = AsyncMock(side_effect=self._decode())
            result = await bot.send_weekly_document(1, "hi", "ru")
        self.assertEqual(result[:2], ("uncertain", "client_decode_error"))
        tg.send_document.assert_awaited_once()


class _ProcessExitTimeout(Exception):
    """Defect hit: the child process did not exit after the GO signal."""


class _WorkerFailure(Exception):
    """Infrastructure failure: import, READY, exit code or marker (not a defect)."""


class Stage5cEntryPointFinalizationTests(unittest.TestCase):
    """M-10: verify actual OS-process completion of the real entry point.

    A leftover task suppresses repeated CancelledError, which made
    asyncio.run() finalization wait unboundedly (M-04). The worker uses a
    READY/GO protocol with *separate* timeouts: READY proves import finished,
    then the parent times the real process exit (proc.wait), not just the
    return of _run_entry(). A separately measured baseline of interpreter
    completion is subtracted from that process-exit time.

    An import failure or a missing READY raises _WorkerFailure, so it can
    never be mistaken for the defect detection (_ProcessExitTimeout).
    """

    WORKER = Path(__file__).resolve().with_name("_m10_finalize_worker.py")
    READY_TIMEOUT = 60  # pinned venv import needs ~12 s
    EXIT_TIMEOUT = 5  # post-GO process completion only
    BUDGET_SECONDS = 0.05  # matches the worker's patched SHUTDOWN_BUDGET_SECONDS
    TOLERANCE = 0.15  # absorbs interpreter-exit noise; still catches a 300 ms delay
    _baseline_cache = None

    def _run_worker(self, mode, force_old=False, ready_timeout=None, exit_timeout=None):
        workdir = Path(tempfile.mkdtemp(prefix="m10_finalize_"))
        ready = workdir / "ready"
        go = workdir / "go"
        exit_file = workdir / "exit"
        env = os.environ.copy()
        env.update({
            "M10_FINALIZE_MODE": mode,
            "M10_FINALIZE_READY": str(ready),
            "M10_FINALIZE_GO": str(go),
            "M10_FINALIZE_EXIT": str(exit_file),
        })
        if force_old:
            env["M10_FORCE_OLD_ENTRY"] = "1"
        proc = subprocess.Popen(
            [sys.executable, str(self.WORKER)], env=env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        ready_limit = self.READY_TIMEOUT if ready_timeout is None else ready_timeout
        exit_limit = self.EXIT_TIMEOUT if exit_timeout is None else exit_timeout

        def kill():
            if proc.poll() is None:
                proc.kill()
            proc.wait()

        # Phase 1: readiness only. Dedicated timeout; import errors are not a
        # defect detection.
        ready_deadline = time.monotonic() + ready_limit
        while not ready.exists():
            code = proc.poll()
            if code is not None:
                kill()
                raise _WorkerFailure(
                    "worker exited before READY with code %s (import/startup failure)" % code)
            if time.monotonic() > ready_deadline:
                kill()
                raise _WorkerFailure(
                    "worker did not signal READY within %.1f s" % ready_limit)
            time.sleep(0.01)

        # Phase 2: from GO to actual OS-process exit (not _run_entry() return).
        go.write_text("go", encoding="utf-8")
        started = time.monotonic()
        try:
            proc.wait(timeout=exit_limit)
        except subprocess.TimeoutExpired:
            kill()
            raise _ProcessExitTimeout(
                "process did not exit after GO within %.1f s: unbounded finalization" % exit_limit)
        elapsed = time.monotonic() - started
        if proc.returncode != 0:
            raise _WorkerFailure("worker exited after GO with code %s" % proc.returncode)
        if not exit_file.exists():
            raise _WorkerFailure("worker did not write its EXIT marker")
        return proc, elapsed

    def _measure_interpreter_exit_baseline(self):
        """Measured once: GO -> exit for a worker that does no finalization."""
        if type(self)._baseline_cache is None:
            samples = []
            for _ in range(3):
                _, elapsed = self._run_worker("baseline")
                samples.append(elapsed)
            type(self)._baseline_cache = statistics.median(samples)
        return type(self)._baseline_cache

    def test_interpreter_exit_baseline(self):
        overhead = self._measure_interpreter_exit_baseline()
        self.assertGreater(overhead, 0.1)
        print("\ninterpreter exit baseline (GO -> process exit): %.3f s" % overhead)

    def test_entrypoint_process_exit_is_bounded(self):
        """The real OS process must exit within the budget plus tolerance,
        measured from GO and corrected by the measured interpreter baseline."""
        overhead = self._measure_interpreter_exit_baseline()
        samples = []
        for _ in range(3):
            _, elapsed = self._run_worker("finalize")
            samples.append(elapsed)
        process_elapsed = statistics.median(samples)
        net = max(0.0, process_elapsed - overhead)
        self.assertLess(
            net, self.BUDGET_SECONDS + self.TOLERANCE,
            "process exit after GO %.3f s minus baseline %.3f s = %.3f s exceeds "
            "budget %.2f s + tolerance %.2f s"
            % (process_elapsed, overhead, net,
               self.BUDGET_SECONDS, self.TOLERANCE),
        )
        print("\nprocess exit after GO: %.3f s, baseline %.3f s, net %.3f s "
              "(budget %.2f s, tolerance %.2f s)"
              % (process_elapsed, overhead, net,
                 self.BUDGET_SECONDS, self.TOLERANCE))

    def test_old_entrypoint_is_detected_by_this_test(self):
        """The old asyncio.run() entry point must be detected by a post-GO
        exit timeout, not by any readiness/import failure."""
        with self.assertRaises(_ProcessExitTimeout):
            self._run_worker("finalize-old", force_old=True, exit_timeout=10)

    def test_import_failure_is_not_defect_detection(self):
        """Neither an import failure nor a missing READY may satisfy the
        defect-specific assertion above."""
        for force_old in (False, True):
            with self.subTest(force_old=force_old):
                with self.assertRaises(_WorkerFailure):
                    self._run_worker("import-error", force_old=force_old,
                                     ready_timeout=2, exit_timeout=2)

    def test_ready_timeout_is_separate_from_exit_timeout(self):
        """A slow import must hit the READY timeout, never the exit timeout."""
        with self.assertRaises(_WorkerFailure):
            self._run_worker("finalize", ready_timeout=0.2, exit_timeout=2)

    def test_main_guard_executes_run_entry(self):
        """Execute the real __main__ guard with a sentinel. Source-string
        matching cannot prove which entry point the application actually
        uses."""
        source = Path(bot.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        guards = [
            node for node in tree.body
            if isinstance(node, ast.If)
            and isinstance(node.test, ast.Compare)
            and isinstance(node.test.left, ast.Name)
            and node.test.left.id == "__name__"
            and len(node.test.comparators) == 1
            and isinstance(node.test.comparators[0], ast.Constant)
            and node.test.comparators[0].value == "__main__"
        ]
        self.assertEqual(len(guards), 1, "expected exactly one __main__ guard")
        block = ast.Module(body=guards[0].body, type_ignores=[])
        ast.fix_missing_locations(block)
        code = compile(block, bot.__file__, "exec")
        fake_asyncio = SimpleNamespace(run=MagicMock())
        with patch.object(bot, "_run_entry", new=MagicMock()) as sentinel, \
                patch.object(bot, "asyncio", fake_asyncio):
            exec(code, bot.__dict__)
        sentinel.assert_called_once_with()
        fake_asyncio.run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
