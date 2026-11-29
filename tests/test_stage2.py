"""Stage 2 regression tests. No real Telegram, Supabase, Render or RaceControl access."""

import asyncio
import os
import re
import socket
import sys
import tempfile
import types
import unittest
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


_real_connect = socket.socket.connect


def _guarded_connect(self, address):
    host = address[0] if isinstance(address, tuple) and address else address
    if isinstance(host, str) and host not in ("127.0.0.1", "::1", "localhost"):
        raise AssertionError("external network is disabled in tests: %s" % host)
    return _real_connect(self, address)


socket.socket.connect = _guarded_connect


def now_utc():
    return datetime.now(timezone.utc)


TEST_TUE = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)  # вторник
TEST_NOW = TEST_TUE + timedelta(hours=10, minutes=31)
OLD_SIG = bot._canonical([("Beginner", "Series", "Spa")])
NEW_SIG = bot._canonical([("Advanced", "Series", "Spa")])


def fixed_clock(value):
    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return value
    return FixedDatetime


def event(index=0, *, start=None, category="Beginner", title="Series", track="Spa"):
    dt = start or (now_utc() + timedelta(hours=1))
    start_str = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "id": f"rc-test-{index}",
        "title": title,
        "series": "Daily Race",
        "track": track,
        "class": category,
        "duration": "30 minutes",
        "start_utc": start_str,
        "sessions": [{"name": "Race", "start_utc": start_str}],
    }


def parse_result(events):
    return bot.ParseResult(
        events=events,
        diagnostics={
            "cards_found": len(events) or 1,
            "cards_processed": len(events),
            "cards_with_badges": len(events) or 1,
            "cards_without_badges": 0,
            "cards_missing_fields": 0,
            "badges_seen": len(events),
            "badges_parsed": len(events),
            "badges_failed": 0,
        },
    )


def update_result(events, *, reason="digest", started=None, finished=None,
                  outcome=None):
    started = started or now_utc()
    finished = finished or started
    comp, times = bot.compute_signatures(events)
    return bot.UpdateResult(
        reason=reason,
        outcome=outcome or bot.UpdateOutcome.SUCCESS.value,
        count=len(events),
        started_at=started,
        finished_at=finished,
        _snapshot=tuple(events),
        composition_signature=comp,
        times_signature=times,
    )


def card_html(day, month, badges, *, category="Beginner", title="Series", track="Spa",
              duration="30 minutes", include_track=True, include_category=True,
              include_duration=True):
    tier = f'<span class="badge tier-badge">{category}</span>' if include_category else ""
    track_html = (
        f'<div class="race-header"><span>Track</span><span>{track}</span></div>'
        if include_track else ""
    )
    duration_html = (
        f'<div class="race-header"><span>Duration</span><span>{duration}</span></div>'
        if include_duration else ""
    )
    badges_html = "".join(f'<span class="badge">{b}</span>' for b in badges)
    return (
        '<div class="scheduled-race-card">'
        f'{tier}<h4>{title}</h4>'
        f'{duration_html}'
        f'{track_html}'
        f'<div class="marquee-content">{badges_html}</div>'
        '</div>'
    )


class BaseCase(unittest.IsolatedAsyncioTestCase):
    def save_control(self, week_key=None, signature=None, captured=None):
        now = now_utc()
        data = {
            "week_key": week_key or bot.week_key(now),
            "composition_signature": signature or OLD_SIG,
            "captured_at": (captured or now).isoformat(),
            "reason": "daily",
        }
        self.assertTrue(bot.save_week_control(data))
        return data

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.enterContext(patch.object(bot, "DATA_DIR", Path(self.tmp.name)))
        self.enterContext(patch.object(bot, "RC_CACHE_PATH", Path(self.tmp.name) / "rc_schedule.json"))
        self.enterContext(patch.object(bot, "WEEK_CONTROL_PATH", Path(self.tmp.name) / "week_control.json"))
        bot._last_rc_attempt = None
        bot._last_rc_success = None
        bot._last_rc_update = None
        bot._inflight_task = None
        bot._weekly_dispatch_week = None
        bot._weekly_alerted_week = None
        bot._week_control_error_week = None
        bot._blocked_control_weeks.clear()
        bot._daily_alerted_day = None

    def tearDown(self):
        self.tmp.cleanup()


# ---------------------------------------------------------------- signatures / H6
class SignatureTests(BaseCase):
    def test_composition_ignores_count_order_and_times(self):
        base = [event(0, category="Beginner"), event(1, category="Advanced")]
        comp1, times1 = bot.compute_signatures(base)
        reordered = [base[1], base[0]]
        comp2, _ = bot.compute_signatures(reordered)
        extra_time = [event(0, category="Beginner"), event(1, category="Advanced"),
                      event(2, category="Beginner")]
        comp3, _ = bot.compute_signatures(extra_time)
        changed_time = [event(0, category="Beginner", start=now_utc() + timedelta(hours=5)),
                        event(1, category="Advanced")]
        comp4, times4 = bot.compute_signatures(changed_time)
        self.assertEqual(comp1, comp2)
        self.assertEqual(comp1, comp3)
        self.assertEqual(comp1, comp4)
        self.assertNotEqual(times1, times4)

    def test_same_track_in_other_category_or_series_changes_signature(self):
        a = [event(0, category="Beginner", title="Series", track="Spa")]
        b = [event(0, category="Advanced", title="Series", track="Spa")]
        c = [event(0, category="Beginner", title="Other Series", track="Spa")]
        ca, _ = bot.compute_signatures(a)
        cb, _ = bot.compute_signatures(b)
        cc, _ = bot.compute_signatures(c)
        self.assertNotEqual(ca, cb)
        self.assertNotEqual(ca, cc)

    def test_times_signature_binds_time_to_event(self):
        a = [event(0, start=now_utc() + timedelta(hours=1)),
             event(1, start=now_utc() + timedelta(hours=2))]
        b = [event(0, start=now_utc() + timedelta(hours=2)),
             event(1, start=now_utc() + timedelta(hours=1))]
        _, ta = bot.compute_signatures(a)
        _, tb = bot.compute_signatures(b)
        self.assertNotEqual(ta, tb)

    def test_year_candidates(self):
        now = datetime(2027, 1, 2, 10, 0, tzinfo=timezone.utc)
        self.assertEqual(bot.resolve_badge_datetime(31, 12, 18, 0, now).year, 2026)
        now = datetime(2026, 12, 31, 10, 0, tzinfo=timezone.utc)
        self.assertEqual(bot.resolve_badge_datetime(1, 1, 10, 0, now).year, 2027)
        now = datetime(2026, 11, 29, 23, 0, tzinfo=timezone.utc)
        dt = bot.resolve_badge_datetime(29, 11, 10, 10, now)
        self.assertEqual(dt.year, 2026)
        self.assertLess(dt, now)

    def test_leap_year_and_invalid_dates(self):
        now = datetime(2028, 2, 28, 10, 0, tzinfo=timezone.utc)
        self.assertEqual(bot.resolve_badge_datetime(29, 2, 10, 0, now).date(),
                         datetime(2028, 2, 29).date())
        now = datetime(2027, 2, 28, 10, 0, tzinfo=timezone.utc)
        self.assertIsNone(bot.resolve_badge_datetime(29, 2, 10, 0, now))
        self.assertIsNone(bot.resolve_badge_datetime(30, 2, 10, 0, now))

    def test_past_start_is_kept(self):
        now = now_utc().replace(minute=0, second=0, microsecond=0)
        badge = now.strftime("%d %b") + " at 10:00am"
        parsed = bot.parse_rc_html(card_html(now.day, now.month, [badge]), now=now)
        self.assertEqual(len(parsed.events), 1)
        self.assertLess(bot.parse_dt(parsed.events[0]["start_utc"]), now + timedelta(hours=1))

    def test_one_bad_badge_among_thirty_is_partial_failure(self):
        now = now_utc()
        day = now.strftime("%d %b")
        badges = [f"{day} at 10:10am"] * 29 + ["broken badge"]
        with self.assertRaises(bot.ScheduleParseError):
            bot.parse_rc_html(card_html(now.day, now.month, badges), now=now)

    def test_missing_required_field_or_empty_html(self):
        now = now_utc()
        badge = now.strftime("%d %b") + " at 10:10am"
        with self.assertRaises(bot.ScheduleValidationError):
            bot.parse_rc_html(card_html(now.day, now.month, [badge], include_track=False), now=now)
        with self.assertRaises(bot.ScheduleParseError):
            bot.parse_rc_html("<html></html>", now=now)


# ---------------------------------------------------------------- update / single-flight
class UpdateTests(BaseCase):
    def fetch_mock(self, events):
        return AsyncMock(return_value=parse_result(events))

    async def test_single_flight_and_cancelled_waiter(self):
        gate = asyncio.Event()
        events = [event()]

        async def slow():
            await gate.wait()
            return parse_result(events)

        fetch = AsyncMock(side_effect=slow)
        with patch.object(bot, "fetch_racecontrol_events", new=fetch):
            first = asyncio.create_task(bot.update_rc_cache(force=True, reason="http"))
            await asyncio.sleep(0)
            waiter = asyncio.create_task(bot.update_rc_cache(force=True, reason="admin"))
            await asyncio.sleep(0)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            gate.set()
            result = await first
        self.assertTrue(result.ok)
        self.assertEqual(fetch.await_count, 1)
        self.assertIsNone(bot._inflight_task)

    async def test_throttle_and_force(self):
        events = [event()]
        with patch.object(bot, "fetch_racecontrol_events", new=self.fetch_mock(events)) as fetch:
            first = await bot.update_rc_cache(force=True, reason="admin")
            second = await bot.update_rc_cache(force=False, reason="daily")
            forced = await bot.update_rc_cache(force=True, reason="http")
        self.assertTrue(first.ok)
        self.assertEqual(second.outcome, bot.UpdateOutcome.SKIPPED_THROTTLE.value)
        self.assertTrue(forced.ok)
        self.assertEqual(fetch.await_count, 2)

    async def test_snapshot_is_isolated_between_consumers(self):
        events = [event()]
        result = update_result(events)
        a = result.snapshot
        b = result.snapshot
        a[0]["title"] = "mutated"
        self.assertEqual(b[0]["title"], "Series")
        self.assertEqual(result.snapshot[0]["title"], "Series")

    async def test_failed_write_keeps_cache_and_last_success(self):
        old_events = [event(9, title="Old")]
        (Path(self.tmp.name) / "rc_schedule.json").write_text(
            bot.json.dumps(old_events), encoding="utf-8")
        previous = update_result(old_events, reason="startup")
        bot._last_rc_success = previous
        with patch.object(bot, "fetch_racecontrol_events", new=self.fetch_mock([event()])), \
                patch.object(bot, "_write_cache_atomic",
                             new=MagicMock(side_effect=bot.ScheduleWriteError("disk"))):
            result = await bot.update_rc_cache(force=True, reason="http")
        self.assertEqual(result.outcome, bot.UpdateOutcome.FAILED_WRITE.value)
        self.assertIs(bot._last_rc_success, previous)
        self.assertEqual(bot.load_events()[0]["title"], "Old")

    async def test_fetch_parse_validation_outcomes(self):
        with patch.object(bot, "fetch_racecontrol_events", new=AsyncMock(side_effect=RuntimeError("net"))):
            r = await bot.update_rc_cache(force=True, reason="http")
        self.assertEqual(r.outcome, bot.UpdateOutcome.FAILED_FETCH.value)
        with patch.object(bot, "fetch_racecontrol_events",
                          new=AsyncMock(side_effect=bot.ScheduleParseError("partial"))):
            r = await bot.update_rc_cache(force=True, reason="http")
        self.assertEqual(r.outcome, bot.UpdateOutcome.FAILED_PARSE.value)
        bad = [event()]
        bad[0]["start_utc"] = "not-a-date"
        with patch.object(bot, "fetch_racecontrol_events", new=self.fetch_mock(bad)):
            r = await bot.update_rc_cache(force=True, reason="http")
        self.assertEqual(r.outcome, bot.UpdateOutcome.FAILED_VALIDATION.value)

    async def test_stats_distinguish_attempt_and_success(self):
        with patch.object(bot, "fetch_racecontrol_events", new=self.fetch_mock([event()])):
            success = await bot.update_rc_cache(force=True, reason="admin")
        with patch.object(bot, "fetch_racecontrol_events", new=AsyncMock(side_effect=RuntimeError("x"))):
            failed = await bot.update_rc_cache(force=True, reason="http")
        self.assertIs(bot._last_rc_success, success)
        self.assertIs(bot._last_rc_attempt, failed)
        self.assertEqual(success.reason, "admin")
        self.assertEqual(failed.outcome, bot.UpdateOutcome.FAILED_FETCH.value)


# ---------------------------------------------------------------- control signature
class ControlTests(BaseCase):
    def future_event(self, title="Series", category="Advanced"):
        return event(0, start=TEST_NOW + timedelta(hours=1), title=title, category=category)

    async def test_verify_requires_control_and_matching_week(self):
        started = TEST_TUE + timedelta(hours=10, minutes=26)
        result = update_result([self.future_event()], started=started, finished=TEST_NOW)
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)):
            self.assertFalse(bot.verify_week_confirmation(result))
            self.save_control(week_key="2026-11-24",
                              captured=datetime(2026, 11, 24, 9, tzinfo=timezone.utc))
            self.assertFalse(bot.verify_week_confirmation(result))
            self.save_control(week_key="2026-12-01", signature=result.composition_signature,
                              captured=TEST_TUE + timedelta(hours=9))
            self.assertFalse(bot.verify_week_confirmation(result))
            changed = update_result([self.future_event(title="Changed")],
                                    started=started, finished=TEST_NOW)
            self.assertTrue(bot.verify_week_confirmation(changed))

    async def test_load_before_10_25_is_not_confirmed(self):
        started = TEST_TUE + timedelta(hours=10, minutes=20)
        finished = TEST_TUE + timedelta(hours=10, minutes=30)
        result = update_result([self.future_event()], started=started, finished=finished)
        self.save_control(week_key="2026-12-01", captured=TEST_TUE + timedelta(hours=9))
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)):
            self.assertFalse(bot.verify_week_confirmation(result))

    async def test_control_not_overwritten_after_ten(self):
        self.save_control(week_key="2026-12-01", signature=OLD_SIG,
                          captured=TEST_TUE + timedelta(hours=9))
        late = update_result([self.future_event()], reason="admin",
                             finished=TEST_TUE + timedelta(hours=10, minutes=5))
        self.assertEqual(bot.maybe_capture_week_control(late), "saved")
        self.assertEqual(bot.load_week_control("2026-12-01")["composition_signature"], OLD_SIG)
        self.assertEqual(bot.load_week_control("2026-12-08")["composition_signature"], NEW_SIG)

    async def test_control_capture_failure_blocks_confirmation(self):
        self.save_control(week_key="2026-12-01", signature=OLD_SIG,
                          captured=TEST_TUE + timedelta(hours=9))
        result = update_result([self.future_event()], reason="daily",
                               finished=TEST_TUE + timedelta(hours=9, minutes=30))
        with patch.object(bot, "save_week_control", return_value=False):
            self.assertEqual(bot.maybe_capture_week_control(result), "error")
        self.assertIn("2026-12-01", bot._blocked_control_weeks)
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)):
            self.assertFalse(bot.verify_week_confirmation(result))
        # Блокировка снимается только после успешного сохранения достоверной подписи.
        self.assertEqual(bot.maybe_capture_week_control(result), "saved")
        self.assertNotIn("2026-12-01", bot._blocked_control_weeks)

    async def test_sunday_and_monday_capture_upcoming_tuesday(self):
        sunday = datetime(2026, 11, 29, 12, 0, tzinfo=timezone.utc)
        monday = datetime(2026, 11, 30, 9, 0, tzinfo=timezone.utc)
        first = update_result([self.future_event()], reason="daily", finished=sunday)
        second = update_result([self.future_event(title="Other")], reason="daily", finished=monday)
        self.assertEqual(bot.maybe_capture_week_control(first), "saved")
        self.assertEqual(bot.maybe_capture_week_control(second), "saved")
        control = bot.load_week_control("2026-12-01")
        self.assertEqual(control["week_key"], "2026-12-01")

    async def test_invalid_control_metadata(self):
        for key, signature, captured in [
            ("bad-key", OLD_SIG, "2026-12-01T09:00:00+00:00"),
            ("2026-12-01", "short", "2026-12-01T09:00:00+00:00"),
            ("2026-12-01", OLD_SIG, "not-a-date"),
        ]:
            with self.subTest(key=key):
                data = {"week_key": key, "composition_signature": signature,
                        "captured_at": captured, "reason": "daily"}
                Path(self.tmp.name, "week_control.json").write_text(
                    bot.json.dumps({"2026-12-01": data}), encoding="utf-8")
                self.assertIsNone(bot.load_week_control("2026-12-01"))

    async def test_corrupted_control_file(self):
        Path(self.tmp.name, "week_control.json").write_text("not json", encoding="utf-8")
        self.assertIsNone(bot.load_week_control())


# ---------------------------------------------------------------- weekly digest
class WeeklyTests(BaseCase):
    def confirmed_result(self, *, future=True):
        start = TEST_NOW + timedelta(hours=1) if future else TEST_NOW - timedelta(hours=1)
        result = update_result([event(0, start=start, category="Advanced")],
                               started=TEST_TUE + timedelta(hours=10, minutes=26),
                               finished=TEST_NOW)
        self.save_control(week_key="2026-12-01", signature=OLD_SIG,
                          captured=TEST_TUE + timedelta(hours=9))
        return result

    async def test_unconfirmed_result_cannot_be_sent(self):
        result = update_result([event(0, start=TEST_NOW + timedelta(hours=1))],
                               started=TEST_TUE + timedelta(hours=10, minutes=20),
                               finished=TEST_NOW)
        sent = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot.bot, "send_message", sent):
            await bot.weekly_digest(result)
        sent.assert_not_awaited()

    async def test_confirmed_digest_sends_once(self):
        result = self.confirmed_result()
        rows = [(1, 1, 1, 1, 1, "UTC", 0, "ru"),
                (2, 1, 1, 1, 1, "UTC", 0, "ru")]
        sent = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=rows)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot.weekly_digest(result)
            await bot.weekly_digest(result)
        self.assertEqual(sent.await_count, 2)  # два получателя, одна рассылка

    async def test_parallel_digest_has_single_reservation(self):
        result = self.confirmed_result()
        rows = [(1, 1, 1, 1, 1, "UTC", 0, "ru"),
                (2, 1, 1, 1, 1, "UTC", 0, "ru")]
        real_sleep = asyncio.sleep

        async def delayed_subs(*args, **kwargs):
            await real_sleep(0.01)
            return rows

        sent = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "all_subscribers", new=AsyncMock(side_effect=delayed_subs)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await asyncio.gather(bot.weekly_digest(result), bot.weekly_digest(result))
        self.assertEqual(sent.await_count, 2)

    async def test_no_send_before_10_30(self):
        result = self.confirmed_result()
        sent = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_TUE + timedelta(hours=10, minutes=29))), \
                patch.object(bot.bot, "send_message", sent):
            await bot.weekly_digest(result)
        sent.assert_not_awaited()

    async def test_empty_snapshot_never_sends(self):
        result = self.confirmed_result(future=False)
        sent = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot.bot, "send_message", sent):
            await bot.weekly_digest(result)
        sent.assert_not_awaited()
        self.assertFalse(any("weekly_empty" in str(c) for c in sent.await_args_list))

    async def test_start_before_10_25_finished_after_is_not_confirmed(self):
        result = update_result([event(0, start=TEST_NOW + timedelta(hours=1), category="Advanced")],
                               started=TEST_TUE + timedelta(hours=10, minutes=20),
                               finished=TEST_TUE + timedelta(hours=10, minutes=30))
        self.save_control(week_key="2026-12-01", signature=OLD_SIG,
                          captured=TEST_TUE + timedelta(hours=9))
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)):
            self.assertFalse(bot.verify_week_confirmation(result))

    async def test_finished_after_window_is_not_confirmed(self):
        late = TEST_TUE + timedelta(hours=16, minutes=30)
        result = update_result([event(0, start=TEST_NOW + timedelta(hours=1), category="Advanced")],
                               started=TEST_TUE + timedelta(hours=16, minutes=20),
                               finished=late)
        self.save_control(week_key="2026-12-01", signature=OLD_SIG,
                          captured=TEST_TUE + timedelta(hours=9))
        with patch.object(bot, "datetime", fixed_clock(late)):
            self.assertFalse(bot.verify_week_confirmation(result))

    async def test_changed_composition_without_future_starts_retries(self):
        result = self.confirmed_result(future=False)
        scheduler = MagicMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "update_rc_cache", new=AsyncMock(return_value=result)), \
                patch.object(bot, "scheduler", scheduler):
            await bot.weekly_cycle(attempt=1)
        jobs = [c for c in scheduler.add_job.call_args_list if c.args[0] is bot.weekly_cycle]
        self.assertEqual(len(jobs), 1)

    async def test_weekly_cycle_retries_and_does_not_start_new_chain(self):
        result = update_result([event(0, start=TEST_NOW + timedelta(hours=1), category="Advanced")],
                               started=TEST_NOW - timedelta(minutes=1), finished=TEST_NOW)
        self.save_control(week_key="2026-12-01", signature=result.composition_signature,
                          captured=TEST_TUE + timedelta(hours=9))
        scheduler = MagicMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "update_rc_cache", new=AsyncMock(return_value=result)), \
                patch.object(bot, "scheduler", scheduler):
            await bot.weekly_cycle(attempt=1)
        jobs = [c for c in scheduler.add_job.call_args_list if c.args[0] is bot.weekly_cycle]
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0].kwargs["kwargs"], {"attempt": 2})

    async def test_window_end_alert_once_and_no_new_attempts(self):
        late = TEST_TUE + timedelta(hours=16, minutes=30)
        result = update_result([event(0, start=TEST_NOW + timedelta(hours=1))], started=late)
        scheduler = MagicMock()
        alert = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(late)), \
                patch.object(bot, "update_rc_cache", new=AsyncMock(return_value=result)), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "alert_admin", new=alert):
            await bot.weekly_cycle(attempt=10)
            await bot.weekly_cycle(attempt=11)
        scheduler.add_job.assert_not_called()
        alert.assert_awaited_once()

    async def test_no_repeat_after_partial_send(self):
        from aiogram.exceptions import TelegramForbiddenError
        result = self.confirmed_result()
        rows = [(1, 1, 1, 1, 1, "UTC", 0, "ru"),
                (2, 1, 1, 1, 1, "UTC", 0, "ru")]

        def effect(chat_id, text):
            if chat_id == 1:
                raise TelegramForbiddenError(method=None, message="blocked")
            return None

        sent = AsyncMock(side_effect=effect)
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=rows)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot, "unsubscribe", new=AsyncMock()), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot.weekly_digest(result)
            await bot.weekly_digest(result)
        self.assertEqual(sent.await_count, 2)


# ---------------------------------------------------------------- user commands
class UserCommandTests(BaseCase):
    def msg(self):
        m = MagicMock()
        m.chat.id = 1
        m.text = ""
        m.answer = AsyncMock()
        return m

    async def test_next_four_states_exact(self):
        header = bot.tr("next", "ru")
        cases = [
            ([], bot.tr("no_events", "ru")),
            ([event(0)], None),  # обычный список
            ([event(0, start=now_utc() - timedelta(hours=1))],
             header + "\n\n" + bot.tr("all_started", "ru")),
            ([event(0, start=now_utc() - timedelta(days=1))],
             header + "\n\n" + bot.tr("stale_cache", "ru")),
        ]
        for events, expected in cases:
            with self.subTest(events=events):
                msg = self.msg()
                with patch.object(bot, "load_events", return_value=events), \
                        patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                        patch.object(bot, "get_tz", new=AsyncMock(return_value="UTC")), \
                        patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)):
                    await bot.cmd_next(msg)
                if expected is not None:
                    self.assertEqual(msg.answer.await_args.args[0], expected)
                else:
                    self.assertIn(header, msg.answer.await_args.args[0])

    async def test_utc_day_semantics_for_yesterday_cache(self):
        yesterday = (now_utc() - timedelta(days=1)).replace(hour=23, minute=0)
        msg = self.msg()
        with patch.object(bot, "load_events", return_value=[event(0, start=yesterday)]), \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "get_tz", new=AsyncMock(return_value="Europe/Kyiv")), \
                patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)):
            await bot.cmd_next(msg)
        self.assertEqual(msg.answer.await_args.args[0],
                         bot.tr("next", "ru") + "\n\n" + bot.tr("stale_cache", "ru"))

    async def test_commands_do_not_trigger_update(self):
        past = [event(0, start=now_utc() - timedelta(hours=2))]
        updater = AsyncMock()
        with patch.object(bot, "load_events", return_value=past), \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "get_tz", new=AsyncMock(return_value="UTC")), \
                patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)), \
                patch.object(bot, "update_rc_cache", new=updater):
            await bot.cmd_next(self.msg())
            await bot.cmd_schedule(self.msg())
        updater.assert_not_awaited()

    async def test_schedule_all_past_without_times(self):
        past = [event(0, start=now_utc() - timedelta(hours=2), title="Series", track="Spa")]
        msg = self.msg()
        loader = MagicMock(return_value=past)
        with patch.object(bot, "load_events", loader), \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "get_tz", new=AsyncMock(return_value="UTC")), \
                patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)):
            await bot.cmd_schedule(msg)
        text = msg.answer.await_args.args[0]
        self.assertIn("Series — Spa", text)
        self.assertIn("30 мин", text)
        self.assertNotIn("⏰", text)
        self.assertEqual(loader.call_count, 1)

    async def test_future_next_day_is_normal_list(self):
        tomorrow = now_utc() + timedelta(days=1)
        msg = self.msg()
        with patch.object(bot, "load_events", return_value=[event(0, start=tomorrow)]), \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "get_tz", new=AsyncMock(return_value="UTC")), \
                patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)):
            await bot.cmd_next(msg)
        self.assertIn(bot.tr("next", "ru"), msg.answer.await_args.args[0])
        self.assertNotIn(bot.tr("all_started", "ru"), msg.answer.await_args.args[0])

    async def test_exact_localized_messages_all_languages(self):
        self.assertEqual(
            bot.tr("all_started", "ru"),
            "🕒 Все запланированные старты на сегодня уже состоялись.\n\n"
            "Ожидается публикация нового времени стартов на RaceControl.gg.\n\n"
            "🔄 Расписание обновится автоматически.",
        )
        self.assertEqual(
            bot.tr("all_started", "uk"),
            "🕒 Усі заплановані старти на сьогодні вже відбулися.\n\n"
            "Очікується публікація нового часу стартів на RaceControl.gg.\n\n"
            "🔄 Розклад оновиться автоматично.",
        )
        self.assertEqual(
            bot.tr("all_started", "en"),
            "🕒 All scheduled races for today have already started.\n\n"
            "Waiting for new race start times to be published on RaceControl.gg.\n\n"
            "🔄 The schedule will update automatically.",
        )
        self.assertEqual(
            bot.tr("stale_cache", "ru"),
            "🕒 Актуальное время стартов пока недоступно.\n\n🔄 Расписание обновится автоматически.",
        )
        self.assertEqual(
            bot.tr("stale_cache", "uk"),
            "🕒 Актуальний час стартів поки недоступний.\n\n🔄 Розклад оновиться автоматично.",
        )
        self.assertEqual(
            bot.tr("stale_cache", "en"),
            "🕒 Current race start times are not available yet.\n\n🔄 The schedule will update automatically.",
        )


# ---------------------------------------------------------------- ICS / HTTP / config
class MiscTests(BaseCase):
    def test_duration_minutes(self):
        cases = {
            "1h 13 minutes": 73,
            "44 minutes": 44,
            "1 hour 30 minutes": 90,
            "": 30,
            "garbage": 30,
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(bot.parse_duration_minutes(value), expected)

    async def test_http_contract_uses_result_count(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer

        bot._last_refresh_monotonic = None
        bot._refresh_in_progress = False
        with patch.object(bot, "REFRESH_SECRET", "s3cret"), \
                patch.object(bot, "update_rc_cache",
                             new=AsyncMock(return_value=bot.UpdateResult(
                                 "http", "success", 7, now_utc(), now_utc()))):
            app = web.Application()
            app.router.add_post("/refresh", bot.refresh_endpoint)
            client = TestClient(TestServer(app))
            await client.start_server()
            try:
                resp = await client.post("/refresh", headers={"X-Refresh-Token": "s3cret"})
                self.assertEqual(resp.status, 200)
                self.assertEqual((await resp.json())["updated"], 7)
                second = await client.post("/refresh", headers={"X-Refresh-Token": "s3cret"})
                self.assertEqual(second.status, 429)
                self.assertIn("Retry-After", second.headers)
                self.assertEqual((await client.get("/refresh")).status, 405)
            finally:
                await client.close()

    async def test_main_registers_stage2_schedule(self):
        class _Event:
            async def wait(self):
                return None

        fake_asyncio = types.SimpleNamespace(
            create_task=asyncio.create_task, Event=_Event, sleep=asyncio.sleep,
            timeout=asyncio.timeout)
        handler = MagicMock()
        runner = MagicMock()
        runner.setup = AsyncMock()
        site = MagicMock()
        site.start = AsyncMock()
        scheduler = MagicMock()
        with patch.object(bot, "validate_config"), \
                patch.object(bot, "init_db", new=AsyncMock()), \
                patch.object(bot.bot, "delete_my_commands", new=AsyncMock()), \
                patch.object(bot.bot, "set_my_commands", new=AsyncMock()), \
                patch.object(bot.bot, "set_webhook", new=AsyncMock()), \
                patch.object(bot, "update_rc_cache", new=AsyncMock()), \
                patch.object(bot, "SimpleRequestHandler", return_value=handler), \
                patch.object(bot, "setup_application"), \
                patch.object(bot.web, "AppRunner", return_value=runner), \
                patch.object(bot.web, "TCPSite", return_value=site), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "asyncio", fake_asyncio):
            await bot.main()
        calls = scheduler.add_job.call_args_list
        self.assertTrue(any(c.args[1] == "cron" and c.kwargs == {"hour": 0, "minute": 25}
                            for c in calls if len(c.args) > 1))
        self.assertTrue(any(c.args[0] is bot.weekly_cycle for c in calls))
        self.assertFalse(any(c.args[0] is bot.weekly_digest for c in calls))


# ---------------------------------------------------------------- parser validation
class ParserValidationTests(BaseCase):
    def test_invalid_hours_minutes_and_extra_characters(self):
        now = now_utc().replace(hour=0, minute=0, second=0, microsecond=0)
        day = now.strftime("%d %b")
        for badge in ["00:30am", "13:30am", "10:60am", f"{day} at 10:10am extra"]:
            with self.subTest(badge=badge):
                text = badge if " at " in badge else f"{day} at {badge}"
                with self.assertRaises(bot.ScheduleParseError):
                    bot.parse_rc_html(card_html(now.day, now.month, [text]), now=now)

    def test_missing_duration_vs_empty_duration(self):
        now = now_utc()
        badge = now.strftime("%d %b") + " at 10:10am"
        with self.assertRaises(bot.ScheduleValidationError):
            bot.parse_rc_html(card_html(now.day, now.month, [badge], include_duration=False), now=now)
        parsed = bot.parse_rc_html(card_html(now.day, now.month, [badge], duration=""), now=now)
        self.assertEqual(parsed.events[0]["duration"], "")

    def test_id_collision_is_disambiguated(self):
        now = now_utc()
        badge = now.strftime("%d %b") + " at 10:10am"
        html = (
            card_html(now.day, now.month, [badge], category="Beginner", title="Series", track="Spa")
            + card_html(now.day, now.month, [badge], category="Advanced", title="Series", track="Spa")
        )
        parsed = bot.parse_rc_html(html, now=now)
        ids = [e["id"] for e in parsed.events]
        self.assertEqual(len(ids), 2)
        self.assertEqual(len(set(ids)), 2)
        self.assertIn("beginner", ids[0])
        self.assertIn("advanced", ids[1])

    async def test_ics_dtend_for_combined_duration(self):
        start = now_utc() + timedelta(hours=1)
        e = event(0, start=start)
        e["duration"] = "1h 13 minutes"
        msg = MagicMock()
        msg.answer_document = AsyncMock()
        captured = {}

        def capture(content, **kwargs):
            captured["content"] = content
            return "file"

        with patch.object(bot, "load_events", return_value=[e]), \
                patch.object(bot, "BufferedInputFile", side_effect=capture):
            await bot.cmd_export(msg)
        text = captured["content"].decode("utf-8")
        dtstart = re.search(r"DTSTART:(\d{8}T\d{6}Z)", text).group(1)
        dtend = re.search(r"DTEND:(\d{8}T\d{6}Z)", text).group(1)
        a = datetime.strptime(dtstart, "%Y%m%dT%H%M%SZ")
        b = datetime.strptime(dtend, "%Y%m%dT%H%M%SZ")
        self.assertEqual(int((b - a).total_seconds() // 60), 73)


# ---------------------------------------------------------------- update edge cases
class UpdateEdgeTests(BaseCase):
    async def test_skipped_throttle_is_not_failed_fetch(self):
        with patch.object(bot, "fetch_racecontrol_events",
                          new=AsyncMock(return_value=parse_result([event()]))):
            first = await bot.update_rc_cache(force=True, reason="admin")
            skipped = await bot.update_rc_cache(force=False, reason="daily")
        self.assertEqual(skipped.outcome, bot.UpdateOutcome.SKIPPED_THROTTLE.value)
        self.assertIs(bot._last_rc_attempt, skipped)
        self.assertIs(bot._last_rc_success, first)
        self.assertIsNone(skipped.error)

    async def test_cancelled_first_caller_is_not_recorded_as_fetch_error(self):
        gate = asyncio.Event()

        async def slow():
            await gate.wait()
            return parse_result([event()])

        with patch.object(bot, "fetch_racecontrol_events", new=AsyncMock(side_effect=slow)):
            task = asyncio.create_task(bot.update_rc_cache(force=True, reason="http"))
            await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            gate.set()
        self.assertIsNone(bot._last_rc_attempt)
        self.assertIsNone(bot._last_rc_success)

    async def test_cancelled_second_waiter_keeps_shared_update(self):
        gate = asyncio.Event()

        async def slow():
            await gate.wait()
            return parse_result([event()])

        with patch.object(bot, "fetch_racecontrol_events", new=AsyncMock(side_effect=slow)):
            first = asyncio.create_task(bot.update_rc_cache(force=True, reason="http"))
            await asyncio.sleep(0)
            waiter = asyncio.create_task(bot.update_rc_cache(force=True, reason="admin"))
            await asyncio.sleep(0)
            waiter.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await waiter
            gate.set()
            result = await first
        self.assertTrue(result.ok)
        self.assertIsNone(bot._inflight_task)


# ---------------------------------------------------------------- voluntary subscription
class ConsentConn:
    def __init__(self):
        self.calls = []
        self.events = []

    async def execute(self, query, *args):
        self.calls.append((" ".join(query.split()), args))

    async def fetchrow(self, query, *args):
        return None

    async def fetch(self, query, *args):
        self.calls.append((" ".join(query.split()), args))
        return []

    def transaction(self):
        self.events.append("tx_open")

        class Tx:
            async def __aenter__(self_inner):
                self.events.append("tx_enter")

            async def __aexit__(self_inner, *exc):
                self.events.append("tx_exit")
                return False

        return Tx()


class SubscriptionConsentTests(BaseCase):
    def pool(self, conn):
        class Acquire:
            async def __aenter__(self):
                return conn

            async def __aexit__(self, *exc):
                return False

        class Pool:
            def acquire(self):
                return Acquire()

        return Pool()

    async def run_with_conn(self, conn, func, *args):
        old = bot.DB_POOL
        bot.DB_POOL = self.pool(conn)
        try:
            return await func(*args)
        finally:
            bot.DB_POOL = old

    async def test_new_user_is_not_subscribed(self):
        conn = ConsentConn()
        await self.run_with_conn(conn, bot.ensure_subscriber, 42)
        sql = conn.calls[0][0]
        self.assertIn("daily) VALUES ($1, 0)", sql)
        self.assertNotIn("daily=1", sql)

    async def test_settings_do_not_change_subscription(self):
        for func, args in [
            (bot.set_lang, (42, "ru")),
            (bot.set_tz, (42, "Europe/Kyiv", 0)),
            (bot.set_feedback_mode, (42, True)),
        ]:
            with self.subTest(func=func.__name__):
                with patch.object(bot, "ensure_subscriber", new=AsyncMock()) as ensure, \
                        patch.object(bot, "subscribe", new=AsyncMock()) as subscribe:
                    conn = ConsentConn()
                    await self.run_with_conn(conn, func, *args)
                ensure.assert_awaited_once_with(42)
                subscribe.assert_not_awaited()
                self.assertFalse(any("daily=1" in call[0] for call in conn.calls))

    async def test_explicit_subscribe_and_unsubscribe(self):
        conn = ConsentConn()
        await self.run_with_conn(conn, bot.subscribe, 42)
        sql = "\n".join(c[0] for c in conn.calls)
        self.assertIn("daily) VALUES ($1, 1)", sql)
        self.assertIn("UPDATE subscribers SET daily=1", sql)
        self.assertEqual(conn.events, ["tx_open", "tx_enter", "tx_exit"])

        conn2 = ConsentConn()
        with patch.object(bot, "subscribe", new=AsyncMock()) as subscribe:
            await self.run_with_conn(conn2, bot.unsubscribe, 43)
        subscribe.assert_not_awaited()
        self.assertIn("daily=0", conn2.calls[0][0])

    async def test_feedback_does_not_subscribe(self):
        with patch.object(bot, "get_feedback_mode", new=AsyncMock(return_value=True)), \
                patch.object(bot, "set_feedback_mode", new=AsyncMock()) as mode, \
                patch.object(bot, "subscribe", new=AsyncMock()) as subscribe, \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot.bot, "send_message", new=AsyncMock()):
            msg = MagicMock()
            msg.chat.id = 42
            msg.answer = AsyncMock()
            await bot.handle_text(msg)
        mode.assert_awaited_once_with(42, False)
        subscribe.assert_not_awaited()

    async def test_user_commands_do_not_subscribe(self):
        past = [event(0, start=now_utc() - timedelta(hours=1))]
        with patch.object(bot, "load_events", return_value=past), \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "get_tz", new=AsyncMock(return_value="UTC")), \
                patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)), \
                patch.object(bot, "subscribe", new=AsyncMock()) as subscribe:
            await bot.cmd_next(MagicMock(chat=types.SimpleNamespace(id=42), answer=AsyncMock()))
            await bot.cmd_schedule(MagicMock(chat=types.SimpleNamespace(id=42), answer=AsyncMock()))
        subscribe.assert_not_awaited()

    async def test_mass_mailings_use_only_daily_filter(self):
        weekly_subs = AsyncMock(return_value=[])
        result = self.confirmed_result()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "verify_week_confirmation", return_value=True), \
                patch.object(bot, "all_subscribers", new=weekly_subs):
            await bot.weekly_digest(result)
        weekly_subs.assert_awaited_once_with(only_daily=True)

        broadcast_subs = AsyncMock(return_value=[])
        msg = MagicMock()
        msg.chat.id = 1
        msg.text = "/broadcast hello"
        msg.answer = AsyncMock()
        with patch.object(bot, "all_subscribers", new=broadcast_subs), \
                patch.object(bot.bot, "send_message", new=AsyncMock()):
            await bot.cmd_broadcast(msg)
        broadcast_subs.assert_awaited_once_with(only_daily=True)

    def confirmed_result(self):
        result = update_result([event(0, start=TEST_NOW + timedelta(hours=1), category="Advanced")],
                               started=TEST_TUE + timedelta(hours=10, minutes=26),
                               finished=TEST_NOW)
        return result


# ---------------------------------------------------------------- final review fixes
class FinalReviewTests(BaseCase):
    def confirmed_result(self):
        result = update_result(
            [event(0, start=TEST_NOW + timedelta(hours=1), category="Advanced")],
            started=TEST_TUE + timedelta(hours=10, minutes=26),
            finished=TEST_NOW,
        )
        self.save_control(week_key="2026-12-01", signature=OLD_SIG,
                          captured=TEST_TUE + timedelta(hours=9))
        return result

    async def test_db_error_before_send_schedules_weekly_retry(self):
        result = self.confirmed_result()
        scheduler = MagicMock()
        sent = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "all_subscribers",
                             new=AsyncMock(side_effect=RuntimeError("db down"))), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot.bot, "send_message", sent):
            await bot.weekly_digest(result, attempt=1)
        sent.assert_not_awaited()
        jobs = [c for c in scheduler.add_job.call_args_list if c.args[0] is bot.weekly_cycle]
        self.assertEqual(len(jobs), 1)
        self.assertEqual(jobs[0].kwargs["kwargs"], {"attempt": 2})

    async def test_success_after_db_recovery(self):
        result = self.confirmed_result()
        rows = [(1, 1, 1, 1, 1, "UTC", 0, "ru")]
        scheduler = MagicMock()
        sent = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "all_subscribers",
                             new=AsyncMock(side_effect=[RuntimeError("db down"), rows])), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "update_rc_cache", new=AsyncMock(return_value=result)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot.weekly_digest(result, attempt=1)
            await bot.weekly_cycle(attempt=2)
        self.assertEqual(sent.await_count, 1)

    async def test_db_error_on_deferred_digest_does_not_reserve_cycle(self):
        result = self.confirmed_result()
        scheduler = MagicMock()
        alert = AsyncMock()
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)), \
                patch.object(bot, "all_subscribers",
                             new=AsyncMock(side_effect=RuntimeError("db down"))), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "alert_admin", new=alert):
            await bot.weekly_digest(result, attempt=3)
        self.assertIsNone(bot._weekly_dispatch_week)
        alert.assert_not_awaited()
        jobs = [c for c in scheduler.add_job.call_args_list if c.args[0] is bot.weekly_cycle]
        self.assertEqual(len(jobs), 1)

    async def test_subscribers_loaded_after_window_sends_nothing(self):
        result = self.confirmed_result()
        holder = {"now": TEST_NOW}
        real_sleep = asyncio.sleep

        class MovingClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return holder["now"]

        async def slow_subs(*args, **kwargs):
            await real_sleep(0.01)
            holder["now"] = TEST_TUE + timedelta(hours=16, minutes=30)
            return [(1, 1, 1, 1, 1, "UTC", 0, "ru")]

        sent = AsyncMock()
        scheduler = MagicMock()
        alert = AsyncMock()
        with patch.object(bot, "datetime", MovingClock), \
                patch.object(bot, "all_subscribers", new=AsyncMock(side_effect=slow_subs)), \
                patch.object(bot, "scheduler", scheduler), \
                patch.object(bot, "alert_admin", new=alert), \
                patch.object(bot.bot, "send_message", sent):
            await bot.weekly_digest(result, attempt=2)
        sent.assert_not_awaited()
        self.assertIsNone(bot._weekly_dispatch_week)
        alert.assert_awaited_once()
        scheduler.add_job.assert_not_called()

    async def test_finished_at_in_future_is_rejected(self):
        result = update_result(
            [event(0, start=TEST_NOW + timedelta(hours=1), category="Advanced")],
            started=TEST_NOW,
            finished=TEST_NOW + timedelta(minutes=5),
        )
        self.save_control(week_key="2026-12-01", signature=OLD_SIG,
                          captured=TEST_TUE + timedelta(hours=9))
        with patch.object(bot, "datetime", fixed_clock(TEST_NOW)):
            self.assertFalse(bot.verify_week_confirmation(result))

    def test_exact_duplicate_badges_are_merged(self):
        now = now_utc()
        badge = now.strftime("%d %b") + " at 10:10am"
        parsed = bot.parse_rc_html(card_html(now.day, now.month, [badge, badge]), now=now)
        self.assertEqual(len(parsed.events), 1)
        self.assertEqual(parsed.diagnostics["duplicate_badges"], 1)
        self.assertEqual(parsed.diagnostics["badges_parsed"] + parsed.diagnostics["duplicate_badges"],
                         parsed.diagnostics["badges_seen"])

    def test_same_original_id_different_events_are_disambiguated_deterministically(self):
        now = now_utc()
        badge = now.strftime("%d %b") + " at 10:10am"
        html = (
            card_html(now.day, now.month, [badge], category="Beginner", title="Series", track="Spa")
            + card_html(now.day, now.month, [badge], category="Advanced", title="Series", track="Spa")
        )
        first = [e["id"] for e in bot.parse_rc_html(html, now=now).events]
        second = [e["id"] for e in bot.parse_rc_html(html, now=now).events]
        self.assertEqual(first, second)
        self.assertEqual(len(set(first)), 2)


if __name__ == "__main__":
    unittest.main()
