"""Целевые тесты единого формата расписания (/schedule и еженедельная рассылка)."""
import unittest
import uuid
from contextlib import ExitStack, asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import bot


NOW = datetime(2026, 12, 1, 11, 0, tzinfo=timezone.utc)  # вторник, внутри окна рассылки
KEY = "2026-12-01"


class FixedClock(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW if tz is None else NOW.astimezone(tz)


def event(title, track, category, start, duration="30 minutes"):
    return {
        "id": f"{title}-{start.isoformat()}",
        "title": title,
        "track": track,
        "class": category,
        "duration": duration,
        "start_utc": start.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "sessions": [],
    }


class ScheduleFormatTests(unittest.IsolatedAsyncioTestCase):
    def test_body_groups_dedupes_and_omits_start_dates(self):
        events = [
            event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=1)),
            event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=2)),
            event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=1)),
            event("Beta", "Monza", "Advanced", NOW + timedelta(hours=3), "1h 15 minutes"),
            event("Gamma", "Spa", "Other", NOW + timedelta(hours=4)),
        ]
        tz, label = bot.resolve_timezone("UTC", 0)
        text = bot.format_schedule_body(events, NOW, tz, label)
        self.assertEqual(
            text,
            "\n🥉 Beginner 🥉\n• Alpha — Spa (30 мин)\n⏰ 12:00, 13:00 (UTC+0)\n\n"
            "\n🥇 Advanced 🥇\n• Beta — Monza (1ч 15мин)\n⏰ 14:00 (UTC+0)\n\n"
            "\n🏅 Other 🏅\n• Gamma — Spa (30 мин)\n⏰ 15:00 (UTC+0)\n",
        )
        self.assertEqual(text.count("• Alpha"), 1)
        self.assertNotIn("01.12", text)
        self.assertNotIn("[Beginner]", text)

    async def test_user_schedule_is_header_plus_shared_body(self):
        events = [event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=1))]
        msg = SimpleNamespace(chat=SimpleNamespace(id=42), answer=AsyncMock())
        with patch.object(bot, "datetime", FixedClock), \
                patch.object(bot, "load_events", return_value=events), \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "get_tz", new=AsyncMock(return_value="UTC")), \
                patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)), \
                patch.object(bot, "_daily_snapshot_date", return_value=None):
            await bot.cmd_schedule(msg)
        self.assertEqual(
            msg.answer.await_args.args[0],
            bot.tr("schedule", "ru") + "\n" + bot.format_schedule_body(
                events, NOW, timezone.utc, "UTC+0"),
        )

    async def test_timezone_and_language_variants(self):
        events = [event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=1))]
        headers = {lang: bot.tr("schedule", lang) for lang in ("ru", "uk", "en")}
        self.assertEqual(len(set(headers.values())), 3)
        for tz_name, off, expected_time in (
                ("UTC", 0, "12:00"),
                ("Europe/Kyiv", 0, "14:00"),
                ("UTC", 180, "15:00")):
            bodies = []
            for lang, header in headers.items():
                with self.subTest(lang=lang, tz=tz_name, off=off):
                    msg = SimpleNamespace(chat=SimpleNamespace(id=42), answer=AsyncMock())
                    with patch.object(bot, "datetime", FixedClock), \
                            patch.object(bot, "load_events", return_value=events), \
                            patch.object(bot, "get_lang", new=AsyncMock(return_value=lang)), \
                            patch.object(bot, "get_tz", new=AsyncMock(return_value=tz_name)), \
                            patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=off)), \
                            patch.object(bot, "_daily_snapshot_date", return_value=None):
                        await bot.cmd_schedule(msg)
                    text = msg.answer.await_args.args[0]
                    self.assertTrue(text.startswith(header + "\n"))
                    bodies.append(text[len(header) + 1:])
            self.assertEqual(len(set(bodies)), 1)
            self.assertIn(f"⏰ {expected_time}", bodies[0])

    async def test_dbless_digest_uses_approved_snapshot_not_current_cache(self):
        snapshot_events = [event("SnapshotSeries", "Spa", "Beginner", NOW + timedelta(hours=1))]
        current_events = [event("CurrentSeries", "Monza", "Advanced", NOW + timedelta(hours=2))]
        result = SimpleNamespace(snapshot=snapshot_events, finished_at=NOW)
        subs = [(42, 1, 1, 1, 1, "UTC", 0, "ru")]
        sent = []

        async def safe_send(chat_id, text, lang=None):
            sent.append(text)
            return ("sent", None, None)

        with patch.object(bot, "DB_POOL", None), \
                patch.object(bot, "datetime", FixedClock), \
                patch.object(bot, "_mass_send_disabled", return_value=False), \
                patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_weekly_dispatch_week", None), \
                patch.object(bot, "verify_week_confirmation", return_value=True), \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=subs)), \
                patch.object(bot, "load_events", return_value=current_events), \
                patch.object(bot, "REAL_SLEEP", new=AsyncMock()), \
                patch.object(bot, "send_weekly_payload", new=safe_send):
            await bot.weekly_digest(result)

        self.assertEqual(len(sent), 1)
        self.assertIn("SnapshotSeries", sent[0])
        self.assertNotIn("CurrentSeries", sent[0])
        self.assertEqual(
            sent[0],
            bot.tr("weekly_title", "ru") + "\n" + bot.format_schedule_body(
                snapshot_events, NOW, timezone.utc, "UTC+0"),
        )

    async def test_persistent_digest_uses_approved_snapshot_not_current_cache(self):
        snapshot_events = [event("SnapshotSeries", "Spa", "Beginner", NOW + timedelta(hours=1))]
        current_events = [event("CurrentSeries", "Monza", "Advanced", NOW + timedelta(hours=2))]
        snapshot_id = uuid.uuid4()
        sent = []

        @asynccontextmanager
        async def no_loss(*_args, **_kwargs):
            yield SimpleNamespace(is_set=lambda: False)

        conn = SimpleNamespace(
            fetchrow=AsyncMock(side_effect=[
                {"kind": "weekly_digest", "run_at": NOW, "payload": None},
                {"snapshot_id": snapshot_id, "next_retry_at": None,
                 "send_started_at": NOW},
                {"next_retry_at": None, "manual_hold": False},
            ]),
            execute=AsyncMock(),
            transaction=no_loss,
        )

        @asynccontextmanager
        async def acquire():
            yield conn

        def fake_future_starts(snapshot, at):
            self.assertEqual(list(snapshot), snapshot_events)
            return [(bot.parse_dt(e["start_utc"]), e) for e in snapshot]

        async def send(chat_id, text, lang=None):
            sent.append(text)
            return ("sent", None, None)

        pool = SimpleNamespace(acquire=acquire)
        patches = [
            ("DB_POOL", pool),
            ("datetime", FixedClock),
            ("_mass_send_disabled", {"return_value": False}),
            ("_shutting_down", False),
            ("_db_now", {"new": AsyncMock(return_value=NOW)}),
            ("_result_from_week", {"return_value": SimpleNamespace(snapshot=snapshot_events)}),
            ("future_starts", {"new": fake_future_starts}),
            ("_digest_rows", {"new": AsyncMock(return_value=[(42, True, "UTC", 0, "ru", 0)])}),
            ("claim_job", {"new": AsyncMock(return_value=(True, "attempt"))}),
            ("_owns_job", {"new": AsyncMock(return_value=True)}),
            ("_check_week", {"new": AsyncMock(return_value=True)}),
            ("freeze_recipients", {"new": AsyncMock(return_value=True)}),
            ("claim_recipient", {"new": AsyncMock(return_value=True)}),
            ("_keep_lease", {"new": no_loss}),
            ("_renew_recipient", {"new": AsyncMock(return_value=True)}),
            ("REAL_SLEEP", {"new": AsyncMock()}),
            ("_weekly_send_admission", {"new": AsyncMock(return_value=None)}),
            ("load_events", {"return_value": current_events}),
            ("send_weekly_payload", {"new": send}),
            ("finish_recipient", {"new": AsyncMock(return_value=0)}),
            ("_close_processed_week", {"new": AsyncMock(return_value=False)}),
            ("_transition_job", {"new": AsyncMock()}),
            ("set_recipient_status", {"new": AsyncMock()}),
        ]
        with ExitStack() as stack:
            for name, value in patches:
                kwargs = value if isinstance(value, dict) else {"new": value}
                stack.enter_context(patch.object(bot, name, **kwargs))
            await bot._persistent_digest(KEY, "job")

        self.assertEqual(len(sent), 1)
        self.assertIn("SnapshotSeries", sent[0])
        self.assertNotIn("CurrentSeries", sent[0])
        self.assertEqual(
            sent[0],
            bot.tr("weekly_title", "ru") + "\n" + bot.format_schedule_body(
                snapshot_events, NOW, timezone.utc, "UTC+0"),
        )
    async def _run_dbless(self, events, subs, sender):
        result = SimpleNamespace(snapshot=events, finished_at=NOW)
        with patch.object(bot, "DB_POOL", None), \
                patch.object(bot, "datetime", FixedClock), \
                patch.object(bot, "_mass_send_disabled", return_value=False), \
                patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_weekly_dispatch_week", None), \
                patch.object(bot, "verify_week_confirmation", return_value=True), \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=subs)), \
                patch.object(bot, "unsubscribe", new=AsyncMock()), \
                patch.object(bot, "REAL_SLEEP", new=AsyncMock()), \
                patch.object(bot, "send_weekly_payload", new=sender):
            await bot.weekly_digest(result)

    def test_duration_is_scoped_to_category_title_track(self):
        events = [
            event("Same", "Spa", "Beginner", NOW + timedelta(hours=1), "30 minutes"),
            event("Same", "Spa", "Advanced", NOW + timedelta(hours=2), "45 minutes"),
        ]
        tz, label = bot.resolve_timezone("UTC", 0)
        self.assertEqual(
            bot.format_schedule_body(events, NOW, tz, label),
            "\n🥉 Beginner 🥉\n• Same — Spa (30 мин)\n⏰ 12:00 (UTC+0)\n\n"
            "\n🥇 Advanced 🥇\n• Same — Spa (45 мин)\n⏰ 13:00 (UTC+0)\n",
        )

    async def test_user_schedule_keeps_distinct_durations_per_category(self):
        events = [
            event("Same", "Spa", "Beginner", NOW + timedelta(hours=1), "30 minutes"),
            event("Same", "Spa", "Advanced", NOW + timedelta(hours=2), "45 minutes"),
        ]
        msg = SimpleNamespace(chat=SimpleNamespace(id=42), answer=AsyncMock())
        with patch.object(bot, "datetime", FixedClock), \
                patch.object(bot, "load_events", return_value=events), \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "get_tz", new=AsyncMock(return_value="UTC")), \
                patch.object(bot, "get_offset_minutes", new=AsyncMock(return_value=0)), \
                patch.object(bot, "_daily_snapshot_date", return_value=None):
            await bot.cmd_schedule(msg)
        text = msg.answer.await_args.args[0]
        self.assertIn("🥉 Beginner 🥉\n• Same — Spa (30 мин)", text)
        self.assertIn("🥇 Advanced 🥇\n• Same — Spa (45 мин)", text)

    async def test_dbless_long_schedule_sends_one_full_document(self):
        events = [event(f"Series {i:03d} Long Race Name", "Spa", "Beginner",
                        NOW + timedelta(minutes=10 + i)) for i in range(120)]
        expected = bot.tr("weekly_title", "ru") + "\n" + bot.format_schedule_body(
            events, NOW, timezone.utc, "UTC+0")
        self.assertGreater(len(expected), 4096)
        subs = [(42, 1, 1, 1, 1, "UTC", 0, "ru")]
        with patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock()
            tg.send_document = AsyncMock()
            await self._run_dbless(events, subs, bot.send_weekly_payload)
        tg.send_message.assert_not_awaited()
        tg.send_document.assert_awaited_once()
        call = tg.send_document.await_args
        self.assertEqual(call.args[0], 42)
        self.assertEqual(bytes(call.args[1].data).decode("utf-8"), expected)
        self.assertEqual(call.kwargs.get("caption"), bot.tr("weekly_title", "ru"))

    async def test_dbless_short_schedule_still_uses_message(self):
        events = [event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=1))]
        subs = [(42, 1, 1, 1, 1, "UTC", 0, "ru")]
        with patch.object(bot, "bot") as tg:
            tg.send_message = AsyncMock()
            tg.send_document = AsyncMock()
            await self._run_dbless(events, subs, bot.send_weekly_payload)
        tg.send_message.assert_awaited_once()
        tg.send_document.assert_not_awaited()

    async def test_dbless_digest_stops_on_uncertain_system_and_flood(self):
        events = [event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=1))]
        subs = [(42, 1, 1, 1, 1, "UTC", 0, "ru"),
                (43, 1, 1, 1, 1, "UTC", 0, "ru")]
        for status, code in (("uncertain", "client_decode_error"),
                             ("system", "unauthorized"),
                             ("deferred", "retry_after")):
            with self.subTest(status=status):
                calls = []

                async def send(chat_id, text, lang=None):
                    calls.append(chat_id)
                    if len(calls) == 1:
                        return (status, code, 5)
                    return ("sent", None, None)

                await self._run_dbless(events, subs, send)
                self.assertEqual(calls, [42],
                                 "no further Telegram call after %s" % status)

    async def test_dbless_digest_breaker_after_ten_uncertain_sends(self):
        events = [event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=1))]
        subs = [(i, 1, 1, 1, 1, "UTC", 0, "ru") for i in range(1, 12)]
        calls = []

        async def send(chat_id, text, lang=None):
            calls.append(chat_id)
            return ("uncertain", "TelegramNetworkError", None)

        await self._run_dbless(events, subs, send)
        self.assertEqual(calls, list(range(1, 11)))

    async def test_dbless_digest_continues_after_per_chat_failure(self):
        events = [event("Alpha", "Spa", "Beginner", NOW + timedelta(hours=1))]
        subs = [(42, 1, 1, 1, 1, "UTC", 0, "ru"),
                (43, 1, 1, 1, 1, "UTC", 0, "ru")]
        for status, code in (("skipped", "forbidden"), ("failed", "bad_request")):
            with self.subTest(status=status):
                calls = []

                async def send(chat_id, text, lang=None):
                    calls.append(chat_id)
                    return (status, code, None)

                await self._run_dbless(events, subs, send)
                self.assertEqual(calls, [42, 43])


if __name__ == "__main__":
    unittest.main()
