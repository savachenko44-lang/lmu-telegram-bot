"""Stage 1 regression tests. No real Telegram, Supabase, Render or RaceControl access."""

import asyncio
import os
import socket
import sys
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

from aiogram.exceptions import (  # noqa: E402
    TelegramAPIError,
    TelegramBadRequest,
    TelegramEntityTooLarge,
    TelegramForbiddenError,
    TelegramMigrateToChat,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
)
from aiohttp import web  # noqa: E402
from aiohttp.test_utils import TestClient, TestServer  # noqa: E402


# Запрещаем внешнюю сеть на уровне сокетов: loopback нужен только aiohttp TestServer.
_real_connect = socket.socket.connect


def _guarded_connect(self, address):
    host = address[0] if isinstance(address, tuple) and address else address
    if isinstance(host, str) and host not in ("127.0.0.1", "::1", "localhost"):
        raise AssertionError("external network is disabled in tests: %s" % host)
    return _real_connect(self, address)


socket.socket.connect = _guarded_connect


def make_exc(cls, message="error", **kwargs):
    """aiogram exceptions require (method, message, ...); method=None is enough for unit tests."""
    return cls(method=None, message=message, **kwargs)


class _Acquire:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        return self.conn

    async def __aexit__(self, *exc):
        return False


class FakePool:
    def __init__(self, conn):
        self.conn = conn

    def acquire(self):
        return _Acquire(self.conn)


def row(chat_id, daily=1, off=0, tz="UTC", lang="ru"):
    return (chat_id, 1, 1, 1, daily, tz, off, lang)


def make_result(count=0, *, reason="http", events=None, started=None, finished=None):
    """Stage 2: внутренний интерфейс обновления — структурированный UpdateResult."""
    now = bot.datetime.now(bot.timezone.utc)
    return bot.UpdateResult(
        reason=reason,
        outcome=bot.UpdateOutcome.SUCCESS.value,
        count=count,
        started_at=started or now,
        finished_at=finished or now,
        _snapshot=tuple(events or []),
    )


DIGEST_NOW = datetime(2026, 12, 1, 10, 31, tzinfo=timezone.utc)


class FixedDigestDatetime(datetime):
    @classmethod
    def now(cls, tz=None):
        return DIGEST_NOW


def digest_event(offset_hours=1):
    now = DIGEST_NOW + timedelta(hours=offset_hours)
    start = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "id": "rc-stage2-test",
        "title": "Test Series",
        "track": "Test Track",
        "class": "Beginner",
        "duration": "30 minutes",
        "start_utc": start,
        "sessions": [{"name": "Race", "start_utc": start}],
    }


# ---------------------------------------------------------------- C1
class ConfigTests(unittest.TestCase):
    def test_webhook_secret_verification(self):
        request = MagicMock(json=AsyncMock(return_value={"update_id": 1}))
        header = "X-Telegram-Bot-Api-Secret-Token"
        with patch.object(bot, "WEBHOOK_SECRET", "s"), \
                patch.object(bot, "_shutting_down", False), \
                patch.object(bot.dp, "feed_update", new=AsyncMock()) as feed:
            request.headers = {header: "x"}
            with self.assertRaises(web.HTTPUnauthorized):
                asyncio.run(bot.telegram_webhook(request))
            feed.assert_not_awaited()
            request.headers = {header: "s"}
            self.assertEqual(asyncio.run(bot.telegram_webhook(request)).status, 200)
            feed.assert_awaited_once()

    def test_validate_config_cases(self):
        url = "https://example.invalid/webhook"
        with patch.object(bot, "WEBHOOK_URL", url), patch.object(bot, "WEBHOOK_SECRET", None):
            with self.assertRaises(SystemExit):
                bot.validate_config()
        with patch.object(bot, "WEBHOOK_URL", None), patch.object(bot, "WEBHOOK_SECRET", "ok"):
            with self.assertRaises(SystemExit):
                bot.validate_config()
        with patch.object(bot, "WEBHOOK_URL", url), patch.object(bot, "WEBHOOK_SECRET", "bad secret!"):
            with self.assertRaises(SystemExit):
                bot.validate_config()
        with patch.object(bot, "WEBHOOK_URL", url), patch.object(bot, "WEBHOOK_SECRET", "ok_123-ABC"):
            bot.validate_config()

    def test_validate_config_requires_refresh_secret(self):
        with patch.object(bot, "WEBHOOK_URL", "https://example.invalid/webhook"), \
                patch.object(bot, "WEBHOOK_SECRET", "ok_123-ABC"), \
                patch.object(bot, "REFRESH_SECRET", None):
            with self.assertRaises(SystemExit):
                bot.validate_config()

    def test_validate_config_rejects_invalid_admin_chat_id(self):
        for bad in ("0", "01", "-1", "abc", "1.5", "12345678901234567"):
            with self.subTest(admin=bad), \
                    patch.object(bot, "WEBHOOK_URL", "https://example.invalid/webhook"), \
                    patch.object(bot, "WEBHOOK_SECRET", "ok_123-ABC"), \
                    patch.object(bot, "ADMIN_CHAT_ID", bad):
                with self.assertRaises(SystemExit):
                    bot.validate_config()
        with patch.object(bot, "WEBHOOK_URL", "https://example.invalid/webhook"), \
                patch.object(bot, "WEBHOOK_SECRET", "ok_123-ABC"), \
                patch.object(bot, "ADMIN_CHAT_ID", "1234567890123456"):
            bot.validate_config()

    def test_python_version_pin_is_render_supported(self):
        root = Path(__file__).resolve().parents[1]
        self.assertFalse((root / "runtime.txt").exists())
        self.assertEqual((root / ".python-version").read_text(encoding="utf-8").strip(),
                         "3.11.9")

    def test_main_fails_fast_before_init_db(self):
        with patch.object(bot, "validate_config", side_effect=SystemExit("bad config")), \
                patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_shutdown_deadline", None), \
                patch.object(bot, "_stop_event", None), \
                patch.object(bot, "_app_runner", None), \
                patch.object(bot, "init_db", new=AsyncMock()) as init_db:
            with self.assertRaises(SystemExit):
                asyncio.run(bot.main())
        init_db.assert_not_awaited()

    def test_main_passes_secret_to_handler_and_webhook(self):
        class _Event:
            async def wait(self):
                return None

        fake_asyncio = types.SimpleNamespace(
            create_task=asyncio.create_task,
            Event=_Event,
            sleep=asyncio.sleep,
            timeout=asyncio.timeout,
        )
        runner = MagicMock()
        runner.setup = runner.cleanup = AsyncMock()
        site = MagicMock()
        site.start = AsyncMock()
        with patch.object(bot, "validate_config") as validate, \
                patch.object(bot, "DATA_DIR", MagicMock()), \
                patch.object(bot, "_shutting_down", False), \
                patch.object(bot, "_shutdown_deadline", None), \
                patch.object(bot, "_stop_event", None), \
                patch.object(bot, "_app_runner", None), \
                patch.object(bot, "init_db", new=AsyncMock()), \
                patch.object(bot.bot, "delete_my_commands", new=AsyncMock()), \
                patch.object(bot.bot, "set_my_commands", new=AsyncMock()), \
                patch.object(bot.bot, "set_webhook", new=AsyncMock()) as set_webhook, \
                patch.object(bot, "update_rc_cache", new=AsyncMock(return_value=0)), \
                patch.object(bot, "setup_application"), \
                patch.object(bot.web, "AppRunner", return_value=runner) as runner_cls, \
                patch.object(bot.web, "TCPSite", return_value=site), \
                patch.object(bot, "scheduler", MagicMock()), \
                patch.object(bot, "asyncio", fake_asyncio):
            asyncio.run(bot.main())
        validate.assert_called_once_with()
        app = runner_cls.call_args.args[0]
        route, = [r for r in app.router.routes() if r.resource.canonical == "/webhook"]
        self.assertEqual(route.method, "POST")
        self.assertIs(route.handler, bot.telegram_webhook)
        set_webhook.assert_awaited_once_with(
            "https://example.invalid/webhook",
            secret_token="test_secret_value",
            drop_pending_updates=False,
        )


# ---------------------------------------------------------------- H1
class SafeSendTests(unittest.IsolatedAsyncioTestCase):
    async def run_send(self, side_effect, **kwargs):
        sent = AsyncMock(side_effect=side_effect)
        unsub = AsyncMock()
        with patch.object(bot.bot, "send_message", sent), \
                patch.object(bot, "unsubscribe", unsub), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()) as sleeper:
            result = await bot.safe_send(1, "x", **kwargs)
        return result, unsub, sent, sleeper

    async def test_forbidden_unsubscribes_once(self):
        exc = make_exc(TelegramForbiddenError, "bot was blocked by the user")
        result, unsub, sent, _ = await self.run_send(exc, retries=0)
        self.assertIs(result, bot.SendResult.LOCAL)
        unsub.assert_awaited_once_with(1)
        self.assertEqual(sent.await_count, 1)

    async def test_too_long_does_not_unsubscribe(self):
        exc = make_exc(TelegramBadRequest, "message is too long")
        result, unsub, _, _ = await self.run_send(exc, retries=0)
        self.assertIs(result, bot.SendResult.LOCAL)
        unsub.assert_not_awaited()

    async def test_chat_not_found_unsubscribes(self):
        exc = make_exc(TelegramBadRequest, "Chat not found")
        result, unsub, _, _ = await self.run_send(exc, retries=0)
        self.assertIs(result, bot.SendResult.LOCAL)
        unsub.assert_awaited_once_with(1)

    async def test_retry_after_stops_without_unsubscribe(self):
        exc = make_exc(TelegramRetryAfter, "Too Many Requests", retry_after=1)
        result, unsub, _, sleeper = await self.run_send(exc, retries=0)
        self.assertIs(result, bot.SendResult.FLOOD_STOP)
        unsub.assert_not_awaited()
        sleeper.assert_not_awaited()

    async def test_large_retry_after_stops_immediately(self):
        exc = make_exc(TelegramRetryAfter, "Too Many Requests", retry_after=31)
        result, unsub, _, sleeper = await self.run_send(exc, retries=2)
        self.assertIs(result, bot.SendResult.FLOOD_STOP)
        unsub.assert_not_awaited()
        sleeper.assert_not_awaited()

    async def test_network_error_returns_system(self):
        exc = make_exc(TelegramNetworkError)
        result, unsub, _, _ = await self.run_send(exc, retries=0)
        self.assertIs(result, bot.SendResult.SYSTEM)
        unsub.assert_not_awaited()

    async def test_entity_too_large_does_not_unsubscribe(self):
        # План H1-T6 ожидает SYSTEM, но фрагмент кода §5.2 возвращает LOCAL —
        # это ошибка сообщения, а не системы. Тестируем реализацию по фрагменту.
        exc = make_exc(TelegramEntityTooLarge)
        result, unsub, _, _ = await self.run_send(exc, retries=0)
        self.assertIs(result, bot.SendResult.LOCAL)
        unsub.assert_not_awaited()

    async def test_migrate_does_not_unsubscribe(self):
        exc = make_exc(TelegramMigrateToChat, "migrated", migrate_to_chat_id=777)
        result, unsub, _, _ = await self.run_send(exc, retries=0)
        self.assertIs(result, bot.SendResult.LOCAL)
        unsub.assert_not_awaited()

    async def test_unclassified_api_error_does_not_unsubscribe(self):
        exc = make_exc(TelegramAPIError)
        result, unsub, _, _ = await self.run_send(exc, retries=0)
        self.assertIs(result, bot.SendResult.LOCAL)
        unsub.assert_not_awaited()

    async def test_success_after_retry(self):
        exc = make_exc(TelegramRetryAfter, "Too Many Requests", retry_after=1)
        result, unsub, sent, sleeper = await self.run_send([exc, None])
        self.assertIs(result, bot.SendResult.OK)
        self.assertEqual(sent.await_count, 2)
        sleeper.assert_awaited_once_with(2)
        unsub.assert_not_awaited()

    async def test_success_after_network_retry(self):
        exc = make_exc(TelegramNetworkError)
        result, unsub, sent, _ = await self.run_send([exc, None])
        self.assertIs(result, bot.SendResult.OK)
        self.assertEqual(sent.await_count, 2)
        unsub.assert_not_awaited()


class DigestTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # Stage 2: рассылка защищена от повторного запуска в рамках недели.
        bot._weekly_dispatch_week = None

    async def run_digest(self, rows, send_effect, unsub_effect=None):
        sent = AsyncMock(side_effect=send_effect)
        unsub = AsyncMock(side_effect=unsub_effect)
        result = make_result(1, reason="digest", events=[digest_event()])
        with patch.object(bot, "datetime", FixedDigestDatetime), \
                patch.object(bot, "verify_week_confirmation", return_value=True), \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=rows)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot, "unsubscribe", unsub), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot.weekly_digest(result)
        return sent, unsub

    async def test_breaker_after_ten_system_failures(self):
        rows = [row(i) for i in range(1, 12)]
        net = make_exc(TelegramNetworkError)
        sent, unsub = await self.run_digest(rows, net)
        processed = {call.args[0] for call in sent.await_args_list}
        self.assertEqual(len(processed), 10)
        self.assertNotIn(11, processed)
        unsub.assert_not_awaited()

    async def test_healthy_receivers_survive_bad_neighbour(self):
        def effect(chat_id, text):
            if chat_id == 1:
                raise make_exc(TelegramForbiddenError, "blocked")
            return None

        sent, unsub = await self.run_digest([row(1), row(2), row(3)], effect)
        delivered = {call.args[0] for call in sent.await_args_list}
        self.assertIn(2, delivered)
        self.assertIn(3, delivered)
        unsub.assert_awaited_once_with(1)

    async def test_local_errors_reset_breaker(self):
        net_ids = set(range(1, 10)) | set(range(11, 20))

        def effect(chat_id, text):
            if chat_id in net_ids:
                raise make_exc(TelegramNetworkError)
            if chat_id == 10:
                raise make_exc(TelegramForbiddenError, "blocked")
            return None

        rows = [row(i) for i in range(1, 22)]
        sent, unsub = await self.run_digest(rows, effect)
        self.assertIn(21, {call.args[0] for call in sent.await_args_list})
        unsub.assert_awaited_once_with(10)

    async def test_flood_stop_does_not_unsubscribe_and_skips_rest(self):
        def effect(chat_id, text):
            if chat_id == 1:
                raise make_exc(TelegramRetryAfter, "Too Many Requests", retry_after=31)
            return None

        sent, unsub = await self.run_digest([row(1), row(2), row(3)], effect)
        self.assertEqual({call.args[0] for call in sent.await_args_list}, {1})
        unsub.assert_not_awaited()

    async def test_unsubscribe_db_error_does_not_stop_digest(self):
        def effect(chat_id, text):
            if chat_id == 1:
                raise make_exc(TelegramForbiddenError, "blocked")
            return None

        sent, _ = await self.run_digest(
            [row(1), row(2)], effect, unsub_effect=RuntimeError("db down"))
        self.assertIn(2, {call.args[0] for call in sent.await_args_list})


# ---------------------------------------------------------------- H2
class TimezoneTests(unittest.TestCase):
    def test_parse_offset_bounds(self):
        cases = {
            "+14": 840,
            "-12": -720,
            "+05:30": 330,
            "UTC+3": 180,
            "+14:01": None,
            "-12:01": None,
            "+25": None,
            "+99": None,
            "+3:75": None,
            None: None,
            3: None,
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(bot.parse_offset(value), expected)

    def test_labels_and_tzinfo(self):
        self.assertEqual(bot.tz_label("UTC", -330), "UTC-5:30")
        self.assertEqual(bot.tz_label("UTC", -345), "UTC-5:45")
        self.assertEqual(bot.tz_label("UTC", 330), "UTC+5:30")
        self.assertEqual(bot.tz_label("UTC", 0), "UTC+0")
        self.assertEqual(bot.get_tzinfo("UTC", -330).utcoffset(None), timedelta(minutes=-330))
        self.assertEqual(bot.get_tzinfo("UTC", 330).utcoffset(None), timedelta(minutes=330))

    def test_invalid_stored_values_fall_back_to_utc(self):
        self.assertEqual(bot.get_tzinfo("UTC", 1500), bot.timezone.utc)
        self.assertEqual(bot.tz_label("UTC", 1500), "UTC+0")
        self.assertEqual(bot.get_tzinfo("UTC", None), bot.timezone.utc)
        self.assertEqual(bot.get_tzinfo("UTC", "bad"), bot.timezone.utc)
        self.assertEqual(bot.get_tzinfo("Not/AZone", 0), bot.timezone.utc)
        self.assertEqual(bot.tz_label("Not/AZone", 0), "UTC+0")

    def test_valid_iana_zone_with_dst(self):
        tz = bot.get_tzinfo("Europe/Kyiv", 999)
        self.assertEqual(str(tz), "Europe/Kyiv")
        self.assertEqual(bot.tz_label("Europe/Kyiv", 999), "Europe/Kyiv")
        self.assertIsNotNone(tz.utcoffset(bot.datetime(2026, 7, 1)))


class TimezoneHandlerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        bot._weekly_dispatch_week = None

    async def test_cmd_tz_rejects_out_of_range_offset(self):
        msg = MagicMock()
        msg.text = "/tz +25"
        msg.chat.id = 1
        msg.answer = AsyncMock()
        with patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "set_tz", new=AsyncMock()) as set_tz:
            await bot.cmd_tz(msg)
        set_tz.assert_not_awaited()
        msg.answer.assert_awaited_once_with(bot.tr("tz_invalid", "ru"))

    async def test_cmd_tz_uses_correct_negative_label(self):
        msg = MagicMock()
        msg.text = "/tz -5:30"
        msg.chat.id = 1
        msg.answer = AsyncMock()
        with patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "set_tz", new=AsyncMock()) as set_tz:
            await bot.cmd_tz(msg)
        set_tz.assert_awaited_once_with(1, "UTC", -330)
        self.assertIn("UTC-5:30", msg.answer.await_args.args[0])

    async def test_cb_tz_uses_correct_negative_label(self):
        callback = MagicMock()
        callback.data = "tz:-5:30"
        callback.from_user.id = 1
        callback.message.edit_text = AsyncMock()
        callback.answer = AsyncMock()
        with patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "set_tz", new=AsyncMock()) as set_tz:
            await bot.cb_tz(callback)
        set_tz.assert_awaited_once_with(1, "UTC", -330)
        self.assertIn("UTC-5:30", callback.message.edit_text.await_args.args[0])
        callback.answer.assert_awaited_once()

    async def test_get_offset_minutes_normalizes_null(self):
        class Conn:
            async def fetchrow(self, query, *args):
                return {"offset_minutes": None}

        old = bot.DB_POOL
        bot.DB_POOL = FakePool(Conn())
        try:
            self.assertEqual(await bot.get_offset_minutes(1), 0)
        finally:
            bot.DB_POOL = old

    async def test_digest_survives_invalid_offset(self):
        def effect(chat_id, text):
            return None

        rows = [row(1, off=1500), row(2, off=0)]
        sent = AsyncMock(side_effect=effect)
        result = make_result(1, reason="digest", events=[digest_event()])
        with patch.object(bot, "datetime", FixedDigestDatetime), \
                patch.object(bot, "verify_week_confirmation", return_value=True), \
                patch.object(bot, "all_subscribers", new=AsyncMock(return_value=rows)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot.weekly_digest(result)
        self.assertIn(2, {call.args[0] for call in sent.await_args_list})


# ---------------------------------------------------------------- H4
class BroadcastFilterTests(unittest.IsolatedAsyncioTestCase):
    async def test_all_subscribers_sql_filter(self):
        captured = {}

        class Conn:
            async def fetch(self, query, *args):
                captured["query"] = query
                captured["args"] = args
                return []

        old = bot.DB_POOL
        bot.DB_POOL = FakePool(Conn())
        try:
            await bot.all_subscribers()
            self.assertEqual(captured["args"], (False,))
            await bot.all_subscribers(only_daily=True)
            self.assertEqual(captured["args"], (True,))
        finally:
            bot.DB_POOL = old
        self.assertIn("daily = 1", captured["query"])

    async def test_broadcast_only_active(self):
        reply = AsyncMock()
        sent = AsyncMock()
        # Фейк имитирует уже отфильтрованный SQL-ом результат (daily=0 исключён).
        with patch.object(bot, "all_subscribers", new=AsyncMock(return_value=[row(2), row(3)])) as subs, \
                patch.object(bot, "is_subscribed", new=AsyncMock(return_value=True)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot._broadcast("hello", reply)
        subs.assert_awaited_once_with(only_daily=True)
        self.assertEqual({call.args[0] for call in sent.await_args_list}, {2, 3})
        self.assertIn("Отправлено: 2", reply.await_args.args[0])

    async def test_broadcast_breaker(self):
        reply = AsyncMock()
        rows = [row(i) for i in range(2, 13)]
        sent = AsyncMock(side_effect=make_exc(TelegramNetworkError))
        with patch.object(bot, "all_subscribers", new=AsyncMock(return_value=rows)), \
                patch.object(bot, "is_subscribed", new=AsyncMock(return_value=True)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot._broadcast("hello", reply)
        self.assertEqual(sent.await_count, 10)
        answer = reply.await_args.args[0]
        self.assertIn("ошибок: 10", answer)
        self.assertIn("не обработано: 1", answer)

    async def test_broadcast_stops_on_retry_after(self):
        reply = AsyncMock()

        def effect(chat_id, text):
            if chat_id == 2:
                raise make_exc(TelegramRetryAfter, "Too Many Requests", retry_after=1)
            return None

        sent = AsyncMock(side_effect=effect)
        with patch.object(bot, "all_subscribers", new=AsyncMock(return_value=[row(2), row(3), row(4)])), \
                patch.object(bot, "is_subscribed", new=AsyncMock(return_value=True)), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot._broadcast("hello", reply)
        self.assertEqual(sent.await_count, 1)
        self.assertIn("ошибок: 1", reply.await_args.args[0])


# ---------------------------------------------------------------- M6
class ActivityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        bot._last_activity.clear()
        bot._activity_pending.clear()

    async def call_middleware(self, chat_id, handler=None):
        event = types.SimpleNamespace(message=types.SimpleNamespace(
            chat=types.SimpleNamespace(id=chat_id)))
        if handler is None:
            handler = AsyncMock(return_value="ok")
        result = await bot.activity_middleware(handler, event, {})
        return result, handler

    async def test_cleanup_does_not_touch_subscribers(self):
        captured = {}

        class Conn:
            async def execute(self, query, *args):
                captured["query"] = query
                captured["args"] = args
                return "DELETE 0"

        old = bot.DB_POOL
        bot.DB_POOL = FakePool(Conn())
        try:
            await bot.cleanup_inactive(90)
        finally:
            bot.DB_POOL = old
        self.assertNotIn("DELETE FROM subscribers", captured["query"])
        self.assertIn("NOT EXISTS", captured["query"])
        self.assertEqual(captured["args"], (90,))

    async def test_chat_id_extraction(self):
        self.assertEqual(bot._chat_id_from_update(types.SimpleNamespace(
            message=types.SimpleNamespace(chat=types.SimpleNamespace(id=1)))), 1)
        self.assertEqual(bot._chat_id_from_update(types.SimpleNamespace(
            edited_message=types.SimpleNamespace(chat=types.SimpleNamespace(id=2)))), 2)
        self.assertEqual(bot._chat_id_from_update(types.SimpleNamespace(
            callback_query=types.SimpleNamespace(
                message=types.SimpleNamespace(chat=types.SimpleNamespace(id=3)),
                from_user=types.SimpleNamespace(id=99)))), 3)
        self.assertEqual(bot._chat_id_from_update(types.SimpleNamespace(
            callback_query=types.SimpleNamespace(
                message=None, from_user=types.SimpleNamespace(id=4)))), 4)
        self.assertIsNone(bot._chat_id_from_update(types.SimpleNamespace(inline_query=object())))

    async def test_throttling_same_chat(self):
        with patch.object(bot, "track_user", new=AsyncMock()) as tracker:
            await self.call_middleware(1)
            await self.call_middleware(1)
        tracker.assert_awaited_once_with(1)

    async def test_two_chats(self):
        with patch.object(bot, "track_user", new=AsyncMock()) as tracker:
            await self.call_middleware(1)
            await self.call_middleware(2)
        self.assertEqual(tracker.await_count, 2)

    async def test_db_error_does_not_block_handler(self):
        with patch.object(bot, "track_user", new=AsyncMock(side_effect=RuntimeError("db down"))):
            result, handler = await self.call_middleware(1)
        self.assertEqual(result, "ok")
        handler.assert_awaited_once()

    async def test_lru_bound(self):
        with patch.object(bot, "_ACTIVITY_MAX", 2), \
                patch.object(bot, "track_user", new=AsyncMock()):
            for chat_id in (1, 2, 3):
                await self.call_middleware(chat_id)
        self.assertEqual(len(bot._last_activity), 2)

    async def test_pending_limit(self):
        with patch.object(bot, "_ACTIVITY_PENDING_MAX", 0), \
                patch.object(bot, "track_user", new=AsyncMock()) as tracker:
            await self.call_middleware(1)
        tracker.assert_not_awaited()

    async def test_concurrent_same_chat_tracked_once(self):
        gate = asyncio.Event()

        async def slow(chat_id):
            await gate.wait()

        with patch.object(bot, "track_user", new=AsyncMock(side_effect=slow)) as tracker:
            first = asyncio.create_task(self.call_middleware(1))
            await asyncio.sleep(0)
            second = asyncio.create_task(self.call_middleware(1))
            await asyncio.sleep(0)
            gate.set()
            await asyncio.gather(first, second)
        tracker.assert_awaited_once_with(1)

    async def test_cancellation_releases_pending(self):
        gate = asyncio.Event()

        async def slow(chat_id):
            await gate.wait()

        with patch.object(bot, "track_user", new=AsyncMock(side_effect=slow)):
            task = asyncio.create_task(self.call_middleware(1))
            await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertNotIn(1, bot._activity_pending)
        gate.set()

    async def test_timeout_does_not_block_handler(self):
        async def slow(chat_id):
            await asyncio.sleep(1)

        with patch.object(bot, "track_user", new=AsyncMock(side_effect=slow)):
            result, handler = await self.call_middleware(1)
        self.assertEqual(result, "ok")
        handler.assert_awaited_once()

    async def test_retry_after_db_failure(self):
        with patch.object(bot, "track_user", new=AsyncMock(side_effect=RuntimeError("db down"))) as tracker:
            await self.call_middleware(1)
            bot._last_activity.clear()
            await self.call_middleware(1)
        self.assertEqual(tracker.await_count, 2)

    async def test_cmd_start_does_not_duplicate_tracking(self):
        msg = MagicMock()
        msg.chat.id = 1
        msg.answer = AsyncMock()
        with patch.object(bot, "track_user", new=AsyncMock()) as tracker, \
                patch.object(bot, "get_lang", new=AsyncMock(return_value="ru")), \
                patch.object(bot, "is_subscribed", new=AsyncMock(return_value=True)):
            await bot.cmd_start(msg)
        tracker.assert_not_awaited()
        msg.answer.assert_awaited_once()


# ---------------------------------------------------------------- M8
class RefreshEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        bot._last_refresh_monotonic = None
        bot._refresh_in_progress = False
        self.enterContext(patch.object(bot, "REFRESH_SECRET", "s3cret"))
        self.update = AsyncMock(return_value=make_result(7, reason="http"))
        self.enterContext(patch.object(bot, "update_rc_cache", self.update))
        app = web.Application()
        app.router.add_post("/refresh", bot.refresh_endpoint)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()

    def fake_request(self, token=None):
        headers = {} if token is None else {"X-Refresh-Token": token}
        return types.SimpleNamespace(headers=headers)

    async def test_no_header(self):
        resp = await self.client.post("/refresh")
        self.assertEqual(resp.status, 403)
        self.update.assert_not_awaited()

    async def test_wrong_header(self):
        resp = await self.client.post("/refresh", headers={"X-Refresh-Token": "wrong"})
        self.assertEqual(resp.status, 403)

    async def test_query_token_is_ignored(self):
        resp = await self.client.post("/refresh?token=s3cret")
        self.assertEqual(resp.status, 403)

    async def test_success_and_rate_limit(self):
        resp = await self.client.post("/refresh", headers={"X-Refresh-Token": "s3cret"})
        self.assertEqual(resp.status, 200)
        self.assertEqual((await resp.json())["updated"], 7)
        resp2 = await self.client.post("/refresh", headers={"X-Refresh-Token": "s3cret"})
        self.assertEqual(resp2.status, 429)
        self.assertIn("Retry-After", resp2.headers)

    async def test_get_not_allowed(self):
        resp = await self.client.get("/refresh")
        self.assertEqual(resp.status, 405)

    async def test_secret_not_configured(self):
        with patch.object(bot, "REFRESH_SECRET", None):
            resp = await self.client.post("/refresh", headers={"X-Refresh-Token": "s3cret"})
        self.assertEqual(resp.status, 503)

    async def test_first_call_with_monotonic_zero(self):
        fake_time = types.SimpleNamespace(monotonic=lambda: 0.0)
        with patch.object(bot, "time", fake_time):
            resp = await bot.refresh_endpoint(self.fake_request("s3cret"))
        self.assertEqual(resp.status, 200)
        self.assertEqual(bot._last_refresh_monotonic, 0.0)

    async def test_interval_boundaries(self):
        fake_time = types.SimpleNamespace(monotonic=lambda: 1.0)
        bot._last_refresh_monotonic = 0.0
        with patch.object(bot, "time", fake_time):
            resp = await bot.refresh_endpoint(self.fake_request("s3cret"))
        self.assertEqual(resp.status, 429)
        self.assertIn("Retry-After", resp.headers)

        bot._last_refresh_monotonic = 0.0
        bot._refresh_in_progress = False
        fake_time = types.SimpleNamespace(monotonic=lambda: 61.0)
        with patch.object(bot, "time", fake_time):
            resp = await bot.refresh_endpoint(self.fake_request("s3cret"))
        self.assertEqual(resp.status, 200)

    async def test_in_progress_returns_429(self):
        gate = asyncio.Event()

        async def slow(*, force=False, reason=None):
            await gate.wait()
            return make_result(7, reason="http")

        self.update.side_effect = slow
        req = self.fake_request("s3cret")
        first = asyncio.create_task(bot.refresh_endpoint(req))
        await asyncio.sleep(0)
        second = await bot.refresh_endpoint(req)
        gate.set()
        self.assertEqual(second.status, 429)
        self.assertEqual((await first).status, 200)
        self.assertFalse(bot._refresh_in_progress)

    async def test_flag_released_on_exception(self):
        self.update.side_effect = RuntimeError("boom")
        with self.assertRaises(RuntimeError):
            await bot.refresh_endpoint(self.fake_request("s3cret"))
        self.assertFalse(bot._refresh_in_progress)

    async def test_flag_released_on_cancellation(self):
        gate = asyncio.Event()

        async def slow(*, force=False, reason=None):
            await gate.wait()

        self.update.side_effect = slow
        task = asyncio.create_task(bot.refresh_endpoint(self.fake_request("s3cret")))
        await asyncio.sleep(0)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(bot._refresh_in_progress)
        gate.set()

    async def test_unauthorized_does_not_change_state(self):
        await bot.refresh_endpoint(self.fake_request("wrong"))
        self.assertIsNone(bot._last_refresh_monotonic)
        self.assertFalse(bot._refresh_in_progress)
        self.update.assert_not_awaited()


# ------------------------------------------------- review: subscribe/unsubscribe/settings
class _Transaction:
    def __init__(self, conn):
        self.conn = conn

    async def __aenter__(self):
        self.conn.events.append("tx_enter")
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.conn.events.append("tx_exit:" + ("ok" if exc_type is None else exc_type.__name__))
        return False


class RecordingConn:
    def __init__(self, execute_error=None):
        self.calls = []
        self.events = []
        self.execute_error = execute_error

    async def execute(self, query, *args):
        self.calls.append(("execute", " ".join(query.split()), args))
        if self.execute_error is not None and self.execute_error in query:
            raise RuntimeError("db failure")

    async def fetchrow(self, query, *args):
        self.calls.append(("fetchrow", " ".join(query.split()), args))
        return None

    def transaction(self):
        self.events.append("tx_open")
        return _Transaction(self)


def sql_of(calls):
    return "\n".join(call[1] for call in calls if call[0] == "execute")


class SubscriptionLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def swap_pool(self, conn):
        old = bot.DB_POOL
        bot.DB_POOL = FakePool(conn)
        return old

    async def run_with_pool(self, conn, coro_func, *args, **kwargs):
        old = self.swap_pool(conn)
        try:
            return await coro_func(*args, **kwargs)
        finally:
            bot.DB_POOL = old

    async def test_subscribe_creates_then_activates_in_one_transaction(self):
        conn = RecordingConn()
        await self.run_with_pool(conn, bot.subscribe, 42)
        sql = sql_of(conn.calls)
        self.assertIn("INSERT INTO subscribers (chat_id, daily) VALUES ($1, 1) ON CONFLICT (chat_id) DO NOTHING", sql)
        self.assertIn("UPDATE subscribers SET daily=1 WHERE chat_id=$1", sql)
        self.assertLess(sql.index("INSERT INTO subscribers"), sql.index("UPDATE subscribers SET daily=1"))
        self.assertEqual(conn.events, ["tx_open", "tx_enter", "tx_exit:ok"])

    async def test_subscribe_rolls_back_on_failure(self):
        conn = RecordingConn(execute_error="UPDATE subscribers SET daily=1")
        with self.assertRaises(RuntimeError):
            await self.run_with_pool(conn, bot.subscribe, 42)
        self.assertEqual(conn.events, ["tx_open", "tx_enter", "tx_exit:RuntimeError"])

    async def test_unsubscribe_is_single_atomic_statement_without_activation(self):
        conn = RecordingConn()
        with patch.object(bot, "subscribe", new=AsyncMock()) as subscribe, \
                patch.object(bot, "ensure_subscriber", new=AsyncMock()) as ensure:
            await self.run_with_pool(conn, bot.unsubscribe, 42)
        subscribe.assert_not_awaited()
        ensure.assert_not_awaited()
        executes = [call for call in conn.calls if call[0] == "execute"]
        self.assertEqual(len(executes), 1)
        sql = executes[0][1]
        self.assertIn("INSERT INTO subscribers (chat_id, daily) VALUES ($1, 0)", sql)
        self.assertIn("ON CONFLICT (chat_id) DO UPDATE SET daily=0", sql)
        self.assertNotIn("daily=1", sql)
        self.assertEqual(executes[0][2], (42,))
        self.assertEqual(conn.events, [])

    async def test_ensure_subscriber_does_not_activate_existing_user(self):
        conn = RecordingConn()
        await self.run_with_pool(conn, bot.ensure_subscriber, 42)
        sql = sql_of(conn.calls)
        # Новая запись явно создаётся не подписанной, без расчёта на DEFAULT.
        self.assertIn("INSERT INTO subscribers (chat_id, daily) VALUES ($1, 0) ON CONFLICT (chat_id) DO NOTHING", sql)
        self.assertNotIn("daily=1", sql)
        self.assertEqual(conn.events, [])

    async def test_settings_do_not_resubscribe_chat_with_daily_zero(self):
        cases = [
            (bot.set_lang, (42, "uk"), "UPDATE subscribers SET lang=$1 WHERE chat_id=$2"),
            (bot.set_tz, (42, "Europe/Kyiv", 0), "UPDATE subscribers SET tz=$1, offset_minutes=$2 WHERE chat_id=$3"),
            (bot.set_feedback_mode, (42, True), "UPDATE subscribers SET feedback_mode=$1 WHERE chat_id=$2"),
        ]
        for func, args, update_sql in cases:
            with self.subTest(func=func.__name__):
                conn = RecordingConn()
                with patch.object(bot, "subscribe", new=AsyncMock()) as subscribe, \
                        patch.object(bot, "ensure_subscriber", new=AsyncMock()) as ensure:
                    await self.run_with_pool(conn, func, *args)
                subscribe.assert_not_awaited()
                ensure.assert_awaited_once_with(42)
                sql = sql_of(conn.calls)
                self.assertIn(update_sql, sql)
                self.assertNotIn("daily=1", sql)
                self.assertNotIn("daily=0", sql)

    async def test_settings_for_new_user_do_not_subscribe(self):
        # Добровольная подписка: новая запись явно daily=0.
        ensure_conn = RecordingConn()
        await self.run_with_pool(ensure_conn, bot.ensure_subscriber, 42)
        self.assertEqual(
            sql_of(ensure_conn.calls),
            "INSERT INTO subscribers (chat_id, daily) VALUES ($1, 0) ON CONFLICT (chat_id) DO NOTHING",
        )
        for func, args in [
            (bot.set_lang, (42, "uk")),
            (bot.set_tz, (42, "Europe/Kyiv", 0)),
            (bot.set_feedback_mode, (42, True)),
        ]:
            with self.subTest(func=func.__name__):
                conn = RecordingConn()
                with patch.object(bot, "ensure_subscriber", new=AsyncMock()) as ensure, \
                        patch.object(bot, "subscribe", new=AsyncMock()) as subscribe:
                    await self.run_with_pool(conn, func, *args)
                ensure.assert_awaited_once_with(42)
                subscribe.assert_not_awaited()


# ------------------------------------------------- review: real webhook handler over HTTP
class WebhookHttpTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.feed = self.enterContext(patch.object(bot.dp, "feed_update", new=AsyncMock()))
        self.enterContext(patch.object(bot, "WEBHOOK_SECRET", "s3cret"))
        self.enterContext(patch.object(bot, "_shutting_down", False))
        app = web.Application()
        app.router.add_post("/webhook", bot.telegram_webhook)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()

    def payload(self):
        return {
            "update_id": 100,
            "message": {
                "message_id": 1,
                "date": 0,
                "chat": {"id": 1, "type": "private"},
                "text": "/start",
            },
        }

    async def test_missing_secret_returns_401(self):
        resp = await self.client.post("/webhook", json=self.payload())
        self.assertEqual(resp.status, 401)
        self.feed.assert_not_awaited()

    async def test_wrong_secret_returns_401(self):
        resp = await self.client.post(
            "/webhook", json=self.payload(),
            headers={"X-Telegram-Bot-Api-Secret-Token": "wrong"})
        self.assertEqual(resp.status, 401)
        self.feed.assert_not_awaited()

    async def test_correct_secret_processes_update(self):
        resp = await self.client.post(
            "/webhook", json=self.payload(),
            headers={"X-Telegram-Bot-Api-Secret-Token": "s3cret"})
        self.assertEqual(resp.status, 200)
        self.feed.assert_awaited_once()
        self.assertEqual(self.feed.await_args.args[1].update_id, 100)

    async def test_get_not_allowed(self):
        resp = await self.client.get("/webhook")
        self.assertEqual(resp.status, 405)


# ------------------------------------------------- review: parallel refresh after 60s
class RefreshParallelHttpTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        bot._last_refresh_monotonic = None
        bot._refresh_in_progress = False
        self.enterContext(patch.object(bot, "REFRESH_SECRET", "s3cret"))
        self.update = AsyncMock(return_value=make_result(7, reason="http"))
        self.enterContext(patch.object(bot, "update_rc_cache", self.update))
        app = web.Application()
        app.router.add_post("/refresh", bot.refresh_endpoint)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()

    async def asyncTearDown(self):
        await self.client.close()

    async def test_parallel_request_after_60s_returns_429(self):
        started = asyncio.Event()
        gate = asyncio.Event()

        async def slow(*, force=False, reason=None):
            started.set()
            await gate.wait()
            return make_result(7, reason="http")

        self.update.side_effect = slow
        values = iter([0.0, 100.0])
        fake_time = types.SimpleNamespace(monotonic=lambda: next(values))
        headers = {"X-Refresh-Token": "s3cret"}
        with patch.object(bot, "time", fake_time):
            first = asyncio.create_task(self.client.post("/refresh", headers=headers))
            await asyncio.wait_for(started.wait(), 2)
            self.assertEqual(bot._last_refresh_monotonic, 0.0)
            second = await self.client.post("/refresh", headers=headers)
            gate.set()
            first_resp = await first
        self.assertEqual(first_resp.status, 200)
        self.assertEqual(second.status, 429)
        self.assertEqual(second.headers.get("Retry-After"), "60")
        self.assertIn("refresh in progress", await second.text())
        self.assertFalse(bot._refresh_in_progress)


if __name__ == "__main__":
    unittest.main()
