"""Stage 5A regression tests for the Telegram webhook and handlers."""

import asyncio
import importlib.metadata
import os
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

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


def message_update(update_id, text, *, chat_id=1, chat_type="private", sender_id=1, message_id=None):
    message = {
        "message_id": update_id if message_id is None else message_id,
        "date": 1760000000,
        "chat": {"id": chat_id, "type": chat_type},
        "text": text,
    }
    if sender_id is not None:
        message["from"] = {"id": sender_id, "is_bot": False, "first_name": "Sender"}
    return {"update_id": update_id, "message": message}


def callback_update(update_id, data, *, chat_id=1, chat_type="private", sender_id=1,
                    accessible=True, has_message=True):
    message = message_update(77, "Menu", chat_id=chat_id, chat_type=chat_type)["message"]
    message["from"] = {"id": 123456, "is_bot": True, "first_name": "Bot"}
    if not accessible:
        message = {key: message[key] for key in ("message_id", "chat")}
        message["date"] = 0
    callback = {
        "id": f"callback-{update_id}", "data": data, "chat_instance": "local",
        "from": {"id": sender_id, "is_bot": False, "first_name": "Sender"},
    }
    if has_message:
        callback["message"] = message
    else:
        callback["inline_message_id"] = "inline-id"
    return {"update_id": update_id, "callback_query": callback}


class DependencyTests(unittest.TestCase):
    def test_installed_and_pinned_aiohttp_include_both_security_fixes(self):
        versions = (Path(__file__).resolve().parents[1] / "requirements.txt").read_text()
        pinned, = [line.split("==")[1] for line in versions.splitlines() if line.startswith("aiohttp==")]
        for version in (pinned, importlib.metadata.version("aiohttp")):
            release = tuple(map(int, version.split(".")))
            # CVE-2025-69223 / GHSA-6mq8-rvhq-8wgg; CVE-2026-54273 / GHSA-4fvr-rgm6-gqmc.
            self.assertGreaterEqual(release, (3, 13, 3))
            self.assertGreaterEqual(release, (3, 14, 1))


class SenderIdTests(unittest.IsolatedAsyncioTestCase):
    async def test_admin_sender_rejects_chat_only_match(self):
        chat = SimpleNamespace(id=1, type="private")
        for user in (None, SimpleNamespace(id=999, is_bot=False), SimpleNamespace(id=1, is_bot=True)):
            self.assertFalse(bot._is_admin_sender(SimpleNamespace(chat=chat, from_user=user)))

    async def test_admin_sender_accepts_matching_user(self):
        msg = SimpleNamespace(chat=SimpleNamespace(id=1, type="private"),
                              from_user=SimpleNamespace(id=1, is_bot=False))
        self.assertTrue(bot._is_admin_sender(msg))
        msg.sender_chat = msg.chat
        self.assertFalse(bot._is_admin_sender(msg))

    async def test_notifications_offer_no_admin_controls_without_a_private_admin(self):
        with patch.object(bot, "DB_POOL", object()):
            for admin in (None, "-100", "invalid"):
                with self.subTest(admin=admin), patch.object(bot, "ADMIN_CHAT_ID", admin):
                    self.assertIsNone(await bot._admin_keyboard("2026-12-01", "not_started"))


class DedupMiddlewareTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        bot._SEEN_UPDATE_IDS.clear()
        bot._IN_FLIGHT_UPDATES.clear()

    async def test_out_of_order_updates_are_not_dropped(self):
        handler = AsyncMock(return_value="ok")
        first = MagicMock()
        first.update_id = 5
        second = MagicMock()
        second.update_id = 3
        self.assertEqual(await bot.dedup_middleware(handler, first, {}), "ok")
        self.assertEqual(await bot.dedup_middleware(handler, second, {}), "ok")
        self.assertEqual(handler.await_count, 2)

    async def test_duplicate_update_is_skipped(self):
        handler = AsyncMock(return_value="ok")
        event = MagicMock()
        event.update_id = 7
        self.assertEqual(await bot.dedup_middleware(handler, event, {}), "ok")
        self.assertIsNone(await bot.dedup_middleware(handler, event, {}))
        self.assertEqual(handler.await_count, 1)

    async def test_seen_id_expires_before_telegram_can_reset_its_sequence(self):
        handler = AsyncMock()
        event = SimpleNamespace(update_id=9)
        with patch.object(bot, "time", SimpleNamespace(monotonic=lambda: 0)):
            await bot.dedup_middleware(handler, event, {})
        with patch.object(bot, "time", SimpleNamespace(monotonic=lambda: 7 * 86400)):
            await bot.dedup_middleware(handler, event, {})
        self.assertEqual(handler.await_count, 2)


class WebhookTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        bot._SEEN_UPDATE_IDS.clear()
        bot._IN_FLIGHT_UPDATES.clear()
        self.enterContext(patch.object(bot, "_shutting_down", False))
        self.enterContext(patch.object(bot, "track_user", new=AsyncMock()))
        self.enterContext(patch.object(bot, "get_lang", new=AsyncMock(return_value="en")))
        self.telegram = self.enterContext(patch.object(bot.Bot, "__call__", new=AsyncMock()))
        app = web.Application()
        app.router.add_post("/webhook", bot.telegram_webhook)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    async def post(self, payload):
        response = await self.client.post("/webhook", json=payload,
                                          headers={"X-Telegram-Bot-Api-Secret-Token": bot.WEBHOOK_SECRET})
        return response.status

    async def test_admin_commands_reject_group_and_missing_or_different_sender(self):
        send_panel = self.enterContext(patch.object(bot, "_send_admin_panel", new=AsyncMock()))
        enqueue = self.enterContext(patch.object(bot, "_enqueue_admin_action", new=AsyncMock()))
        get_me = self.enterContext(patch.object(bot.bot, "get_me", new=AsyncMock()))
        update_id = 50
        for command in ("admin", "health", "refresh", "broadcast text"):
            for context in ({"chat_id": -100, "chat_type": "supergroup"}, {"sender_id": None},
                            {"sender_id": 2}, {"chat_id": 2}):
                with self.subTest(command=command, context=context):
                    update_id += 1
                    self.assertEqual(await self.post(message_update(update_id, f"/{command}", **context)), 200)
        send_panel.assert_not_awaited()
        enqueue.assert_not_awaited()
        get_me.assert_not_awaited()
        self.telegram.assert_not_awaited()

    async def test_all_admin_callbacks_require_a_matching_accessible_private_chat(self):
        for name in ("_send_admin_panel", "_enqueue_admin_action", "_accept_confirm", "_admin_panel_render",
                     "_admin_users_metrics", "_admin_digest_metrics", "_admin_schedule_metrics",
                     "_admin_system_metrics", "_notification_state"):
            mock = self.enterContext(patch.object(bot, name, new=AsyncMock()))
            self.addCleanup(mock.assert_not_awaited)
        update_id = 100
        for data in ("menu:admin", "admin:refresh", "admin:broadcast", "admin:health", "admin:panel",
                     "admin:users", "admin:digest", "admin:schedule", "admin:system", "admin:back",
                     "adm:st", "adm:st:token", "adm:rs:token"):
            for context in ({"chat_id": -100, "chat_type": "supergroup"}, {"sender_id": 9},
                            {"has_message": False}, {"accessible": False}, {"chat_id": 9}):
                with self.subTest(data=data, context=context):
                    update_id += 1
                    self.assertEqual(await self.post(callback_update(update_id, data, **context)), 200)
        self.telegram.assert_not_awaited()

    async def test_admin_menu_uses_the_callback_sender_not_the_bot_message_author(self):
        with patch.object(bot, "_send_admin_panel", new=AsyncMock()) as send_panel:
            self.assertEqual(await self.post(callback_update(42, "menu:admin")), 200)
        send_panel.assert_awaited_once()
        self.assertTrue(send_panel.await_args.args[0].from_user.is_bot)

    async def test_webhook_and_concurrent_duplicate_are_not_acked_before_subscription_commit(self):
        started = asyncio.Event()
        release = asyncio.Event()
        write = AsyncMock()

        async def fail_write(*args):
            started.set()
            await release.wait()
            raise asyncpg.PostgresConnectionError("local test")

        write.side_effect = fail_write
        with patch.object(bot, "set_subscription_from_update", write):
            payload = message_update(200, "/subscribe")
            request = asyncio.create_task(self.post(payload))
            try:
                await asyncio.wait_for(started.wait(), 2)
                self.assertFalse(request.done())
                self.assertEqual(await self.post(payload), 503)
            finally:
                release.set()
            self.assertEqual(await request, 503)
            self.telegram.assert_not_awaited()
            write.side_effect = None
            write.return_value = True
            self.assertEqual(await self.post(payload), 200)
            self.assertEqual(await self.post(payload), 200)
        self.assertEqual(write.await_count, 2)
        write.assert_awaited_with(1, 1, 200)

    async def test_callback_and_unsubscribe_retry_when_the_database_write_fails(self):
        for payload in (message_update(500, "/unsubscribe"), callback_update(501, "menu:unsub"),
                        callback_update(502, "menu:sub")):
            with self.subTest(payload=payload):
                self.telegram.reset_mock()
                write = AsyncMock(side_effect=[asyncpg.PostgresConnectionError("local test"), True])
                with patch.object(bot, "set_subscription_from_update", write):
                    self.assertEqual(await self.post(payload), 503)
                    self.telegram.assert_not_awaited()
                    self.assertEqual(await self.post(payload), 200)
                self.assertEqual(write.await_count, 2)

    async def test_timing_out_cancels_the_handler_and_allows_retry(self):
        async def slow_write(*args):
            await asyncio.Event().wait()

        payload = message_update(601, "/subscribe")
        write = AsyncMock(side_effect=slow_write)
        with patch.object(bot, "set_subscription_from_update", write), \
                patch.object(bot, "WEBHOOK_TIMEOUT_SECONDS", 0.1):
            self.assertEqual(await self.post(payload), 503)
            self.assertNotIn(601, bot._IN_FLIGHT_UPDATES)
            write.side_effect = None
            write.return_value = True
            self.assertEqual(await self.post(payload), 200)


class SubscribeErrorTests(unittest.IsolatedAsyncioTestCase):
    async def test_subscribe_failure_does_not_expose_exception(self):
        msg = MagicMock()
        msg.chat.id = 42
        msg.answer = AsyncMock()
        with patch.object(bot, "subscribe", new=AsyncMock(side_effect=RuntimeError("secret db details"))):
            await bot.cmd_subscribe(msg)
        text = msg.answer.await_args.args[0]
        self.assertNotIn("secret db details", text)
        self.assertIn("try again", text.lower())


class BroadcastRefreshTests(unittest.IsolatedAsyncioTestCase):
    async def test_broadcast_skips_unsubscribed_recipient(self):
        sent = AsyncMock()
        subs = AsyncMock(return_value=[(2,), (3,), (4,)])
        # Two checks per recipient: once at loop start and once right before Telegram.
        check = AsyncMock(side_effect=[False, True, True, True,
                                       asyncpg.PostgresConnectionError("local test")])
        with patch.object(bot, "all_subscribers", subs), \
                patch.object(bot, "is_subscribed", check), \
                patch.object(bot.bot, "send_message", sent), \
                patch.object(bot.asyncio, "sleep", new=AsyncMock()):
            await bot._broadcast("hello", AsyncMock())
        sent.assert_awaited_once_with(3, "hello")


if __name__ == "__main__":
    unittest.main()
