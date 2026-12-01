"""Independent-process worker for the M-10 two-instance PostgreSQL test.

Each OS process creates its own PostgreSQL pool and runs one weekly digest.
No network calls are made: Telegram is stubbed and every accepted recipient is
appended to M10_OUT for the parent test to inspect.
"""

import asyncio
import json
import os
import sys
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
os.environ.update({
    "BOT_TOKEN": "123456:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "WEBHOOK_SECRET": "test_secret_value",
    "WEBHOOK_URL": "https://example.invalid/webhook",
    "DATABASE_URL": "postgresql://fake:fake@localhost:1/fake",
    "REFRESH_SECRET": "fake_refresh_secret",
    "ADMIN_CHAT_ID": "1",
})
import bot  # noqa: E402

import asyncpg  # noqa: E402


async def main():
    dsn = os.environ["M10_DSN"]
    key = os.environ["M10_WEEK_KEY"]
    clock = datetime.fromisoformat(os.environ["M10_CLOCK"])
    out = Path(os.environ["M10_OUT"])

    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock

    def record(chat_id, _text):
        with out.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"pid": os.getpid(), "chat_id": chat_id}) + "\n")

    ready = Path(os.environ["M10_READY"])
    go = Path(os.environ["M10_GO"])
    ready.write_text(str(os.getpid()), encoding="utf-8")
    while not go.exists():
        await asyncio.sleep(0.01)

    pool = await asyncpg.create_pool(
        dsn, min_size=1, max_size=5,
        server_settings={"search_path": "pg_catalog, public, pg_temp"},
    )
    try:
        bot.DB_POOL = pool
        with patch.object(bot, "datetime", FixedClock), \
                patch.object(bot, "_db_now", side_effect=lambda conn: clock), \
                patch.object(bot.bot, "send_message", new=AsyncMock(side_effect=record)):
            await bot.weekly_digest(key=key)
    finally:
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
