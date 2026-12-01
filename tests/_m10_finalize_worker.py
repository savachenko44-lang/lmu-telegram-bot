"""M-10 worker: runs the real entry point (_run_entry, bounded event-loop
finalization) with a leftover task that suppresses repeated CancelledError,
then exits.

The parent process measures the time from the GO signal (readiness confirmed)
to actual process exit. This excludes interpreter startup / import overhead
from the shutdown budget.

Modes (via M10_FINALIZE_MODE env):
  baseline   - import bot and exit immediately after READY; measures
               interpreter+import overhead only.
  finalize   - run bot._run_entry(): fixed bounded finalization.
  finalize-old - run asyncio.run(bot._bot_main()): old unbounded finalization
               via M10_FORCE_OLD_ENTRY; the process hangs (used to prove the
               test detects the defect.
   import-error - exit before READY: must be reported as a worker failure, not
                as detection of the old defect.
"""

import asyncio
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

os.environ.setdefault("BOT_TOKEN", "123456:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA")
os.environ.setdefault("WEBHOOK_URL", "https://example.invalid/webhook")
os.environ.setdefault("WEBHOOK_SECRET", "test_secret_value")
os.environ.setdefault("DATABASE_URL", "postgresql://fake:fake@localhost:1/fake")
os.environ.setdefault("REFRESH_SECRET", "fake_refresh_secret")
os.environ.setdefault("ADMIN_CHAT_ID", "1")

import bot  # noqa: E402

# Bounded shutdown for the regression: the old entry point hangs here.
bot.SHUTDOWN_BUDGET_SECONDS = 0.05
bot.SHUTDOWN_GRACE_SECONDS = 0.01

MODE = os.environ.get("M10_FINALIZE_MODE", "finalize")
READY = Path(os.environ["M10_FINALIZE_READY"])
GO = Path(os.environ["M10_FINALIZE_GO"])
EXIT = Path(os.environ["M10_FINALIZE_EXIT"])


async def stubborn():
    """A leftover task that suppresses every cancellation attempt.

    Repeated CancelledError is caught and the task keeps running: this is
    what made asyncio.run() finalization wait unboundedly.
    """
    try:
        await asyncio.Event().wait()
    except asyncio.CancelledError:
        while True:
            try:
                await asyncio.sleep(0.3)
            except asyncio.CancelledError:
                continue


async def fake_main():
    """Fast stand-in of main(): wait for stop, then return so _bot_main()
    finalizes leftovers at entry-point level."""
    bot._shutting_down = False
    bot._shutdown_deadline = None
    bot._stop_event = asyncio.Event()
    bot._app_runner = None
    bot.DB_POOL = None
    asyncio.create_task(stubborn())
    loop = asyncio.get_running_loop()
    loop.call_later(0.02, bot._request_stop)
    await bot._stop_event.wait()


bot.main = fake_main

if MODE == "import-error":
    # Simulated startup failure: never counts as detection of the old defect.
    raise SystemExit("simulated import failure")

# Confirm readiness *after* import so the parent can exclude startup overhead.
READY.write_text(str(os.getpid()), encoding="utf-8")

# Wait for the parent's GO signal before starting shutdown measurement.
# Blocking sleep is fine here: we are in a synchronous top-level context.
while not GO.exists():
    time.sleep(0.01)

started = time.monotonic()
if MODE == "baseline":
    pass
elif MODE == "finalize":
    # _run_entry() manages its own event loop; call it from sync context.
    bot._run_entry()
elif MODE == "finalize-old":
    # Old defect: asyncio.run() finalization gathers leftover tasks without
    # any deadline -> the stubborn task blocks process exit unboundedly.
    if os.environ.get("M10_FORCE_OLD_ENTRY", "0") == "1":
        asyncio.run(bot._bot_main())
    else:
        bot._run_entry()
else:
    raise SystemExit("unknown M10_FINALIZE_MODE: %r" % (MODE,))
EXIT.write_text("%.6f" % (time.monotonic() - started), encoding="utf-8")
