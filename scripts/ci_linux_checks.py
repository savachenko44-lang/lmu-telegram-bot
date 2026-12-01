#!/usr/bin/env python3
"""Linux CI checks for Stage 5C (used by .github/workflows/linux-check.yml).

Subcommands:
  preflight   assert exact fake credentials and strictly loopback test DSNs
  imports     prove bot.py and dependencies import when launched from scripts/
  wait-db     wait for the isolated PostgreSQL on 127.0.0.1:55432
  suite       full unittest suite; any skip is treated as a failure
  targeted    named Stage 5C broadcast-state / uncertain / webhook tests
  prepare-db  create the isolated SIGTERM database and the restricted app login
  sigterm     real SIGTERM to a separate bot process: startup, webhook, notify
  dns         separate known DNS/default-executor risk probe (informational)
  _worker     child process for sigterm/dns (not intended for manual use)

No production code is modified. The worker imports bot.py and calls the same
``bot._run_entry()`` that bot.py's ``__main__`` guard calls (the guard itself is
covered by Stage5cEntryPointFinalizationTests). Telegram, RaceControl and the
scheduler boundaries are stubbed; the only real network peer is the isolated
loopback PostgreSQL. Scripts never call GitHub Secrets or production services.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

import asyncpg

ROOT = Path(__file__).resolve().parents[1]
# unittest discovery imports test modules that do ``import bot``. When this
# script is launched from scripts/, the repository root is not on sys.path.
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
TESTS = ROOT / "tests"
MIGRATIONS = ROOT / "migrations"

DB_NAME = "lmu_sigterm_test"
DB_PASSWORD = "ci_only_password"  # fixed test value, not a production secret
NOTIFY_WEEK = "2026-11-24"
NOTIFY_KIND = "final_alert"
EXPECTED_ENV = {
    "BOT_TOKEN": "123456:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
    "WEBHOOK_SECRET": "test_secret_value",
    "WEBHOOK_URL": "https://example.invalid/webhook",
    "REFRESH_SECRET": "fake_refresh_secret",
    "ADMIN_CHAT_ID": "1",
    "DATABASE_URL": "postgresql://fake:fake@localhost:1/fake",
    "LMU_TEST_DATABASE_URL": (
        "postgresql://postgres:lmu_ci_test_password@127.0.0.1:55432/lmu_stage3_test"),
    "LMU_TEST_DB_CONFIRMED": "1",
}

TARGETED_TESTS = (
    "test_5c_h13_decode_error_is_uncertain_without_resend",
    "test_5c_sol_m04_signal_during_send_persists_confirmed_result",
    "test_5c_telegram_success_db_failure_keeps_uncertain_and_resumes_remainder",
    "test_5c_recheck_m10_active_webhook_over_real_http",
    "test_5c_recheck_c01_signal_during_final_sql_blocks_weekly",
    "test_5c_recheck_c01_signal_during_last_broadcast_sql",
)

SIGTERM_SCENARIOS = (
    {"name": "startup", "marker": "startup_stalled", "max_exit": 12.0},
    {"name": "webhook", "marker": "webhook_busy", "max_exit": 12.0},
    {"name": "notify", "marker": "send_started", "max_exit": 12.0},
)


# ---------------------------------------------------------------- environment

def admin_dsn() -> str:
    dsn = os.environ.get("LMU_TEST_DATABASE_URL", "")
    if not dsn:
        raise SystemExit("LMU_TEST_DATABASE_URL is required (isolated loopback DSN)")
    return dsn


def app_dsn() -> str:
    parsed = urlparse(admin_dsn())
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 55432
    return f"postgresql://lmu_bot_app:{DB_PASSWORD}@{host}:{port}/{DB_NAME}"


def sigterm_owner_dsn() -> str:
    """Owner connection to the same isolated database used by the bot worker."""
    return urlparse(admin_dsn())._replace(path=f"/{DB_NAME}").geturl()


def artifacts_dir() -> Path:
    configured = os.environ.get("LMU_CI_ARTIFACTS")
    path = Path(configured) if configured else Path(tempfile.gettempdir()) / "lmu-ci-artifacts"
    path.mkdir(parents=True, exist_ok=True)
    return path


def preflight() -> int:
    problems: list[str] = []

    def check(ok: bool, message: str) -> None:
        if not ok:
            problems.append(message)

    # Exact values, not "looks fake enough" heuristics.
    for key, expected in EXPECTED_ENV.items():
        check(os.environ.get(key) == expected, "%s must be the exact CI test value" % key)

    dsn = os.environ.get("LMU_TEST_DATABASE_URL", "")
    parsed = urlparse(dsn)
    prod = os.environ.get("DATABASE_URL", "")
    prod_parsed = urlparse(prod)
    check(parsed.hostname == "127.0.0.1", "test DSN host must be exactly 127.0.0.1")
    check(parsed.port == 55432, "test DSN port must be the dedicated 55432")
    check(parsed.path == "/lmu_stage3_test", "test DSN database must be lmu_stage3_test")
    check(prod_parsed.hostname == "localhost" and prod_parsed.port == 1,
          "DATABASE_URL must stay the dead loopback DSN localhost:1")
    check(prod != dsn, "DATABASE_URL must differ from the test DSN")
    for value in (dsn, prod, os.environ.get("WEBHOOK_URL", "")):
        check(not any(host in value.lower() for host in ("supabase", "render", "telegram")),
              "no production host is allowed in CI DSNs/URLs")
    check("example.invalid" in os.environ.get("WEBHOOK_URL", ""),
          "WEBHOOK_URL must be an .invalid test URL")

    if problems:
        for problem in problems:
            print("PREFLIGHT FAILURE: " + problem)
        return 1
    print("preflight: OK (exact fake credentials, loopback-only DSNs :55432 / :1)")
    return 0


def imports() -> int:
    """Prove bot.py and its dependencies import when launched from scripts/."""
    sys.path.insert(0, str(ROOT))
    try:
        import bot  # noqa: F401,E402 - explicit import check
        import db_schema  # noqa: F401,E402
        import aiohttp  # noqa: F401,E402
        import aiogram  # noqa: F401,E402
        import asyncpg  # noqa: F401,E402
    except Exception as exc:  # noqa: BLE001 - import check must report any failure
        print("imports: FAILED - %s: %s" % (type(exc).__name__, exc))
        return 1
    print("imports: OK (bot.py, db_schema.py, aiogram %s, aiohttp %s, asyncpg %s)"
          % (aiogram.__version__, aiohttp.__version__, asyncpg.__version__))
    return 0


# ------------------------------------------------------------------ database

async def _connect_with_retry(dsn: str, attempts: int = 80, delay: float = 0.5) -> None:
    last: Exception | None = None
    for _ in range(attempts):
        try:
            conn = await asyncpg.connect(dsn, timeout=2)
            try:
                return
            finally:
                await conn.close()
        except Exception as exc:  # noqa: BLE001 - startup wait, any failure is transient
            last = exc
            await asyncio.sleep(delay)
    raise RuntimeError("isolated PostgreSQL did not become ready: %s" % (last,))


def wait_db() -> int:
    asyncio.run(_connect_with_retry(admin_dsn()))
    print("wait-db: isolated PostgreSQL accepts connections")
    return 0


async def _prepare() -> None:
    dsn = admin_dsn()
    await _connect_with_retry(dsn)

    admin = await asyncpg.connect(dsn)
    try:
        await admin.execute(f"DROP DATABASE IF EXISTS {DB_NAME} WITH (FORCE)")
        await admin.execute(f"CREATE DATABASE {DB_NAME}")
    finally:
        await admin.close()

    owner = await asyncpg.connect(sigterm_owner_dsn())
    try:
        for name in ("001_stage3.sql", "002_stage5a.sql", "003_stage5b.sql"):
            await owner.execute((MIGRATIONS / name).read_text(encoding="utf-8"))
        # 002 creates the role as NOLOGIN; the CI fixture enables a fixed test password.
        await owner.execute(f"ALTER ROLE lmu_bot_app LOGIN PASSWORD '{DB_PASSWORD}'")
        # Same database, week and kind as the worker sends and the parent checks.
        await owner.execute(
            "INSERT INTO lmu_week_state (week_key, send_started_at) "
            "VALUES ($1, NOW() - INTERVAL '1 day') ON CONFLICT (week_key) DO NOTHING",
            NOTIFY_WEEK,
        )
        await owner.execute(
            "INSERT INTO lmu_admin_notification (week_key, kind, state, next_retry_at) "
            "VALUES ($1,$2,'pending',NULL) "
            "ON CONFLICT (week_key, kind) DO UPDATE SET state='pending', attempt_id=NULL, "
            "owner_id=NULL, lease_until=NULL, next_retry_at=NULL, error_code=NULL",
            NOTIFY_WEEK, NOTIFY_KIND,
        )
        await owner.execute(
            "INSERT INTO subscribers (chat_id, daily) VALUES (1, 1) "
            "ON CONFLICT (chat_id) DO NOTHING")
        await owner.execute(
            "INSERT INTO users (chat_id) VALUES (1) ON CONFLICT (chat_id) DO NOTHING")
        seeded = await owner.fetchval(
            "SELECT state FROM lmu_admin_notification WHERE week_key=$1 AND kind=$2",
            NOTIFY_WEEK, NOTIFY_KIND)
        if seeded != "pending":
            raise RuntimeError("notification seed failed: state=%r" % seeded)
    finally:
        await owner.close()


def prepare_db() -> int:
    asyncio.run(_prepare())
    print("prepare-db: %s ready with restricted lmu_bot_app login" % DB_NAME)
    return 0


async def _notification_state() -> dict[str, str | None]:
    """Read the notification row from the same isolated database as the worker."""
    conn = await asyncpg.connect(sigterm_owner_dsn())
    try:
        row = await conn.fetchrow(
            "SELECT current_database() AS database, state, error_code, lease_until "
            "FROM lmu_admin_notification WHERE week_key=$1 AND kind=$2",
            NOTIFY_WEEK, NOTIFY_KIND)
        return dict(row) if row else {}
    finally:
        await conn.close()


# --------------------------------------------------------------------- tests

def _discover() -> unittest.TestSuite:
    return unittest.defaultTestLoader.discover(
        start_dir=str(TESTS), pattern="test*.py", top_level_dir=str(TESTS))


def _flatten(suite: unittest.TestSuite):
    for item in suite:
        if isinstance(item, unittest.TestSuite):
            yield from _flatten(item)
        else:
            yield item


def _run_suite(suite: unittest.TestSuite, label: str) -> int:
    result = unittest.TextTestRunner(stream=sys.stdout, verbosity=2).run(suite)
    skipped = len(result.skipped)
    if skipped:
        print("%s: FAILED - %d skipped test(s) are not allowed" % (label, skipped))
    if not result.wasSuccessful():
        print("%s: FAILED - %d failures, %d errors"
              % (label, len(result.failures), len(result.errors)))
        return 1
    if skipped:
        return 1
    print("%s: OK - %d tests, 0 skipped" % (label, result.testsRun))
    return 0


def suite() -> int:
    return _run_suite(_discover(), "full suite")


def targeted() -> int:
    cases = list(_flatten(_discover()))
    selected = []
    for name in TARGETED_TESTS:
        found = [case for case in cases if case._testMethodName == name]
        if len(found) != 1:
            print("targeted: FAILED - expected exactly one test named %s, found %d"
                  % (name, len(found)))
            return 1
        selected.extend(found)
    return _run_suite(unittest.TestSuite(selected), "targeted Stage 5C checks")


# ------------------------------------------------------------- SIGTERM parent

def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _spawn(mode: str, marker_dir: Path, artifacts: Path, port: int | None = None):
    env = os.environ.copy()
    env.update({
        "LMU_CI_MODE": mode,
        "LMU_CI_MARKER_DIR": str(marker_dir),
        "LMU_CI_APP_DSN": app_dsn(),
        "LMU_CI_ADMIN_DSN": admin_dsn(),
        "PYTHONUNBUFFERED": "1",
    })
    if port is not None:
        env["LMU_CI_PORT"] = str(port)
    log_path = artifacts / ("sigterm_%s.log" % mode)
    log = log_path.open("w", encoding="utf-8")
    proc = subprocess.Popen(
        [sys.executable, str(Path(__file__).resolve()), "_worker"],
        cwd=str(ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    return proc, log, log_path


def _wait_marker(marker_dir: Path, name: str, proc: subprocess.Popen, timeout: float) -> str:
    path = marker_dir / name
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            return path.read_text(encoding="utf-8").strip()
        code = proc.poll()
        if code is not None:
            raise RuntimeError("worker exited before %s (code %s)" % (name, code))
        time.sleep(0.02)
    raise TimeoutError("worker did not write %s within %.1f s" % (name, timeout))


def _post_webhook(port: int, result: dict) -> None:
    request = urllib.request.Request(
        "http://127.0.0.1:%d/webhook" % port, data=b"{}",
        headers={"Content-Type": "application/json",
                 "X-Telegram-Bot-Api-Secret-Token": "test_secret_value"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            result["status"] = response.status
    except Exception as exc:  # noqa: BLE001 - reported to the parent check
        result["error"] = repr(exc)


def _wait_listener(port: int, proc: subprocess.Popen, timeout: float = 15) -> None:
    """Poll loopback TCP until the bot's HTTP site actually accepts a connection."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.5):
                return
        except (ConnectionRefusedError, OSError):
            if proc.poll() is not None:
                raise RuntimeError("worker exited before the webhook listener was ready")
            time.sleep(0.02)
    raise TimeoutError("webhook listener did not accept connections within %.1f s" % timeout)


def _assert_port_closed(port: int) -> None:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            raise RuntimeError("webhook listener still open after process exit")
    except (ConnectionRefusedError, OSError):
        return


def _worker_exit_data(marker_dir: Path) -> dict:
    path = marker_dir / "worker_exit"
    if not path.exists():
        raise RuntimeError("worker did not report its internal exit timing")
    return json.loads(path.read_text(encoding="utf-8"))


def _run_scenario(spec: dict, artifacts: Path, results: dict) -> None:
    name = spec["name"]
    marker_dir = Path(tempfile.mkdtemp(prefix="lmu-ci-%s-" % name, dir=str(artifacts)))
    port = _free_port() if name == "webhook" else None
    proc, log, log_path = _spawn(name, marker_dir, artifacts, port)
    http: dict = {}
    thread: threading.Thread | None = None
    try:
        if name == "webhook":
            # The set_webhook marker follows site.start(); confirm the socket too
            # before sending the real HTTP request.
            _wait_marker(marker_dir, "webhook_ready", proc, timeout=90)
            _wait_listener(port, proc)
            thread = threading.Thread(target=_post_webhook, args=(port, http), daemon=True)
            thread.start()

        phase = _wait_marker(marker_dir, spec["marker"], proc, timeout=90)
        if name == "notify":
            if not (marker_dir / "notify_started").exists():
                raise RuntimeError("notification task did not start")
            database = (marker_dir / "notify_db").read_text(encoding="utf-8").strip()
            if database != DB_NAME:
                raise RuntimeError("notification worker used %r, expected %r" % (database, DB_NAME))

        sent_at = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        if name in ("webhook", "notify"):
            # Let the in-flight handler / sender finish so HTTP cleanup and
            # Telegram cleanup can complete inside the shared shutdown budget.
            time.sleep(0.25)
            (marker_dir / "release").write_text("1", encoding="utf-8")
        try:
            returncode = proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
            raise RuntimeError("%s: process did not exit within 20 s after SIGTERM" % name)
        elapsed = time.monotonic() - sent_at
        if thread is not None:
            thread.join(timeout=10)

        data = _worker_exit_data(marker_dir)
        internal = float(data["internal_elapsed"])
        if returncode != 0:
            raise RuntimeError("%s: worker exited with code %s (see %s)"
                               % (name, returncode, log_path))
        if not 0 < elapsed <= spec["max_exit"]:
            raise RuntimeError("%s: %.3f s from SIGTERM to process exit exceeds %.1f s"
                               % (name, elapsed, spec["max_exit"]))

        measurement = {
            "phase": phase,
            "sigterm_to_exit_seconds": round(elapsed, 3),
            "worker_internal_seconds": round(internal, 3),
            "returncode": returncode,
            "log": str(log_path),
        }
        if name == "webhook":
            if thread.is_alive():
                raise RuntimeError("webhook HTTP client did not finish")
            if http.get("error") or http.get("status") != 200:
                raise RuntimeError("active webhook request failed: %r" % http)
            _assert_port_closed(port)
            measurement["http_status"] = http["status"]
            measurement["listener_closed"] = True
        if name == "notify":
            count_path = marker_dir / "send_count"
            count = len(count_path.read_text(encoding="utf-8").splitlines()) if count_path.exists() else 0
            row = asyncio.run(_notification_state())
            if count != 1:
                raise RuntimeError("expected exactly one send attempt, observed %d" % count)
            if not row or row.get("database") != DB_NAME:
                raise RuntimeError("checked database %r, expected %r" % (row, DB_NAME))
            # The in-flight send is released after SIGTERM, so the deterministic
            # final state is delivered with the lease cleared and no error.
            if (row.get("state") != "delivered" or row.get("lease_until") is not None
                    or row.get("error_code") is not None):
                raise RuntimeError("unexpected final notification state: %r" % row)
            measurement["send_attempts"] = count
            measurement["notification_state"] = row.get("state")
            measurement["notification_db"] = row.get("database")

        results[name] = measurement
        print("SIGTERM %-7s: %.3f s from signal to process exit "
              "(worker internal %.3f s, rc=%s)" % (name, elapsed, internal, returncode))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        log.close()


def sigterm() -> int:
    artifacts = artifacts_dir()
    results: dict = {}
    try:
        for spec in SIGTERM_SCENARIOS:
            _run_scenario(spec, artifacts, results)
    finally:
        (artifacts / "sigterm_results.json").write_text(
            json.dumps(results, indent=2), encoding="utf-8")
        _write_summary("SIGTERM timings (separate bot process)", results)
    return 0


def dns() -> int:
    artifacts = artifacts_dir()
    marker_dir = Path(tempfile.mkdtemp(prefix="lmu-ci-dns-", dir=str(artifacts)))
    proc, log, log_path = _spawn("dns", marker_dir, artifacts)
    results: dict = {}
    try:
        _wait_marker(marker_dir, "dns_started", proc, timeout=90)
        # The resolver runs in the default executor: wait until it has actually
        # started before signalling, otherwise the probe measures nothing.
        _wait_marker(marker_dir, "resolver_entered", proc, timeout=90)
        sent_at = time.monotonic()
        proc.send_signal(signal.SIGTERM)
        try:
            returncode = proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
            raise RuntimeError("dns: process did not exit within 20 s after SIGTERM")
        elapsed = time.monotonic() - sent_at
        data = _worker_exit_data(marker_dir)
        internal = float(data["internal_elapsed"] or 0.0)
        if returncode != 0:
            raise RuntimeError("dns: worker exited with code %s (see %s)" % (returncode, log_path))
        if elapsed > 15:
            raise RuntimeError("dns: process exit took %.3f s - infrastructure failure" % elapsed)
        delay_observed = elapsed > internal + 0.15
        results["dns_executor"] = {
            "sigterm_to_exit_seconds": round(elapsed, 3),
            "worker_internal_seconds": round(internal, 3),
            "executor_delay_observed": delay_observed,
            "log": str(log_path),
        }
        if delay_observed:
            print("KNOWN RISK REPRODUCED (DNS/default executor): entry returned in %.3f s, "
                  "process exited %.3f s after SIGTERM (delta %.3f s). Not fixed in this scope."
                  % (internal, elapsed, elapsed - internal))
        else:
            print("KNOWN RISK NOT OBSERVED in this run (delta %.3f s <= 0.15 s): "
                  "informational only, not a failure." % (elapsed - internal))
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        log.close()
        (artifacts / "dns_result.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
        _write_summary("Known DNS/executor risk (informational)", results)
    return 0


def _write_summary(title: str, results: dict) -> None:
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if not summary or not results:
        return
    with open(summary, "a", encoding="utf-8") as handle:
        handle.write("\n### %s\n\n| check | SIGTERM → exit (s) | worker internal (s) |\n" % title)
        handle.write("|---|---:|---:|\n")
        for name, data in results.items():
            handle.write("| %s | %.3f | %.3f |\n" % (
                name, data["sigterm_to_exit_seconds"], data["worker_internal_seconds"]))


# -------------------------------------------------------------- worker child

def _worker() -> int:
    mode = os.environ["LMU_CI_MODE"]
    marker_dir = Path(os.environ["LMU_CI_MARKER_DIR"])
    port = os.environ.get("LMU_CI_PORT", "18080")
    os.environ.update({
        "BOT_TOKEN": "123456:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
        "WEBHOOK_SECRET": "test_secret_value",
        "WEBHOOK_URL": "https://example.invalid/webhook",
        "REFRESH_SECRET": "fake_refresh_secret",
        "ADMIN_CHAT_ID": "1",
        "DATABASE_URL": os.environ["LMU_CI_APP_DSN"],
        "DATA_DIR": str(marker_dir / "data"),
        "PORT": port,
    })
    os.environ.pop("DISABLE_AUTO_DIGEST", None)
    sys.path.insert(0, str(ROOT))

    import bot  # noqa: E402 - environment must be prepared before import
    from unittest.mock import AsyncMock, MagicMock  # noqa: E402

    def mark(name: str, text: str = "") -> None:
        (marker_dir / name).write_text(text or str(os.getpid()), encoding="utf-8")

    stop_path = marker_dir / "stop_time"
    real_request_stop = bot._request_stop

    def timed_stop(*_args) -> None:
        if not stop_path.exists():
            stop_path.write_text(repr(time.monotonic()), encoding="utf-8")
        real_request_stop()

    bot._request_stop = timed_stop

    async def ok(*_args, **_kwargs):
        return True

    # No Telegram, RaceControl or scheduler activity in the child process.
    bot.bot.delete_my_commands = ok
    bot.bot.set_my_commands = ok
    bot.bot.set_webhook = ok
    bot.bot.send_message = ok
    bot.bot.send_document = ok
    bot.update_rc_cache = AsyncMock(return_value=None)
    bot.scheduler = MagicMock()

    if mode == "startup":
        async def stalled_startup():
            mark("startup_stalled")
            await asyncio.Event().wait()

        bot.restore_schedule_from_db = stalled_startup

    elif mode == "webhook":
        from aiohttp import web  # noqa: E402

        async def ready_webhook(*_args, **_kwargs):
            mark("webhook_ready")
            return True

        async def busy_webhook(_request):
            mark("webhook_busy")
            while not (marker_dir / "release").exists():
                await asyncio.sleep(0.01)
            return web.Response(text="ok")

        bot.bot.set_webhook = ready_webhook
        bot.telegram_webhook = busy_webhook

    elif mode == "notify":
        async def slow_send(_chat_id, _text, *_args, **_kwargs):
            with (marker_dir / "send_count").open("a", encoding="utf-8") as handle:
                handle.write("x\n")
            mark("send_started")
            while not (marker_dir / "release").exists():
                await asyncio.sleep(0.01)
            return None

        async def trigger_notification():
            await asyncio.sleep(0.2)
            if bot.DB_POOL is None:
                raise RuntimeError("notification started without the isolated database")
            database = await bot.DB_POOL.fetchval("SELECT current_database()")
            mark("notify_db", database)
            if database != DB_NAME:
                raise RuntimeError("notification worker used %r, expected %r" % (database, DB_NAME))
            mark("notify_started")
            await bot.deliver_admin_notifications()

        async def set_webhook_and_notify(*_args, **_kwargs):
            asyncio.create_task(trigger_notification())
            return True

        bot.bot.set_webhook = set_webhook_and_notify
        bot.bot.send_message = slow_send

    elif mode == "dns":
        async def dns_main():
            bot._shutting_down = False
            bot._shutdown_deadline = None
            bot._stop_event = asyncio.Event()
            loop = asyncio.get_running_loop()
            try:
                loop.add_signal_handler(signal.SIGTERM, bot._request_stop)
                loop.add_signal_handler(signal.SIGINT, bot._request_stop)
            except (NotImplementedError, RuntimeError, ValueError):
                for sig in (signal.SIGTERM, signal.SIGINT):
                    try:
                        signal.signal(sig, bot._request_stop)
                    except Exception:  # noqa: BLE001 - same fallback as bot.main()
                        pass

            def slow_resolver(*_args, **_kwargs):
                mark("resolver_entered")
                time.sleep(0.65)
                return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))]

            # Python 3.11's loop.getaddrinfo() calls socket.getaddrinfo in the
            # default executor. A real task awaits it; the parent waits for
            # resolver_entered before SIGTERM so the delay is in flight.
            # No real DNS lookup is made by this patched resolver.
            socket.getaddrinfo = slow_resolver
            asyncio.create_task(loop.getaddrinfo("slow.invalid", 443))
            mark("dns_started")
            await bot._stop_event.wait()

        bot.main = dns_main

    else:
        raise SystemExit("unknown LMU_CI_MODE: %r" % mode)

    mark("ready")
    started = time.monotonic()
    try:
        bot._run_entry()
    finally:
        stopped = float(stop_path.read_text(encoding="utf-8")) if stop_path.exists() else None
        finished = time.monotonic()
        (marker_dir / "worker_exit").write_text(json.dumps({
            "mode": mode,
            "pid": os.getpid(),
            "entry_elapsed": round(finished - started, 6),
            "internal_elapsed": round(finished - stopped, 6) if stopped else None,
        }), encoding="utf-8")
    return 0


# ----------------------------------------------------------------------- main

def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for command in ("preflight", "imports", "wait-db", "suite", "targeted",
                    "prepare-db", "sigterm", "dns", "_worker"):
        sub.add_parser(command)
    args = parser.parse_args()
    handlers = {
        "preflight": preflight,
        "imports": imports,
        "wait-db": wait_db,
        "suite": suite,
        "targeted": targeted,
        "prepare-db": prepare_db,
        "sigterm": sigterm,
        "dns": dns,
        "_worker": _worker,
    }
    return handlers[args.command]()


if __name__ == "__main__":
    raise SystemExit(main())
