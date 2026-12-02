import os
import json
import asyncio
import re
import copy
import hashlib
import hmac
import logging
import signal
import tempfile
import time
import uuid
from collections import OrderedDict
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from enum import Enum
from functools import wraps
from pathlib import Path
from zoneinfo import ZoneInfo
try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

import asyncpg
import httpx
from bs4 import BeautifulSoup
from aiohttp import web
from aiogram import Bot, Dispatcher, types, F
from aiogram.types import InlineQueryResultArticle, InputTextMessageContent, BufferedInputFile
from aiogram.types import BotCommand, BotCommandScopeChat
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.filters import Command
from aiogram.webhook.aiohttp_server import setup_application
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramEntityTooLarge,
    TelegramForbiddenError,
    TelegramMigrateToChat,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
    TelegramUnauthorizedError,
    ClientDecodeError,
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler

from db_schema import SchemaError, validate_app_schema

logger = logging.getLogger("lmu_bot")

TOKEN = os.getenv("BOT_TOKEN")
WEBHOOK_URL = os.getenv("WEBHOOK_URL")
PORT = int(os.getenv("PORT", "10000"))
DATABASE_URL = os.getenv("DATABASE_URL")
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID")
REFRESH_SECRET = os.getenv("REFRESH_SECRET")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET")
_WEBHOOK_SECRET_RE = re.compile(r"^[A-Za-z0-9_-]{1,256}$")
_ADMIN_CHAT_ID_RE = re.compile(r"^[1-9][0-9]{0,15}$")

if not TOKEN:
    raise SystemExit("BOT_TOKEN is not set")


def validate_config() -> None:
    if not WEBHOOK_URL or not WEBHOOK_SECRET:
        raise SystemExit("WEBHOOK_URL and WEBHOOK_SECRET are required")
    if WEBHOOK_SECRET and not _WEBHOOK_SECRET_RE.fullmatch(WEBHOOK_SECRET):
        raise SystemExit("WEBHOOK_SECRET must match ^[A-Za-z0-9_-]{1,256}$")
    if not DATABASE_URL:
        raise SystemExit("DATABASE_URL is required")
    if not REFRESH_SECRET:
        raise SystemExit("REFRESH_SECRET is required")
    if not ADMIN_CHAT_ID or not _ADMIN_CHAT_ID_RE.fullmatch(str(ADMIN_CHAT_ID)):
        raise SystemExit("ADMIN_CHAT_ID must be a positive numeric private chat id")


DATA_DIR = Path(os.getenv("DATA_DIR", str(Path(__file__).parent / "data")))
SCHEDULE_PATH = Path(__file__).parent / "data" / "schedule.json"
RC_CACHE_PATH = DATA_DIR / "rc_schedule.json"
WEEK_CONTROL_PATH = DATA_DIR / "week_control.json"
RC_URL = "https://racecontrol.gg"

# Stage 2 константы
DAILY_HORIZON_PAST_DAYS = 2
DAILY_HORIZON_FUTURE_DAYS = 14
DAILY_RETRY_MINUTES = 10
DAILY_MAX_ATTEMPTS = 3
WEEKLY_RETRY_MINUTES = 15
WEEKLY_SEND_PAUSE_SECONDS = 0.05
WEEKLY_WINDOW_HOURS = 6
WEEKLY_PREPARE_HOUR = 10
WEEKLY_PREPARE_MINUTE = 25
WEEK_CONTROL_HOUR = 10
WEEKLY_DIGEST_MINUTE = 30
UPDATE_MIN_INTERVAL_SECONDS = 3600

# Stage 3
DB_INIT_MAX_ATTEMPTS = 5
DB_INIT_TOTAL_BUDGET = 31.0
DB_INIT_ATTEMPT_TIMEOUT = 10.0
DB_INIT_BACKOFF = (1, 2, 4, 8)
STAGE3_VERSION = "stage3-1"
APP_VERSION = "stage5c"
OWNER_ID = uuid.uuid4().hex
WEEKLY_MANUAL_START_AT = "manual_start"
WEEKLY_MANUAL_RESUME_AT = "manual_resume"
RECIPIENT_MAX_ATTEMPTS = 4
RECIPIENT_RETRY_MINUTES = (1, 5, 15)
JOB_LEASE_MINUTES = 3
RECIPIENT_LEASE_MINUTES = 2
ADMIN_NOTIFY_LEASE_MINUTES = 2
HEARTBEAT_SECONDS = 30
SYSTEM_FAILURE_LIMIT = 10
CONFIRM_TOKEN_TTL_SECONDS = 300
SHUTDOWN_BUDGET_SECONDS = 25.0
SHUTDOWN_GRACE_SECONDS = 5.0
REAL_GET_RUNNING_LOOP = asyncio.get_running_loop
REAL_WAIT_FOR = asyncio.wait_for
REAL_SLEEP = asyncio.sleep
REAL_ALL_TASKS = asyncio.all_tasks
REAL_CURRENT_TASK = asyncio.current_task
REAL_GATHER = asyncio.gather
REAL_CANCELLED_ERROR = asyncio.CancelledError
REAL_WAIT = asyncio.wait
REAL_ENSURE_FUTURE = asyncio.ensure_future
REAL_FIRST_COMPLETED = asyncio.FIRST_COMPLETED

bot = Bot(token=TOKEN)
dp = Dispatcher()


def _sender_id(obj) -> int | None:
    """Return the ID of the actual human sender."""
    user = getattr(obj, "from_user", None)
    uid = getattr(user, "id", None)
    if type(uid) is int and uid > 0 and getattr(user, "is_bot", None) is False:
        return uid
    return None


def _admin_in_private_chat(sender, message) -> bool:
    uid = _sender_id(sender)
    chat = getattr(message, "chat", None)
    return (
        uid is not None and str(uid) == ADMIN_CHAT_ID
        and not isinstance(message, types.InaccessibleMessage)
        and getattr(chat, "type", None) == "private" and getattr(chat, "id", None) == uid
        and getattr(message, "sender_chat", None) is None
    )


def _is_admin_sender(obj) -> bool:
    return _admin_in_private_chat(obj, obj)


def _admin_authorized(callback) -> bool:
    return _admin_in_private_chat(callback, getattr(callback, "message", None))


# Telegram retains pending updates for at most 24 hours and may choose a new
# random update_id after a week of inactivity.
UPDATE_RETRY_WINDOW = timedelta(days=2)
_SEEN_UPDATE_IDS: OrderedDict[int, float] = OrderedDict()
_IN_FLIGHT_UPDATES: set[int] = set()
_SEEN_UPDATE_LIMIT = 10000
WEBHOOK_TIMEOUT_SECONDS = 10


@dp.update.outer_middleware()
async def dedup_middleware(handler, event, data):
    update_id = event.update_id
    cutoff = time.monotonic() - UPDATE_RETRY_WINDOW.total_seconds()
    while _SEEN_UPDATE_IDS and next(iter(_SEEN_UPDATE_IDS.values())) <= cutoff:
        _SEEN_UPDATE_IDS.popitem(last=False)
    if update_id in _SEEN_UPDATE_IDS:
        return None
    if update_id in _IN_FLIGHT_UPDATES:
        # The original request can still fail; don't acknowledge its duplicate.
        raise web.HTTPServiceUnavailable()
    _IN_FLIGHT_UPDATES.add(update_id)
    try:
        result = await handler(event, data)
    finally:
        _IN_FLIGHT_UPDATES.discard(update_id)
    _SEEN_UPDATE_IDS[update_id] = time.monotonic()
    if len(_SEEN_UPDATE_IDS) > _SEEN_UPDATE_LIMIT:
        _SEEN_UPDATE_IDS.popitem(last=False)
    return result


_ACTIVITY_TTL_SECONDS = 3600
_last_activity: OrderedDict[int, float] = OrderedDict()
_activity_pending: set[int] = set()
_ACTIVITY_MAX = 50_000
_ACTIVITY_PENDING_MAX = 32


def _chat_id_from_update(event) -> int | None:
    message = getattr(event, "message", None) or getattr(event, "edited_message", None)
    if message is not None:
        return message.chat.id
    callback = getattr(event, "callback_query", None)
    if callback is not None:
        return callback.message.chat.id if callback.message else callback.from_user.id
    return None


@dp.update.outer_middleware()
async def activity_middleware(handler, event, data):
    try:
        chat_id = _chat_id_from_update(event)
        now = time.monotonic()
        last = _last_activity.get(chat_id)
        if (chat_id is not None and chat_id not in _activity_pending
                and len(_activity_pending) < _ACTIVITY_PENDING_MAX
                and (last is None or now - last >= _ACTIVITY_TTL_SECONDS)):
            _activity_pending.add(chat_id)
            try:
                async with asyncio.timeout(0.25):
                    await track_user(chat_id)
                _last_activity[chat_id] = time.monotonic()
                _last_activity.move_to_end(chat_id)
                while len(_last_activity) > _ACTIVITY_MAX:
                    _last_activity.popitem(last=False)
            finally:
                _activity_pending.discard(chat_id)
    except Exception as exc:
        logger.warning("activity tracking failed: %s", type(exc).__name__)
    return await handler(event, data)


scheduler = AsyncIOScheduler(timezone="UTC")
DB_POOL = None

MONTHS = {"jan":1,"feb":2,"mar":3,"apr":4,"may":5,"jun":6,
          "jul":7,"aug":8,"sep":9,"oct":10,"nov":11,"dec":12}

T = {
    "ru": {
        "start": "Привет! Я бот расписания Le Mans Ultimate.\n(данные с RaceControl.gg)\n\n",
        "next": "🏁 Ближайшие гонки по категориям:",
        "schedule": "📅 Расписание Daily:",
        "no_events": "Событий не найдено. Попробуйте /refresh",
        "no_week": "На ближайшие 7 дней событий нет. Попробуйте /refresh",
        "refreshing": "🔄 Расписание обновляется, попробуйте через минуту.",
        "refresh_ok": "✅ Загружено событий: {n}",
        "refresh_fail": "❌ Не удалось получить данные. Попробуйте позже.",
        "subscribed": "✅ Вы подписаны на еженедельную рассылку!\nКаждый вторник в 10:30 UTC буду присылать\nрасписание гонок на ближайшую неделю.\n\nОтписаться: /unsubscribe",
        "unsubscribed": "❌ Вы отписаны от уведомлений.",
        "help": "Бот расписания LMU (данные RaceControl.gg).",
        "tz_current": "Ваш часовой пояс: {tz}\n\nВыберите из списка или введите вручную:",
        "tz_set": "✅ Часовой пояс установлен: {tz}",
        "tz_invalid": "❌ Неверный часовой пояс. Пример: Europe/Kyiv или +3",
        "weekly_empty": "📅 На ближайшую неделю событий нет.",
        "weekly_title": "📅 Расписание LMU Daily:",
        "dur": "⏱ Длительность: {dur}",
        "start_in": "через {h}ч {m}мин",
        "all_started": (
            "🕒 Все запланированные старты на сегодня уже состоялись.\n\n"
            "Ожидается публикация нового времени стартов на RaceControl.gg.\n\n"
            "🔄 Расписание обновится автоматически."
        ),
        "stale_cache": (
            "🕒 Актуальное время стартов пока недоступно.\n\n"
            "🔄 Расписание обновится автоматически."
        ),
    },
    "uk": {
        "start": "Привіт! Я бот розкладу Le Mans Ultimate.\n(дані з RaceControl.gg)\n\n",
        "next": "🏁 Найближчі гонки за категоріями:",
        "schedule": "📅 Розклад Daily:",
        "no_events": "Подій не знайдено. Спробуйте /refresh",
        "no_week": "На найближчі 7 днів подій немає. Спробуйте /refresh",
        "refreshing": "🔄 Розклад оновлюється, спробуйте через хвилину.",
        "refresh_ok": "✅ Завантажено подій: {n}",
        "refresh_fail": "❌ Не вдалося отримати дані. Спробуйте пізніше.",
        "subscribed": "✅ Ви підписані на щотижневу розсилку!\nЩовівторка о 10:30 UTC буду надсилати\nрозклад гонок на найближчий тиждень.\n\nВідписатися: /unsubscribe",
        "unsubscribed": "❌ Ви відписані від сповіщень.",
        "help": "Бот розкладу LMU (дані RaceControl.gg).",
        "tz_current": "Ваш часовий пояс: {tz}\n\nОберіть зі списку або введіть вручну:",
        "tz_set": "✅ Часовий пояс встановлено: {tz}",
        "tz_invalid": "❌ Невірний часовий пояс. Приклад: Europe/Kyiv або +3",
        "weekly_empty": "📅 На найближчий тиждень подій немає.",
        "weekly_title": "📅 Розклад LMU Daily:",
        "dur": "⏱ Тривалість: {dur}",
        "start_in": "через {h}год {m}хв",
        "all_started": (
            "🕒 Усі заплановані старти на сьогодні вже відбулися.\n\n"
            "Очікується публікація нового часу стартів на RaceControl.gg.\n\n"
            "🔄 Розклад оновиться автоматично."
        ),
        "stale_cache": (
            "🕒 Актуальний час стартів поки недоступний.\n\n"
            "🔄 Розклад оновиться автоматично."
        ),
    },
    "en": {
        "start": "Hi! I'm the Le Mans Ultimate schedule bot.\n(data from RaceControl.gg)\n\n",
        "next": "🏁 Nearest races by category:",
        "schedule": "📅 Weekly schedule Daily:",
        "no_events": "No events found. Try /refresh",
        "no_week": "No events in the next 7 days. Try /refresh",
        "refreshing": "🔄 Schedule is updating, try again in a minute.",
        "refresh_ok": "✅ Loaded events: {n}",
        "refresh_fail": "❌ Failed to fetch data. Try later.",
        "subscribed": "✅ You are subscribed to the weekly digest!\nEvery Tuesday at 10:30 UTC I'll send\nthe race schedule for the upcoming week.\n\nUnsubscribe: /unsubscribe",
        "unsubscribed": "❌ You are unsubscribed from notifications.",
        "help": "LMU schedule bot (data from RaceControl.gg).",
        "tz_current": "Your timezone: {tz}\n\nChoose from the list or enter manually:",
        "tz_set": "✅ Timezone set: {tz}",
        "tz_invalid": "❌ Invalid timezone. Example: Europe/Kyiv or +3",
        "weekly_empty": "📅 No events in the upcoming week.",
        "weekly_title": "📅 LMU Weekly Schedule:",
        "dur": "⏱ Duration: {dur}",
        "start_in": "in {h}h {m}min",
        "all_started": (
            "🕒 All scheduled races for today have already started.\n\n"
            "Waiting for new race start times to be published on RaceControl.gg.\n\n"
            "🔄 The schedule will update automatically."
        ),
        "stale_cache": (
            "🕒 Current race start times are not available yet.\n\n"
            "🔄 The schedule will update automatically."
        ),
    },
}


def tr(key, lang="ru", **kwargs):
    lang = lang if lang in T else "ru"
    text = T[lang].get(key, T["ru"].get(key, key))
    if kwargs:
        text = text.format(**kwargs)
    return text


# ---------- Data ----------
def parse_dt(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def format_duration(dur):
    if not dur:
        return ""
    s = dur.lower().replace("minutes", "min").replace("minute", "min")
    m = re.search(r"(\d+)\s*h(?:r|our)?s?\s*(\d+)\s*min", s)
    if m:
        return f"{m.group(1)}ч {m.group(2)}мин"
    m = re.search(r"(\d+)\s*min", s)
    if m:
        return f"{m.group(1)} мин"
    return dur


_db_schedule_events = None
_db_schedule_loaded_at = None


def load_events():
    if DB_POOL is not None:
        return _db_schedule_events or []
    if RC_CACHE_PATH.exists():
        try:
            with open(RC_CACHE_PATH, encoding="utf-8") as f:
                data = json.load(f)
            if data:
                return data
        except Exception:
            pass
    with open(SCHEDULE_PATH, encoding="utf-8") as f:
        return json.load(f)


# ---------- Stage 2: ошибки, подписи, результат ----------
class ScheduleParseError(Exception):
    pass


class ScheduleValidationError(Exception):
    pass


class ScheduleWriteError(Exception):
    pass


@dataclass
class ParseResult:
    events: list
    diagnostics: dict


class UpdateOutcome(str, Enum):
    SUCCESS = "success"
    SKIPPED_THROTTLE = "skipped_throttle"
    SKIPPED_COALESCED = "skipped_coalesced"
    FAILED_FETCH = "failed_fetch"
    FAILED_PARSE = "failed_parse"
    FAILED_VALIDATION = "failed_validation"
    FAILED_WRITE = "failed_write"


@dataclass(frozen=True)
class UpdateResult:
    reason: str
    outcome: str
    count: int
    started_at: datetime
    finished_at: datetime
    _snapshot: tuple = field(repr=False, default_factory=tuple)
    composition_signature: str | None = None
    times_signature: str | None = None
    error: str | None = None
    diagnostics: dict = field(default_factory=dict)
    load_started_at: datetime | None = None
    load_finished_at: datetime | None = None

    @property
    def snapshot(self):
        """Каждое обращение возвращает изолированную глубокую копию."""
        return copy.deepcopy(self._snapshot)

    @property
    def ok(self):
        return self.outcome == UpdateOutcome.SUCCESS.value


def _safe_error(exc):
    """Только тип исключения: без токенов, заголовков и traceback."""
    return type(exc).__name__


def _mass_send_disabled() -> bool:
    return os.getenv("DISABLE_AUTO_DIGEST", "").lower() in ("1", "true", "yes")


def _rowcount(status):
    """Извлекает число затронутых строк из тега asyncpg; для заглушек возвращает 1."""
    text = str(status or "")
    parts = text.split()
    for part in reversed(parts):
        if part.isdigit():
            return int(part)
    return 1


def _canonical(payload):
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def compute_signatures(events):
    """Подпись состава: уникальные (category, title, track); времена привязаны к id."""
    compositions = sorted({
        (
            str(e.get("class") or ""),
            str(e.get("title") or ""),
            str(e.get("track") or ""),
        )
        for e in events
    })
    times = sorted((str(e.get("id") or ""), str(e.get("start_utc") or "")) for e in events)
    return _canonical(compositions), _canonical(times)


def racing_week_start(now):
    """Начало гоночной недели: вторник 00:00 UTC недели, содержащей now."""
    days_since_tuesday = (now.weekday() - 1) % 7
    return (now - timedelta(days=days_since_tuesday)).replace(
        hour=0, minute=0, second=0, microsecond=0)


def week_key(now):
    return racing_week_start(now).date().isoformat()


def manual_cycle_key(now):
    """До вторника 10:00 UTC ручное окно относится к предыдущей неделе."""
    tue = racing_week_start(now)
    if now.weekday() == 1 and now < tue + timedelta(hours=WEEK_CONTROL_HOUR):
        tue = tue - timedelta(days=7)
    return tue.date().isoformat()


def _valid_signature(value):
    return isinstance(value, str) and bool(re.fullmatch(r"[0-9a-f]{64}", value))


def _valid_control_record(record):
    if not isinstance(record, dict):
        return False
    key = record.get("week_key")
    if not isinstance(key, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", key):
        return False
    if not _valid_signature(record.get("composition_signature")):
        return False
    try:
        captured = datetime.fromisoformat(record["captured_at"])
    except Exception:
        return False
    if captured.tzinfo is None:
        return False
    try:
        tue = datetime.fromisoformat(key + "T00:00:00+00:00")
    except Exception:
        return False
    return captured <= tue + timedelta(hours=WEEK_CONTROL_HOUR)


def load_week_controls():
    """Все достоверные контрольные подписи по week_key."""
    try:
        with open(WEEK_CONTROL_PATH, encoding="utf-8") as f:
            data = json.load(f)
    except Exception:
        return {}
    if isinstance(data, dict) and "week_key" in data:  # legacy single-record format
        data = {data["week_key"]: data}
    if not isinstance(data, dict):
        return {}
    controls = {}
    for key, record in data.items():
        if not _valid_control_record(record) or record.get("week_key") != key:
            continue
        controls[key] = record
    return controls


def load_week_control(week_key_value=None):
    controls = load_week_controls()
    key = week_key_value or week_key(datetime.now(timezone.utc))
    return controls.get(key)


def _write_controls_atomic(controls):
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(DATA_DIR), prefix=".week_control-", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(controls, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, WEEK_CONTROL_PATH)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        return True
    except Exception as exc:
        logger.error("week control write failed: %s", _safe_error(exc))
        return False


def save_week_control(data):
    """Атомарно обновить одну запись, не затрагивая остальные циклы."""
    if not _valid_control_record(data):
        return False
    controls = load_week_controls()
    controls[data["week_key"]] = data
    return _write_controls_atomic(controls)


def maybe_capture_week_control(result):
    """Три состояния: saved / not_required / error. Подпись привязана к циклу."""
    global _blocked_control_weeks
    if not result.ok or not _valid_signature(result.composition_signature):
        return "not_required"
    now = result.finished_at
    tue = racing_week_start(now)
    if now < tue + timedelta(hours=WEEK_CONTROL_HOUR):
        target_cycle = tue
    else:
        # После 10:00 вторника текущий цикл уже активен: сохраняем только следующий.
        target_cycle = tue + timedelta(days=7)
    key = target_cycle.date().isoformat()
    data = {
        "week_key": key,
        "composition_signature": result.composition_signature,
        "captured_at": now.isoformat(),
        "reason": result.reason,
    }
    if save_week_control(data):
        _blocked_control_weeks.discard(key)
        return "saved"
    _blocked_control_weeks.add(key)
    # Пытаемся зафиксировать некорректную подпись, чтобы после перезапуска
    # старый достоверный record не был принят автоматически.
    controls = load_week_controls()
    controls[key] = {
        "week_key": key,
        "composition_signature": "",
        "captured_at": now.isoformat(),
        "reason": "capture_error",
    }
    _write_controls_atomic(controls)
    return "error"


# ---------- DB ----------
async def _close_pool(pool, deadline):
    """Close a pool inside the shared shutdown budget; terminate on timeout."""
    try:
        left = max(0.0, deadline - time.monotonic())
        if left > 0:
            await _await_within(pool.close(), left, "pool close")
            return
        logger.warning("pool close skipped: shutdown budget exhausted")
    except REAL_CANCELLED_ERROR:
        pool.terminate()
        raise
    except Exception as exc:
        logger.warning("pool close failed: %s", _safe_error(exc))
    try:
        pool.terminate()
    except Exception as exc:
        logger.warning("pool terminate failed: %s", _safe_error(exc))


async def init_db():
    global DB_POOL
    pool = await asyncpg.create_pool(
        DATABASE_URL, min_size=1, max_size=5, statement_cache_size=0,
        server_settings={"search_path": "pg_catalog, public, pg_temp"},
    )
    try:
        await validate_schema(pool)
    except (Exception, REAL_CANCELLED_ERROR):
        await _close_pool(pool, time.monotonic() + SHUTDOWN_GRACE_SECONDS)
        raise
    DB_POOL = pool


async def validate_schema(pool=None):
    async with (DB_POOL if pool is None else pool).acquire() as conn:
        await validate_app_schema(conn)
    return True


_TRANSIENT_DB_ERRORS = (
    asyncpg.exceptions.PostgresConnectionError,
    asyncpg.exceptions.ConnectionDoesNotExistError,
    asyncpg.exceptions.TooManyConnectionsError,
    asyncio.TimeoutError,
    OSError,
)


async def init_db_with_retry():
    global DB_POOL
    started = time.monotonic()
    last = None
    for attempt in range(1, DB_INIT_MAX_ATTEMPTS + 1):
        left = DB_INIT_TOTAL_BUDGET - (time.monotonic() - started)
        if left <= 0 or _shutting_down:
            break
        try:
            await REAL_WAIT_FOR(init_db(), timeout=min(DB_INIT_ATTEMPT_TIMEOUT, left))
            logger.info("database ready (attempt %s)", attempt)
            return
        except REAL_CANCELLED_ERROR:
            raise
        except _TRANSIENT_DB_ERRORS as exc:
            last = exc
            logger.warning("database init attempt %s/%s: %s",
                           attempt, DB_INIT_MAX_ATTEMPTS, _safe_error(exc))
            left = DB_INIT_TOTAL_BUDGET - (time.monotonic() - started)
            if attempt < DB_INIT_MAX_ATTEMPTS and left > 0:
                await asyncio.sleep(min(DB_INIT_BACKOFF[attempt - 1], left))
        except SchemaError:
            raise
        except Exception as exc:
            raise RuntimeError("permanent database init failure: " + _safe_error(exc)) from exc
    raise RuntimeError("database unavailable: " + (_safe_error(last) if last else "budget exhausted"))


# ---------- Stage 3 persistent state ----------
def control_target_week(at):
    tue = racing_week_start(at)
    if at >= tue + timedelta(hours=WEEK_CONTROL_HOUR):
        tue = tue + timedelta(days=7)
    return tue.date().isoformat()


def capture_interval(target_key):
    target_tue = datetime.fromisoformat(target_key + "T00:00:00+00:00")
    return (target_tue - timedelta(days=7) + timedelta(hours=WEEK_CONTROL_HOUR),
            target_tue + timedelta(hours=WEEK_CONTROL_HOUR))


def capture_allowed(at, target_key):
    start, end = capture_interval(target_key)
    return start <= at < end


def auto_send_window(at):
    tue = _week_start(at)
    return (tue + timedelta(hours=WEEKLY_PREPARE_HOUR, minutes=WEEKLY_DIGEST_MINUTE),
            tue + timedelta(hours=16, minutes=25))


def manual_send_window(at):
    tue = _week_start(manual_cycle_key(at) if not isinstance(at, str) else at)
    return (tue + timedelta(hours=16, minutes=25),
            tue + timedelta(days=7, hours=WEEK_CONTROL_HOUR))


def in_window(at, window):
    return window[0] <= at < window[1]


def _week_start(at):
    if isinstance(at, str):
        return datetime.fromisoformat(at + "T00:00:00+00:00")
    return racing_week_start(at)


async def _db_now(conn):
    return await conn.fetchval("SELECT clock_timestamp()")


async def _lock_week(conn, key):
    await conn.execute("SELECT pg_advisory_xact_lock(hashtext($1)::bigint)", key)


def _json(value):
    return json.loads(value) if isinstance(value, str) else value


async def _ensure_week_row(conn, week_key):
    await conn.execute(
        "INSERT INTO lmu_week_state (week_key) VALUES ($1) ON CONFLICT (week_key) DO NOTHING",
        week_key,
    )


async def begin_control_capture(at, *, job=None):
    """Персистентная отметка до сетевой загрузки. Возвращает attempt_id или None."""
    if DB_POOL is None:
        return None
    target = control_target_week(at)
    if not capture_allowed(at, target):
        return None
    attempt_id = str(uuid.uuid4())
    try:
        async with DB_POOL.acquire() as conn:
            async with conn.transaction():
                keys = {target}
                if job and job[2]:
                    keys.add(job[2])
                for key in sorted(keys):
                    await _lock_week(conn, key)
                if job and not await _owns_job(conn, *job[:2]):
                    return None
                await _ensure_week_row(conn, target)
                await conn.execute(
                """
                INSERT INTO lmu_control_capture
                    (week_key, started_at, status, attempt_id, owner_id)
                VALUES ($1, $2, 'in_progress', $3, $4)
                ON CONFLICT (week_key) DO UPDATE SET
                    started_at=EXCLUDED.started_at, status='in_progress',
                    attempt_id=EXCLUDED.attempt_id, owner_id=EXCLUDED.owner_id,
                     completed_at=NULL, composition_signature=NULL
                """,
                target, at, attempt_id, OWNER_ID,
            )
        return attempt_id
    except Exception as exc:
        logger.error("control capture mark failed: %s", _safe_error(exc))
        return None


async def publish_schedule(result, capture_attempt_id=None, *, job=None):
    """Атомарно публикует расписание, control и переход capture в committed."""
    if DB_POOL is None:
        return False
    snapshot_id = str(uuid.uuid4())
    current_key = week_key(result.finished_at)
    target_key = control_target_week(result.started_at)
    try:
        async with DB_POOL.acquire() as conn:
            async with conn.transaction():
                keys = {current_key, target_key}
                if job and job[2]:
                    keys.add(job[2])
                for key in sorted(keys):
                    await _lock_week(conn, key)
                if job and not await _owns_job(conn, *job[:2]):
                    raise RuntimeError("job_lost")
                await _ensure_week_row(conn, current_key)
                status = await conn.execute(
                    """
                    INSERT INTO lmu_schedule_state
                        (id, snapshot_id, events, composition_signature, times_signature,
                         load_started_at, load_finished_at, stored_at)
                    VALUES (1, $1, $2::jsonb, $3, $4, $5, $6, clock_timestamp())
                    ON CONFLICT (id) DO UPDATE SET
                        snapshot_id=EXCLUDED.snapshot_id, events=EXCLUDED.events,
                        composition_signature=EXCLUDED.composition_signature,
                        times_signature=EXCLUDED.times_signature,
                        load_started_at=EXCLUDED.load_started_at,
                        load_finished_at=EXCLUDED.load_finished_at,
                        stored_at=clock_timestamp()
                    WHERE EXCLUDED.load_finished_at >= lmu_schedule_state.load_finished_at
                    """,
                    snapshot_id, json.dumps(result.snapshot, ensure_ascii=False),
                    result.composition_signature, result.times_signature,
                    result.started_at, result.finished_at,
                )
                # Обычная публикация не перезаписывает метаданные подтверждённого снимка.
                if _rowcount(status) == 0 and "OK" not in str(status).upper():
                    raise RuntimeError("publish_aborted")
                if job and not await _owns_job(conn, *job[:2]):
                    raise RuntimeError("job_lost")
                if capture_attempt_id is not None:
                    await conn.fetchval(
                        "SELECT 1 FROM lmu_week_state WHERE week_key=$1 FOR UPDATE", target_key,
                    )
                    await conn.fetchval(
                        "SELECT 1 FROM lmu_control_capture WHERE week_key=$1 FOR UPDATE", target_key,
                    )
                    stored = await _db_now(conn)
                    if job and not await _owns_job(conn, *job[:2]):
                        raise RuntimeError("job_lost")
                    if not capture_allowed(stored, target_key):
                        await _fail_capture(conn, target_key, capture_attempt_id)
                        return True
                    control_status = await conn.execute(
                        """
                        UPDATE lmu_week_state SET
                            control_signature=$2, control_captured_at=$3,
                            control_state='valid', control_error_at=NULL, updated_at=NOW()
                        WHERE week_key=$1
                          AND EXISTS (
                              SELECT 1 FROM lmu_control_capture c
                              WHERE c.week_key=$1 AND c.attempt_id=$4
                                AND c.status='in_progress')
                        """,
                        target_key, result.composition_signature, stored,
                        capture_attempt_id,
                    )
                    # Stale/unauthorized worker must not publish control.
                    if capture_attempt_id and _rowcount(control_status) == 0 and "OK" not in str(control_status).upper():
                        raise RuntimeError("publish_aborted")
                    capture_status = await conn.execute(
                        """
                        UPDATE lmu_control_capture
                           SET status='committed', completed_at=$3, composition_signature=$4
                         WHERE week_key=$1 AND attempt_id=$2 AND status='in_progress'
                        """,
                        target_key, capture_attempt_id, stored, result.composition_signature,
                    )
                    if _rowcount(capture_status) == 0:
                        raise RuntimeError("publish_aborted")
        return True
    except Exception as exc:
        logger.error("schedule publish failed: %s", _safe_error(exc))
        if capture_attempt_id:
            try:
                async with DB_POOL.acquire() as conn:
                    await _fail_capture(conn, target_key, capture_attempt_id)
            except Exception:
                pass
        return False


async def _fail_capture(conn, key, attempt_id):
    await conn.execute(
        "UPDATE lmu_control_capture SET status='failed', completed_at=clock_timestamp() "
        "WHERE week_key=$1 AND attempt_id=$2 AND status='in_progress'",
        key, attempt_id,
    )


async def confirm_week_snapshot(conn, result, key, *, replace=False):
    """Store a version under the caller's week lock, retaining prior contents."""
    snapshot = result.snapshot
    return await conn.fetchval(
        """
        UPDATE lmu_week_state SET
            snapshot_history=CASE WHEN snapshot_id IS NULL THEN snapshot_history
                ELSE snapshot_history || jsonb_build_object(snapshot_id::text, jsonb_build_object(
                    'events', confirmed_snapshot, 'hash', snapshot_hash,
                    'composition_signature', composition_signature, 'times_signature', times_signature,
                    'load_started_at', load_started_at, 'load_finished_at', load_finished_at,
                    'confirmed_at', confirmed_at)) END,
            snapshot_id=$2, confirmed_snapshot=$3::jsonb,
            snapshot_hash=$4, composition_signature=$5, times_signature=$6,
            confirmed_at=clock_timestamp(), load_started_at=$7, load_finished_at=$8, updated_at=NOW()
        WHERE week_key=$1 AND (confirmed_at IS NULL OR $9)
          AND manual_hold=FALSE AND send_completed_at IS NULL
          AND EXISTS (SELECT 1 FROM lmu_control_capture c
                      WHERE c.week_key=$1 AND c.status='committed')
        RETURNING snapshot_id
        """,
        key, uuid.uuid4(), json.dumps(snapshot, ensure_ascii=False), _canonical(snapshot),
        result.composition_signature, result.times_signature, result.started_at, result.finished_at, replace,
    )


async def get_week_row(week_key):
    if DB_POOL is None:
        return None
    async with DB_POOL.acquire() as conn:
        return await conn.fetchrow("SELECT * FROM lmu_week_state WHERE week_key=$1", week_key)


async def get_control_capture(week_key):
    if DB_POOL is None:
        return None
    async with DB_POOL.acquire() as conn:
        return await conn.fetchrow("SELECT * FROM lmu_control_capture WHERE week_key=$1", week_key)


async def _trusted_control(conn, key, row):
    capture = await conn.fetchrow("SELECT * FROM lmu_control_capture WHERE week_key=$1", key)
    if (not capture or capture["status"] != "committed" or not capture["completed_at"]
            or not capture_allowed(capture["completed_at"], key)
            or not capture_allowed(capture["started_at"], key)
            or capture["started_at"] > capture["completed_at"]):
        return None
    signature = capture["composition_signature"]
    captured_at = capture["completed_at"]
    if row and row["control_state"] == "valid":
        if signature and signature != row["control_signature"]:
            return None
        signature = row["control_signature"]
        captured_at = row["control_captured_at"]
    elif row and row["control_state"] == "error":
        return None
    if not _valid_signature(signature) or not captured_at or not capture_allowed(captured_at, key):
        return None
    return {"week_key": key, "composition_signature": signature, "captured_at": captured_at.isoformat()}


async def db_week_confirmed(result, now, manual=False, *, key=None, persisted=False):
    """Production gate: доверяет только закоммиченной control в БД."""
    if DB_POOL is None:
        return verify_week_confirmation(result, now, manual=manual)
    key = key or (manual_cycle_key(now) if manual else week_key(now))
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, key)
            row = await conn.fetchrow("SELECT * FROM lmu_week_state WHERE week_key=$1", key)
            return await _check_week(conn, key, row, result, now, manual=manual, persisted=persisted)


async def _check_week(conn, key, row, result, now, *, manual=False, persisted=False):
    if row and (row["manual_hold"] or row["send_completed_at"]):
        return False
    control = await _trusted_control(conn, key, row)
    return control is not None and verify_week_confirmation(
        result, now, control=control, manual=manual, key=key, persisted=persisted,
    )


async def _insert_job(conn, job_id, kind, key, run_at, payload=None):
    return await conn.execute(
        """
        INSERT INTO lmu_job (job_id, week_key, kind, run_at, payload)
        VALUES ($1, $2, $3, $4, $5::jsonb) ON CONFLICT (job_id) DO NOTHING
        """,
        job_id, key, kind, run_at, json.dumps(payload) if payload is not None else None,
    )


async def _transition_job(conn, job_id, attempt_id, state, run_at=None, payload=None):
    status = await conn.execute(
        """
        UPDATE lmu_job SET state=$3, run_at=COALESCE($4, run_at), lease_until=NULL,
               payload=COALESCE($5::jsonb, payload), attempt_id=NULL, owner_id=NULL, updated_at=NOW()
         WHERE job_id=$1 AND attempt_id=$2 AND state='running'
           AND lease_until > clock_timestamp()
        """,
        job_id, attempt_id, state, run_at, json.dumps(payload) if payload is not None else None,
    )
    return _rowcount(status) == 1


async def reschedule_job(job_id, run_at, *, attempt_id, payload=None):
    if DB_POOL is None:
        return False
    async with DB_POOL.acquire() as conn:
        return await _transition_job(conn, job_id, attempt_id, "planned", run_at, payload)


async def restore_schedule_from_db():
    """PostgreSQL — авторитетный источник; локальный файл только производный кэш."""
    if DB_POOL is None:
        return False
    try:
        async with DB_POOL.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM lmu_schedule_state WHERE id=1")
        if not row or not row["events"]:
            return False
        events = _json(row["events"])
        ok, _ = _validate_events(events)
        if (not ok or row["source"] != "racecontrol"
                or compute_signatures(events) != (row["composition_signature"], row["times_signature"])):
            return False
        _cache_committed_schedule(events, row["load_finished_at"])
        return True
    except Exception as exc:
        logger.warning("schedule restore from DB failed: %s", _safe_error(exc))
        return False


def _cache_committed_schedule(events, loaded_at):
    global _db_schedule_events, _db_schedule_loaded_at
    if _db_schedule_loaded_at is not None and loaded_at < _db_schedule_loaded_at:
        return
    if loaded_at == _db_schedule_loaded_at and events == _db_schedule_events:
        return
    _db_schedule_events = copy.deepcopy(list(events))
    _db_schedule_loaded_at = loaded_at
    try:
        _write_cache_atomic(_db_schedule_events)
    except ScheduleWriteError as exc:
        logger.warning("local cache refresh after DB commit failed: %s", _safe_error(exc))


async def result_from_db(week_key):
    """Восстановление подтверждённого снимка после перезапуска."""
    if DB_POOL is None:
        return None
    return _result_from_week(await get_week_row(week_key))


def _result_from_week(row):
    if not row or not row["snapshot_id"] or not row["confirmed_at"] or not row["confirmed_snapshot"]:
        return None
    events = _json(row["confirmed_snapshot"])
    started, finished = row["load_started_at"], row["load_finished_at"]
    if (not started or not finished or not _validate_events(events)[0]
            or _canonical(events) != row["snapshot_hash"]
            or compute_signatures(events) != (row["composition_signature"], row["times_signature"])):
        return None
    return UpdateResult(
        reason="reconcile", outcome=UpdateOutcome.SUCCESS.value, count=len(events),
        started_at=started, finished_at=finished, _snapshot=tuple(events),
        composition_signature=row["composition_signature"],
        times_signature=row["times_signature"],
        load_started_at=started, load_finished_at=finished,
    )


async def claim_job(job_id, kind, week_key, run_at, *, daily_date=None):
    """Атомарный захват задачи без гонки SELECT -> INSERT."""
    if DB_POOL is None:
        return True, str(uuid.uuid4())
    attempt = str(uuid.uuid4())
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, week_key or job_id)
            if week_key is not None:
                await _ensure_week_row(conn, week_key)
            if daily_date is None:
                await _insert_job(conn, job_id, kind, week_key, run_at)
            row = await conn.fetchrow(
            """
            WITH active AS (
                SELECT 1 FROM lmu_job
                 WHERE week_key=$1 AND kind IN ('weekly_digest','digest_resume')
                   AND state='running' AND lease_until > clock_timestamp()
                LIMIT 1
            )
            UPDATE lmu_job SET state='running', attempt_id=$4,
                   owner_id=$5, lease_until=clock_timestamp() + INTERVAL '3 minutes',
                   updated_at=NOW()
            WHERE job_id=$2 AND kind=$3 AND state IN ('planned','expired')
              AND ($6::text IS NULL OR payload->>'date'=$6)
              AND run_at <= clock_timestamp()
              AND (lease_until IS NULL OR lease_until <= clock_timestamp())
              AND ($3 NOT IN ('weekly_digest','digest_resume') OR NOT EXISTS (SELECT 1 FROM active))
            RETURNING attempt_id
            """,
            week_key, job_id, kind, attempt, OWNER_ID, daily_date,
        )
    return row is not None, attempt

async def finish_job(job_id, attempt_id, state="completed"):
    if DB_POOL is None:
        return
    if state == "planned":
        raise ValueError("A planned job requires a new run_at")
    async with DB_POOL.acquire() as conn:
        return await _transition_job(conn, job_id, attempt_id, state)


async def _owns_job(conn, job_id, attempt_id):
    return await conn.fetchval(
        "SELECT TRUE FROM lmu_job WHERE job_id=$1 AND attempt_id=$2 "
        "AND state='running' AND lease_until > clock_timestamp() FOR UPDATE",
        job_id, attempt_id,
    )


async def heartbeat_job(job_id, attempt_id):
    if DB_POOL is None:
        return "ok"
    async with DB_POOL.acquire() as conn:
        status = await conn.execute(
            """
            UPDATE lmu_job SET lease_until=clock_timestamp() + INTERVAL '3 minutes',
                   updated_at=NOW()
             WHERE job_id=$1 AND attempt_id=$2 AND state='running'
               AND lease_until > clock_timestamp()
            """,
            job_id, attempt_id,
        )
    return "ok" if "UPDATE 1" in status else "lost"


@asynccontextmanager
async def _keep_lease(renew):
    """Refresh an existing claim while an external operation is in progress."""
    stopped = asyncio.Event()
    lost = asyncio.Event()

    async def pulse():
        while not stopped.is_set():
            try:
                await asyncio.wait_for(stopped.wait(), timeout=HEARTBEAT_SECONDS)
            except asyncio.TimeoutError:
                try:
                    if await renew():
                        continue
                except Exception as exc:
                    logger.warning("lease heartbeat failed: %s", _safe_error(exc))
                lost.set()
                return

    task = asyncio.create_task(pulse())
    try:
        yield lost
    finally:
        stopped.set()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def _renew_job(job_id, attempt_id):
    return await heartbeat_job(job_id, attempt_id) == "ok"


async def expire_stale_claims():
    if DB_POOL is None:
        return
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            "UPDATE lmu_job SET state='expired', owner_id=NULL, attempt_id=NULL, lease_until=NULL, updated_at=NOW() "
            "WHERE state='running' AND lease_until <= clock_timestamp()"
        )
        expired_weeks = await conn.fetch(
            "SELECT DISTINCT week_key FROM lmu_week_recipient "
            "WHERE status='sending' AND lease_until <= clock_timestamp()"
        )
        # A failed process may have reached Telegram. Close the week in the
        # same transaction if this was its last unfinished recipient.
        for row in expired_weeks:
            key = row["week_key"]
            async with conn.transaction():
                await _lock_week(conn, key)
                await conn.execute(
                    """
                    UPDATE lmu_week_recipient SET status='uncertain', lease_until=NULL,
                           finished_at=clock_timestamp(), error_code='lease_expired', updated_at=NOW()
                     WHERE week_key=$1 AND status='sending' AND lease_until <= clock_timestamp()
                    """, key,
                )
                await _close_processed_week(conn, key)
        await conn.execute(
            """
            UPDATE lmu_admin_notification SET state='uncertain', lease_until=NULL,
                   error_code='lease_expired', updated_at=NOW()
             WHERE state='reserved' AND lease_until <= clock_timestamp()
            """
        )


async def freeze_recipients(week_key, allow_at, window_end, *, conn):
    """Первый переход send_started_at NULL -> timestamp и заморозка получателей."""
    now = await _db_now(conn)
    row = await conn.fetchrow(
        """
        UPDATE lmu_week_state
           SET send_started_at=clock_timestamp(), recipients_frozen_at=clock_timestamp(),
               service_version=$2, updated_at=NOW()
         WHERE week_key=$1 AND confirmed_at IS NOT NULL
           AND send_completed_at IS NULL AND send_started_at IS NULL AND NOT manual_hold
           AND $5::timestamptz >= $3 AND $5::timestamptz < $4
        RETURNING week_key
        """,
        week_key, STAGE3_VERSION, allow_at, window_end, now,
    )
    if row is None:
        return False
    await conn.execute(
        """
        INSERT INTO lmu_week_recipient (week_key, chat_id, status)
        SELECT $1, chat_id, 'pending' FROM subscribers WHERE daily=1
        ON CONFLICT (week_key, chat_id) DO NOTHING
        """,
        week_key,
    )
    await _close_processed_week(conn, week_key)
    return True


async def claim_recipient(week_key, chat_id, attempt_id, job_id=None, job_attempt=None,
                          allow_at=None, window_end=None, manual=False, *, snapshot_id=None):
    if DB_POOL is None:
        return True
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, week_key)
            if job_id and not await _owns_job(conn, job_id, job_attempt):
                return False
            now = await _db_now(conn)
            row = await conn.fetchrow(
                """
                UPDATE lmu_week_recipient r
                   SET status='sending', attempt_id=$3, owner_id=$4,
                       lease_until=clock_timestamp() + INTERVAL '2 minutes',
                       attempts=r.attempts+1, claimed_at=clock_timestamp(), updated_at=NOW(),
                       snapshot_ids=CASE WHEN $10::uuid IS NULL OR $10=ANY(r.snapshot_ids)
                                         THEN r.snapshot_ids ELSE array_append(r.snapshot_ids, $10) END
                 WHERE r.week_key=$1 AND r.chat_id=$2
                   AND r.status IN ('pending','deferred')
                   AND r.attempts < $5
                   AND (r.next_retry_at IS NULL OR r.next_retry_at <= clock_timestamp())
                   AND (r.lease_until IS NULL OR r.lease_until < clock_timestamp())
                   AND EXISTS (SELECT 1 FROM subscribers s WHERE s.chat_id=r.chat_id AND s.daily=1)
                   AND EXISTS (SELECT 1 FROM lmu_week_state w WHERE w.week_key=r.week_key
                                  AND NOT w.manual_hold AND w.confirmed_at IS NOT NULL
                                  AND ($10::uuid IS NULL OR w.snapshot_id=$10)
                                  AND w.send_completed_at IS NULL
                                  AND (w.next_retry_at IS NULL OR w.next_retry_at <= clock_timestamp()))
                   AND ($6::text IS NULL OR EXISTS (
                       SELECT 1 FROM lmu_job j
                        WHERE j.job_id=$6 AND j.attempt_id=$7 AND j.state='running' AND j.week_key=r.week_key
                          AND j.lease_until > clock_timestamp()))
                   AND ($8::timestamptz IS NULL OR $11::timestamptz >= $8)
                   AND ($9::timestamptz IS NULL OR $11::timestamptz < $9)
                RETURNING r.chat_id
                """,
                week_key, chat_id, attempt_id, OWNER_ID, RECIPIENT_MAX_ATTEMPTS,
                job_id, job_attempt, allow_at, window_end, snapshot_id, now,
            )
    return row is not None


async def set_recipient_status(week_key, chat_id, status, error_code=None):
    if DB_POOL is None:
        return
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, week_key)
            await conn.execute(
                """
                UPDATE lmu_week_recipient SET status=$3, error_code=$4, updated_at=NOW(),
                       finished_at=clock_timestamp(), lease_until=NULL, next_retry_at=NULL
                 WHERE week_key=$1 AND chat_id=$2 AND status IN ('pending','deferred')
                   AND ($4 IS DISTINCT FROM 'unsubscribed' OR NOT EXISTS (
                       SELECT 1 FROM subscribers WHERE chat_id=$2 AND daily=1))
                """,
                week_key, chat_id, status, error_code,
            )
            await _close_processed_week(conn, week_key)


async def finish_recipient(week_key, chat_id, attempt_id, status,
                           error_code=None, next_retry_at=None):
    if DB_POOL is None:
        return
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, week_key)
            saved = await conn.fetchval(
                """
                UPDATE lmu_week_recipient
                   SET status=CASE WHEN $4='deferred' AND attempts >= $7 THEN 'failed' ELSE $4 END,
                    error_code=$5,
                    next_retry_at=CASE WHEN $4='deferred' AND attempts < $7 THEN $6::timestamptz END,
                    lease_until=NULL,
                    finished_at=CASE WHEN $4 <> 'deferred' OR attempts >= $7
                                     THEN clock_timestamp() ELSE finished_at END,
                   updated_at=NOW()
              WHERE week_key=$1 AND chat_id=$2 AND attempt_id=$3 AND status='sending'
                AND lease_until > clock_timestamp()
             RETURNING TRUE
             """,
                week_key, chat_id, attempt_id, status, error_code, next_retry_at, RECIPIENT_MAX_ATTEMPTS,
            )
            if not saved:
                return None
            failures = await conn.fetchval(
                """
                UPDATE lmu_week_state SET
                    system_failures=CASE WHEN $2='uncertain' THEN system_failures+1
                                         WHEN $2='sent' THEN 0 ELSE system_failures END,
                    next_retry_at=GREATEST(next_retry_at, $3::timestamptz,
                        CASE WHEN $2='uncertain' AND system_failures+1 >= $4
                             THEN clock_timestamp() + $5::interval END),
                    updated_at=NOW()
                 WHERE week_key=$1 RETURNING system_failures
                """,
                week_key, status, next_retry_at, SYSTEM_FAILURE_LIMIT, timedelta(minutes=WEEKLY_RETRY_MINUTES),
            )
            await _close_processed_week(conn, week_key)
            return failures


async def record_system_failure(week_key, now=None):
    """Count a service-wide Telegram refusal without condemning recipients."""
    if DB_POOL is None:
        return 0
    now = now or datetime.now(timezone.utc)
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, week_key)
            return await conn.fetchval(
                """
                UPDATE lmu_week_state SET
                    system_failures=system_failures+1,
                    next_retry_at=GREATEST(next_retry_at, $2::timestamptz + $3::interval),
                    updated_at=NOW()
                 WHERE week_key=$1 RETURNING system_failures
                """,
                week_key, now, timedelta(minutes=WEEKLY_RETRY_MINUTES),
            )


async def release_recipient_after_service_failure(week_key, chat_id, attempt_id):
    """Roll back the claim for a global Telegram refusal (e.g. 401).

    The service failure is not a recipient fault: the personal attempt counter
    must not grow, and the recipient stays claimable for a normal resume.
    """
    if DB_POOL is None:
        return
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, week_key)
            await conn.execute(
                """
                UPDATE lmu_week_recipient
                   SET status='pending',
                       attempts=GREATEST(attempts-1, 0),
                       error_code='service_unavailable',
                       lease_until=NULL,
                       next_retry_at=NULL,
                       finished_at=NULL,
                       updated_at=NOW()
                 WHERE week_key=$1 AND chat_id=$2 AND attempt_id=$3
                   AND status='sending' AND lease_until > clock_timestamp()
                """,
                week_key, chat_id, attempt_id,
            )


async def _close_processed_week(conn, key):
    closed = await conn.fetchval(
        """
        UPDATE lmu_week_state w
           SET send_completed_at=clock_timestamp(), next_retry_at=NULL, updated_at=NOW()
         WHERE week_key=$1 AND send_started_at IS NOT NULL AND send_completed_at IS NULL
           AND NOT EXISTS (SELECT 1 FROM lmu_week_recipient r WHERE r.week_key=w.week_key
                            AND r.status IN ('pending','deferred','sending'))
        RETURNING TRUE
        """, key,
    )
    if closed:
        await conn.execute(
            "UPDATE lmu_job SET state='completed', lease_until=NULL, attempt_id=NULL, "
            "owner_id=NULL, updated_at=NOW() WHERE week_key=$1 AND state IN ('planned','expired','running')",
            key,
        )
    return closed


async def _renew_recipient(key, chat_id, attempt_id, *, job=None):
    job_id, job_attempt = job or (None, None)
    async with DB_POOL.acquire() as conn:
        status = await conn.execute(
            """
            UPDATE lmu_week_recipient SET lease_until=clock_timestamp()+$4::interval
             WHERE week_key=$1 AND chat_id=$2 AND attempt_id=$3 AND status='sending'
               AND lease_until > clock_timestamp()
               AND ($5::text IS NULL OR EXISTS (
                   SELECT 1 FROM lmu_job j
                    WHERE j.job_id=$5 AND j.week_key=$1 AND j.attempt_id=$6 AND j.state='running'
                      AND j.lease_until > clock_timestamp()))
            """,
            key, chat_id, attempt_id, timedelta(minutes=RECIPIENT_LEASE_MINUTES), job_id, job_attempt,
        )
    return _rowcount(status) == 1


async def ensure_notification(week_key):
    if DB_POOL is None:
        return
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, week_key)
            await _ensure_week_row(conn, week_key)
            await conn.execute(
                """
                INSERT INTO lmu_admin_notification (week_key, kind, state, next_retry_at)
                SELECT $1, 'final_alert', 'pending', max(next_retry_at)
                  FROM lmu_admin_notification WHERE week_key=$1 AND kind<>'final_alert' AND state='pending'
                ON CONFLICT (week_key, kind) DO UPDATE
                    SET next_retry_at=greatest(lmu_admin_notification.next_retry_at, EXCLUDED.next_retry_at)
                    WHERE lmu_admin_notification.state='pending' AND EXCLUDED.next_retry_at IS NOT NULL
                """,
                week_key,
            )


async def claim_notification(week_key, kind):
    if DB_POOL is None:
        return True, str(uuid.uuid4())
    attempt = str(uuid.uuid4())
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, week_key)
            await conn.execute(
                """
                UPDATE lmu_admin_notification SET state='suppressed', error_code='legacy_alert', updated_at=NOW()
                 WHERE week_key=$1 AND kind='final_alert' AND state='pending'
                   AND EXISTS (SELECT 1 FROM lmu_admin_notification
                               WHERE week_key=$1 AND kind<>'final_alert' AND state IN ('delivered','uncertain'))
                """, week_key,
            )
            await conn.execute(
                "UPDATE lmu_admin_notification SET state='suppressed', error_code='merged_alert', updated_at=NOW() "
                "WHERE week_key=$1 AND kind<>'final_alert' AND state='pending'",
                week_key,
            )
            row = await conn.fetchrow(
                """
                UPDATE lmu_admin_notification
                   SET state='reserved', attempt_id=$3, owner_id=$4,
                       lease_until=clock_timestamp() + INTERVAL '2 minutes', updated_at=NOW()
                 WHERE week_key=$1 AND kind=$2 AND state='pending'
                   AND (next_retry_at IS NULL OR next_retry_at <= clock_timestamp())
                   AND NOT EXISTS (SELECT 1 FROM lmu_admin_notification
                                   WHERE week_key=$1 AND kind<>'final_alert' AND state='reserved')
                RETURNING attempt_id
                """,
                week_key, kind, attempt, OWNER_ID,
            )
    return row is not None, attempt


async def finish_notification(week_key, kind, attempt_id, state,
                              error_code=None, next_retry_at=None):
    if DB_POOL is None:
        return
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            """
            UPDATE lmu_admin_notification
               SET state=$4, error_code=COALESCE($5, error_code),
                    next_retry_at=$6, lease_until=NULL, updated_at=NOW()
              WHERE week_key=$1 AND kind=$2 AND attempt_id=$3 AND state='reserved'
                AND lease_until > clock_timestamp()
            """,
            week_key, kind, attempt_id, state, error_code, next_retry_at,
        )


async def ensure_subscriber(chat_id):
    """Новая запись всегда создаётся НЕ подписанной (daily=0), без DEFAULT БД."""
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            "INSERT INTO subscribers (chat_id, daily) VALUES ($1, 0) ON CONFLICT (chat_id) DO NOTHING",
            chat_id
        )


async def subscribe(chat_id):
    """Только явная подписка активирует daily=1; операция атомарна."""
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO subscribers (chat_id, daily) VALUES ($1, 1) ON CONFLICT (chat_id) DO NOTHING",
                chat_id
            )
            await conn.execute("UPDATE subscribers SET daily=1 WHERE chat_id=$1", chat_id)


async def track_user(chat_id):
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            "INSERT INTO users (chat_id) VALUES ($1) ON CONFLICT (chat_id) DO UPDATE SET last_seen=NOW()",
            chat_id
        )


async def unsubscribe(chat_id):
    """Атомарно деактивировать подписку; новый чат создаётся сразу с daily=0."""
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO subscribers (chat_id, daily) VALUES ($1, 0)
            ON CONFLICT (chat_id) DO UPDATE SET daily=0
            """,
            chat_id
        )


async def _renew_notification(key, kind, attempt_id):
    async with DB_POOL.acquire() as conn:
        status = await conn.execute(
            "UPDATE lmu_admin_notification SET lease_until=clock_timestamp()+$4::interval "
            "WHERE week_key=$1 AND kind=$2 AND attempt_id=$3 AND state='reserved' "
            "AND lease_until > clock_timestamp()",
            key, kind, attempt_id, timedelta(minutes=ADMIN_NOTIFY_LEASE_MINUTES),
        )
    return _rowcount(status) == 1


async def set_subscription_from_update(chat_id, daily, update_id):
    """The newest Telegram consent action wins, even on concurrent deliveries."""
    async with DB_POOL.acquire() as conn:
        return await conn.fetchval(
            """
            INSERT INTO subscribers (chat_id, daily, subscription_update_id, subscription_updated_at)
            VALUES ($1, $2, $3, clock_timestamp())
            ON CONFLICT (chat_id) DO UPDATE SET
                daily = EXCLUDED.daily,
                subscription_update_id = EXCLUDED.subscription_update_id,
                subscription_updated_at = clock_timestamp()
            WHERE subscribers.subscription_update_id IS NULL
               OR subscribers.subscription_update_id < EXCLUDED.subscription_update_id
               OR subscribers.subscription_updated_at <= clock_timestamp() - $4::interval
            RETURNING TRUE
            """,
            chat_id, daily, update_id, UPDATE_RETRY_WINDOW,
        )


async def is_subscribed(chat_id):
    async with DB_POOL.acquire() as conn:
        row = await conn.fetchrow("SELECT 1 FROM subscribers WHERE chat_id=$1 AND daily=1", chat_id)
    return row is not None


async def all_subscribers(only_daily: bool = False):
    async with DB_POOL.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT chat_id, notify_24h, notify_1h, notify_start, daily, tz, offset_minutes, lang
            FROM subscribers
            WHERE (NOT $1::boolean) OR daily = 1
            """,
            only_daily,
        )
    return [tuple(r.values()) for r in rows]


async def get_tz(chat_id):
    async with DB_POOL.acquire() as conn:
        row = await conn.fetchrow("SELECT tz FROM subscribers WHERE chat_id=$1", chat_id)
    return row["tz"] if row and row["tz"] else "UTC"


async def get_offset_minutes(chat_id):
    async with DB_POOL.acquire() as conn:
        row = await conn.fetchrow("SELECT offset_minutes FROM subscribers WHERE chat_id=$1", chat_id)
    return (row["offset_minutes"] or 0) if row else 0


async def get_lang(chat_id):
    async with DB_POOL.acquire() as conn:
        row = await conn.fetchrow("SELECT lang FROM subscribers WHERE chat_id=$1", chat_id)
    return (row["lang"] if row and row["lang"] else "ru")


async def set_lang(chat_id, lang):
    await ensure_subscriber(chat_id)
    async with DB_POOL.acquire() as conn:
        await conn.execute("UPDATE subscribers SET lang=$1 WHERE chat_id=$2", lang, chat_id)


async def get_feedback_mode(chat_id):
    async with DB_POOL.acquire() as conn:
        row = await conn.fetchrow("SELECT feedback_mode FROM subscribers WHERE chat_id=$1", chat_id)
    return bool(row and row["feedback_mode"])


async def set_feedback_mode(chat_id, mode):
    await ensure_subscriber(chat_id)
    async with DB_POOL.acquire() as conn:
        await conn.execute("UPDATE subscribers SET feedback_mode=$1 WHERE chat_id=$2", 1 if mode else 0, chat_id)


async def set_tz(chat_id, tz=None, offset_minutes=0):
    await ensure_subscriber(chat_id)
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            "UPDATE subscribers SET tz=$1, offset_minutes=$2 WHERE chat_id=$3",
            tz or "UTC", offset_minutes, chat_id
        )


def valid_tz(tz):
    if tz is None:
        return False
    try:
        ZoneInfo(tz)
        return True
    except Exception:
        return parse_offset(tz) is not None


MIN_OFFSET_MINUTES = -12 * 60
MAX_OFFSET_MINUTES = 14 * 60


def parse_offset(s):
    if not isinstance(s, str):
        return None
    s = s.strip().replace("UTC", "").replace("utc", "").strip()
    m = re.match(r"^([+-])(\d{1,2})(?::?(\d{2}))?$", s)
    if not m:
        return None
    sign = 1 if m.group(1) == "+" else -1
    hours = int(m.group(2))
    mins = int(m.group(3)) if m.group(3) else 0
    if mins >= 60:
        return None
    off = sign * (hours * 60 + mins)
    if not MIN_OFFSET_MINUTES <= off <= MAX_OFFSET_MINUTES:
        return None
    return off


def resolve_timezone(tz_name, offset_minutes=0):
    try:
        if not tz_name or tz_name == "UTC":
            off = 0 if offset_minutes is None else offset_minutes
            if not isinstance(off, int) or isinstance(off, bool) or not MIN_OFFSET_MINUTES <= off <= MAX_OFFSET_MINUTES:
                raise ValueError("invalid offset")
            hours, minutes = divmod(abs(off), 60)
            label = f"UTC{'+' if off >= 0 else '-'}{hours}" + (f":{minutes:02d}" if minutes else "")
            return timezone(timedelta(minutes=off)), label
        return ZoneInfo(tz_name), tz_name
    except Exception:
        logger.warning("invalid stored timezone; falling back to UTC")
        return timezone.utc, "UTC+0"


def get_tzinfo(tz_name, offset_minutes=0):
    return resolve_timezone(tz_name, offset_minutes)[0]


def tz_label(tz_name, offset_minutes=0):
    return resolve_timezone(tz_name, offset_minutes)[1]


async def get_tzinfo_for(chat_id):
    tz = await get_tz(chat_id)
    off = await get_offset_minutes(chat_id)
    return get_tzinfo(tz, off), tz, off


async def already_sent(event_id, chat_id, kind):
    async with DB_POOL.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT 1 FROM sent WHERE event_id=$1 AND chat_id=$2 AND kind=$3",
            event_id, chat_id, kind
        )
    return row is not None


async def mark_sent(event_id, chat_id, kind):
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            "INSERT INTO sent (event_id, chat_id, kind) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING",
            event_id, chat_id, kind
        )


async def cleanup_inactive(days=90):
    async with DB_POOL.acquire() as conn:
        status = await conn.execute(
            """
            DELETE FROM users u
            WHERE u.last_seen < NOW() - ($1::int * INTERVAL '1 day')
              AND NOT EXISTS (SELECT 1 FROM subscribers s WHERE s.chat_id = u.chat_id)
            """,
            days,
        )
    logger.info("cleanup_inactive: %s (subscribers are never deleted)", status)


# ---------- RaceControl parser ----------
def resolve_badge_datetime(day, mon, hour, minute, now):
    """H6: ближайший кандидат в горизонте −2/+14 дней, без сдвига только по признаку «прошло»."""
    candidates = []
    for year in (now.year - 1, now.year, now.year + 1):
        try:
            dt = datetime(year, mon, day, hour, minute, tzinfo=timezone.utc)
        except ValueError:
            continue
        delta = dt - now
        if (-timedelta(days=DAILY_HORIZON_PAST_DAYS) <= delta
                <= timedelta(days=DAILY_HORIZON_FUTURE_DAYS)):
            candidates.append((dt, delta))
    if not candidates:
        return None
    return min(candidates, key=lambda p: (abs(p[1]), p[1]))[0]


async def fetch_racecontrol_events(*, before_request=None):
    last_err = None
    for attempt in range(3):
        try:
            async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
                if before_request is not None:
                    await before_request()
                r = await client.get(RC_URL, headers={
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Language": "en-US,en;q=0.9",
                })
                r.raise_for_status()
                try:
                    return parse_rc_html(r.text)
                except (ScheduleParseError, ScheduleValidationError):
                    raise
                except Exception as exc:
                    raise ScheduleParseError(_safe_error(exc)) from exc
        except (ScheduleParseError, ScheduleValidationError, ScheduleWriteError):
            raise
        except Exception as e:
            last_err = e
            await asyncio.sleep(5)
    raise last_err


def _slug(value):
    return re.sub(r"[^a-z0-9]+", "-", str(value).lower()).strip("-") or "x"


def _disambiguate_ids(events):
    """ID без коллизий не трогаем; при коллизии добавляем категорию и трассу."""
    groups = {}
    for e in events:
        groups.setdefault(e["id"], []).append(e)
    used = set(groups)
    for original in sorted(groups):
        group = groups[original]
        if len(group) < 2:
            continue
        for e in group:
            suffix = f"{_slug(e.get('class'))}-{_slug(e.get('track'))}"
            base = f"{original}-{suffix}"
            candidate = base
            counter = 1
            while candidate in used:
                candidate = f"{base}-{counter}"
                counter += 1
            used.add(candidate)
            e["id"] = candidate
    return events


def parse_rc_html(html, now=None):
    """Строгий парсер: любая необработанная карточка/поле/бейдж = partial failure."""
    now = now or datetime.now(timezone.utc)
    soup = BeautifulSoup(html, "html.parser")
    cards = soup.find_all("div", class_="scheduled-race-card")
    diagnostics = {
        "cards_found": len(cards),
        "cards_processed": 0,
        "cards_with_badges": 0,
        "cards_without_badges": 0,
        "cards_missing_fields": 0,
        "containers_found": 0,
        "containers_with_badges": 0,
        "containers_empty": 0,
        "cards_without_container": 0,
        "structure_mismatch": 0,
        "badges_seen": 0,
        "badges_parsed": 0,
        "badges_failed": 0,
        "duplicate_badges": 0,
    }
    # Independent completeness anchor: the confirmed RaceControl block always
    # keeps h4, race-header and marquee-content together. A card that drops out
    # of the CSS selector must still be visible here, otherwise the schedule is
    # partial and must not be published as a new weekly composition.
    independent = []
    for heading in soup.find_all("h4"):
        block = heading.parent
        if block is None:
            continue
        # The badge container may be nested deeper inside the race block
        # (race-info > wrapper > marquee > marquee-content).
        if block.find("div", class_="marquee-content") is None:
            continue
        if not block.find_all("div", class_="race-header", recursive=False):
            continue
        independent.append((heading.get_text(strip=True), block))
    parsed_ids = {id(card) for card in cards}
    # Match each independent race block to its parsed card individually:
    # orphan blocks must not collapse to one id(None), and two blocks inside
    # one card must not collapse to a single matched card.
    anchored_cards = set()
    extra_blocks = 0
    unanchored_blocks = 0
    for _, block in independent:
        owner = next((a for a in (block, *block.parents) if id(a) in parsed_ids), None)
        if owner is None:
            unanchored_blocks += 1
        elif id(owner) in anchored_cards:
            extra_blocks += 1
        else:
            anchored_cards.add(id(owner))
    diagnostics["structure_mismatch"] = (
        unanchored_blocks + extra_blocks + len(parsed_ids - anchored_cards)
    )

    events = []
    for card in cards:
        title_el = card.find("h4")
        title = title_el.get_text(strip=True) if title_el else "Unknown"
        tier_el = card.find("span", class_="tier-badge")
        tier = tier_el.get_text(strip=True) if tier_el else ""
        track = ""
        duration = ""
        duration_found = False
        for header in card.find_all("div", class_="race-header"):
            spans = header.find_all("span")
            if len(spans) >= 2:
                label = spans[0].get_text(strip=True).lower()
                if "track" in label:
                    track = spans[-1].get_text(strip=True)
                if "duration" in label:
                    duration_found = True
                    duration = spans[-1].get_text(strip=True)
        missing = []
        if not title or title == "Unknown":
            missing.append("title")
        if not track:
            missing.append("track")
        if not tier:
            missing.append("class")
        if not duration_found:
            missing.append("duration")
        if missing:
            diagnostics["cards_missing_fields"] += 1
            continue

        marquees = card.find_all("div", class_="marquee-content")
        diagnostics["containers_found"] += len(marquees)
        if not marquees:
            diagnostics["cards_without_container"] += 1
            diagnostics["cards_without_badges"] += 1
            continue
        badges = []
        for marquee in marquees:
            found = marquee.find_all("span", class_="badge")
            if not found:
                diagnostics["containers_empty"] += 1
            else:
                diagnostics["containers_with_badges"] += 1
            badges.extend(found)
        if not badges:
            diagnostics["cards_without_badges"] += 1
            continue
        diagnostics["cards_with_badges"] += 1
        card_events = 0
        for badge in badges:
            text = badge.get_text(strip=True)
            diagnostics["badges_seen"] += 1
            m = re.fullmatch(r"(\d{1,2})\s+(\w{3})\s+at\s+(\d{1,2}):(\d{2})(am|pm)", text, re.I)
            if not m:
                diagnostics["badges_failed"] += 1
                continue
            day = int(m.group(1))
            mon = MONTHS.get(m.group(2).lower()[:3])
            hour = int(m.group(3))
            minute = int(m.group(4))
            if not mon or not (1 <= day <= 31) or not (1 <= hour <= 12) or not (0 <= minute <= 59):
                diagnostics["badges_failed"] += 1
                continue
            ap = m.group(5).lower()
            if ap == "pm" and hour != 12:
                hour += 12
            if ap == "am" and hour == 12:
                hour = 0
            dt = resolve_badge_datetime(day, mon, hour, minute, now)
            if dt is None:
                diagnostics["badges_failed"] += 1
                continue
            start = dt.strftime("%Y-%m-%dT%H:%M:%SZ")
            candidate = {
                "id": f"rc-{title.lower().replace(' ', '-')}-{dt.strftime('%Y%m%d%H%M')}",
                "title": title,
                "series": "Daily Race",
                "track": track,
                "class": tier.capitalize(),
                "duration": duration,
                "start_utc": start,
                "sessions": [{"name": "Race", "start_utc": start}],
                "url": RC_URL,
            }
            if any(all(candidate.get(k) == old.get(k) for k in
                       ("title", "track", "class", "duration", "start_utc")) for old in events):
                # Полный дубликат того же мероприятия и времени: объединяем, не считая ошибкой.
                diagnostics["duplicate_badges"] += 1
                card_events += 1
                continue
            events.append(candidate)
            card_events += 1
        if card_events:
            diagnostics["cards_processed"] += 1
    events = _disambiguate_ids(events)
    diagnostics["badges_parsed"] = len(events)

    if diagnostics["cards_found"] == 0:
        raise ScheduleParseError("no race cards")
    if diagnostics["cards_missing_fields"]:
        raise ScheduleValidationError("cards with missing required fields")
    if diagnostics["cards_without_container"]:
        raise ScheduleParseError("card without marquee container")
    if diagnostics["structure_mismatch"]:
        raise ScheduleParseError("incomplete schedule: race card missing from selector")
    if diagnostics["containers_empty"]:
        raise ScheduleParseError("empty marquee container")
    if diagnostics["cards_without_badges"] or diagnostics["badges_seen"] == 0:
        raise ScheduleParseError("cards without time badges")
    if (diagnostics["badges_failed"]
            or diagnostics["badges_parsed"] + diagnostics["duplicate_badges"] != diagnostics["badges_seen"]):
        raise ScheduleParseError("partial badge parsing")
    return ParseResult(events=events, diagnostics=diagnostics)


# ---------- Stage 2: единый механизм обновления ----------
_last_rc_update = None
_last_rc_attempt = None
_last_rc_success = None
_inflight_task = None
_weekly_dispatch_week = None
_weekly_alerted_week = None
_daily_alerted_day = None
_week_control_error_week = None
_blocked_control_weeks: set[str] = set()
_weekly_dispatch_lock = asyncio.Lock()
_boot_monotonic = time.monotonic()
_shutting_down = False
_shutdown_deadline = None
_stop_event = None
_app_runner = None


def _validate_events(events, now=None):
    if not isinstance(events, list) or not events:
        return False, "empty events"
    seen = set()
    for e in events:
        if not isinstance(e, dict):
            return False, "non-dict event"
        raw = e.get("start_utc")
        if not isinstance(raw, str):
            return False, "missing start_utc"
        try:
            dt = parse_dt(raw)
        except Exception:
            return False, "invalid start_utc"
        if dt.tzinfo is None:
            return False, "naive start_utc"
        if now is not None and not (
            now - timedelta(days=DAILY_HORIZON_PAST_DAYS) <= dt
            <= now + timedelta(days=DAILY_HORIZON_FUTURE_DAYS)
        ):
            return False, "start outside horizon"
        for key in ("id", "title", "track", "class", "duration"):
            if not isinstance(e.get(key), str):
                return False, "invalid " + key
        if not isinstance(e.get("sessions"), list):
            return False, "invalid sessions"
        eid = e["id"]
        if not eid or eid in seen:
            return False, "duplicate or empty id"
        seen.add(eid)
    return True, None


def _write_cache_atomic(events):
    fd, tmp = None, None
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(DATA_DIR), prefix=".rc_schedule-", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            fd = None
            json.dump(events, f, ensure_ascii=False, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, RC_CACHE_PATH)
        tmp = None
    except Exception as exc:
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass
        if tmp is not None:
            try:
                os.unlink(tmp)
            except OSError:
                pass
        raise ScheduleWriteError(_safe_error(exc)) from exc


async def _perform_update(force, reason, job=None, before_request=None):
    global _last_rc_attempt, _last_rc_success, _last_rc_update, _blocked_control_weeks
    started = datetime.now(timezone.utc)
    if (not force and _last_rc_success
            and (started - _last_rc_success.finished_at).total_seconds() < UPDATE_MIN_INTERVAL_SECONDS):
        skipped = UpdateResult(reason, UpdateOutcome.SKIPPED_THROTTLE.value, 0,
                               started, started)
        _last_rc_attempt = skipped
        return skipped
    outcome = UpdateOutcome.FAILED_FETCH
    error = None
    result = None
    cancelled = False
    authoritative = DB_POOL is not None and capture_allowed(started, control_target_week(started))
    capture_attempt_id = await begin_control_capture(started, job=job) if authoritative else None
    if authoritative and capture_attempt_id is None:
        failed = UpdateResult(reason, UpdateOutcome.FAILED_WRITE.value, 0, started,
                              datetime.now(timezone.utc), error="control_capture_mark_failed")
        _last_rc_attempt = failed
        return failed
    try:
        parsed = (await fetch_racecontrol_events() if before_request is None
                  else await fetch_racecontrol_events(before_request=before_request))
        diagnostics = parsed.diagnostics
        ok, err = _validate_events(parsed.events, started)
        if not ok:
            raise ScheduleValidationError(err)
        snapshot = copy.deepcopy(parsed.events)
        composition_signature, times_signature = compute_signatures(snapshot)
        if DB_POOL is None:
            _write_cache_atomic(snapshot)
        finished = datetime.now(timezone.utc)
        result = UpdateResult(
            reason=reason,
            outcome=UpdateOutcome.SUCCESS.value,
            count=len(snapshot),
            started_at=started,
            finished_at=finished,
            _snapshot=tuple(snapshot),
            composition_signature=composition_signature,
            times_signature=times_signature,
            diagnostics=diagnostics,
        )
        if DB_POOL is not None:
            if not await publish_schedule(result, capture_attempt_id, job=job):
                raise ScheduleWriteError("persistent_publish_failed")
            _cache_committed_schedule(snapshot, finished)
        _last_rc_success = result
        _last_rc_update = finished
        outcome = UpdateOutcome.SUCCESS
        if DB_POOL is None and maybe_capture_week_control(result) == "error":
            logger.error("week control signature was not saved for the target cycle")
    except ScheduleParseError as exc:
        _blocked_control_weeks.add(control_target_week(started))
        result, outcome, error = None, UpdateOutcome.FAILED_PARSE, _safe_error(exc)
    except ScheduleValidationError as exc:
        _blocked_control_weeks.add(control_target_week(started))
        result, outcome, error = None, UpdateOutcome.FAILED_VALIDATION, _safe_error(exc)
    except ScheduleWriteError as exc:
        result, outcome, error = None, UpdateOutcome.FAILED_WRITE, _safe_error(exc)
    except asyncio.CancelledError:
        cancelled = True
        raise
    except Exception as exc:
        result, outcome, error = None, UpdateOutcome.FAILED_FETCH, _safe_error(exc)
    finally:
        if capture_attempt_id and (result is None or cancelled):
            try:
                async with DB_POOL.acquire() as conn:
                    await _fail_capture(conn, control_target_week(started), capture_attempt_id)
            except Exception as exc:
                logger.warning("control capture failure not recorded: %s", _safe_error(exc))
        if result is None and not cancelled:
            result = UpdateResult(reason, outcome.value, 0, started,
                                  datetime.now(timezone.utc), error=error)
        if result is not None:
            _last_rc_attempt = result
    return result


async def update_rc_cache(*, force=False, reason="manual", job=None, before_request=None):
    """Единая точка обновления: coalescing без параллельных загрузок."""
    global _inflight_task
    if _inflight_task is None or _inflight_task.done():
        task = asyncio.create_task(_perform_update(force, reason, job, before_request))

        def _clear(done):
            global _inflight_task
            if _inflight_task is done:
                _inflight_task = None
            if not done.cancelled() and done.exception() is not None:
                logger.error("update task failed: %s", _safe_error(done.exception()))

        task.add_done_callback(_clear)
        _inflight_task = task
    return await asyncio.shield(_inflight_task)


def verify_week_confirmation(result, now=None, control=None, manual=False, *, key=None, persisted=False):
    """Gate: проверяет время, подпись, состав и актуальные старты без доверия флагам."""
    if result is None or not getattr(result, "ok", False):
        return False
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        return False
    from_db = key is not None
    key = key or (manual_cycle_key(now) if manual else week_key(now))
    tue = _week_start(key)
    if not from_db and key in _blocked_control_weeks:
        return False
    if manual:
        confirm_at, window_end = manual_send_window(key)
    else:
        confirm_at = tue + timedelta(hours=WEEKLY_PREPARE_HOUR, minutes=WEEKLY_PREPARE_MINUTE)
        window_end = tue + timedelta(
            hours=WEEKLY_PREPARE_HOUR + WEEKLY_WINDOW_HOURS,
            minutes=WEEKLY_PREPARE_MINUTE,
        )
    if not (confirm_at <= now < window_end):
        return False
    started = result.started_at
    finished = result.finished_at
    if started is None or finished is None or started.tzinfo is None or finished.tzinfo is None:
        return False
    load_windows = [(confirm_at, window_end)]
    if manual and persisted:
        load_windows.append((tue + timedelta(hours=10, minutes=25), auto_send_window(key)[1]))
    if not any(start <= started <= finished < end for start, end in load_windows):
        return False
    if finished > now:  # результат не может быть из будущего относительно текущего времени
        return False
    if control is None:
        control = load_week_control(key)
    if not control or control.get("week_key") != key:
        return False
    if not _valid_signature(control.get("composition_signature")):
        return False
    try:
        captured = datetime.fromisoformat(control["captured_at"])
    except Exception:
        return False
    if captured.tzinfo is None:
        return False
    if from_db and not capture_allowed(captured, key):
        return False
    if not from_db and not (tue - timedelta(days=7) <= captured <= tue + timedelta(hours=WEEK_CONTROL_HOUR)):
        return False
    if not _valid_signature(result.composition_signature):
        return False
    if result.composition_signature == control["composition_signature"]:
        return False
    for e in result.snapshot:
        try:
            dt = parse_dt(e["start_utc"])
        except Exception:
            continue
        if 0 <= (dt - now).total_seconds() <= 7 * 86400:
            return True
    return False


def guard_job(name):
    """Логирование без админ-алерта: алерт — решение оркестратора цикла."""
    def deco(fn):
        @wraps(fn)
        async def wrapper(*args, **kwargs):
            try:
                return await fn(*args, **kwargs)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("job %s failed: %s", name, _safe_error(exc))
                raise
        return wrapper
    return deco


async def alert_admin(text, reply_markup=None):
    if not ADMIN_CHAT_ID:
        return
    try:
        await bot.send_message(int(ADMIN_CHAT_ID), text, reply_markup=reply_markup)
    except Exception as exc:
        logger.warning("admin alert delivery failed: %s", _safe_error(exc))


@guard_job("daily_update")
async def daily_update_job(attempt=1):
    global _daily_alerted_day
    if DB_POOL is not None:
        await _run_daily_update()
        return
    reason = "daily" if attempt <= 1 else "daily_retry"
    try:
        result = await update_rc_cache(force=True, reason=reason)
    except Exception as exc:
        result = None
        logger.error("daily update attempt failed: %s", _safe_error(exc))
    if result is not None and result.ok:
        return
    day = datetime.now(timezone.utc).date().isoformat()
    if attempt < DAILY_MAX_ATTEMPTS:
        scheduler.add_job(
            daily_update_job, "date",
            run_date=datetime.now(timezone.utc) + timedelta(minutes=DAILY_RETRY_MINUTES),
            kwargs={"attempt": attempt + 1},
        )
        return
    if _daily_alerted_day != day:
        _daily_alerted_day = day
        err = result.error if result is not None else "exception"
        await alert_admin(f"⛔ Ежедневное обновление не удалось после {attempt} попыток: {err}")


async def _weekly_pre_send_retry(attempt, now):
    """Один повтор через общий weekly-цикл; до начала отправки полная рассылка не потеряна."""
    tue = racing_week_start(now)
    window_end = tue + timedelta(
        hours=WEEKLY_PREPARE_HOUR + WEEKLY_WINDOW_HOURS,
        minutes=WEEKLY_PREPARE_MINUTE,
    )
    run_date = now + timedelta(minutes=WEEKLY_RETRY_MINUTES)
    if run_date <= window_end:
        key = week_key(now)
        try:
            scheduler.add_job(weekly_cycle, "date", run_date=run_date,
                              id=f"weekly_cycle:{key}",
                              kwargs={"attempt": attempt + 1}, replace_existing=True)
        except Exception:
            pass
    else:
        await _weekly_final_alert(now)


async def _weekly_final_alert(now):
    global _weekly_alerted_week
    key = week_key(now)
    if DB_POOL is not None:
        await ensure_notification(key)
        return
    if _weekly_alerted_week == key:
        return
    _weekly_alerted_week = key
    await alert_admin("⛔ Окно повторных попыток завершилось; рассылка пропущена.")


async def _job_update(job, reason, lost):
    async def before_request():
        if lost.is_set():
            raise ScheduleWriteError("job_lease_lost")
        renewed = await _renew_job(*job[:2])
        if not renewed or lost.is_set():
            raise ScheduleWriteError("job_lease_lost")

    try:
        return await update_rc_cache(force=True, reason=reason, job=job, before_request=before_request)
    except Exception as exc:
        logger.warning("%s update failed: %s", reason, _safe_error(exc))
        return None


async def _ensure_daily_job():
    job_id = "daily_update"
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, job_id)
            now = await _db_now(conn)
            slot = now.replace(hour=0, minute=25, second=0, microsecond=0)
            if now < slot:
                return
            payload = json.dumps({"date": slot.date().isoformat(), "attempt": 1})
            await conn.execute(
                """
                INSERT INTO lmu_job (job_id, kind, run_at, payload) VALUES ($1, $1, $2, $3::jsonb)
                ON CONFLICT (job_id) DO UPDATE SET state='planned', run_at=$2, payload=$3::jsonb,
                    attempt_id=NULL, owner_id=NULL, lease_until=NULL, updated_at=NOW()
                WHERE lmu_job.payload->>'date' < $3::jsonb->>'date'
                  AND (lmu_job.state <> 'running' OR lmu_job.lease_until <= clock_timestamp())
                """,
                job_id, slot, payload,
            )
    return slot.date().isoformat()


async def _run_daily_update():
    day = await _ensure_daily_job()
    if day is not None:
        await _run_daily_retry(day)


async def _run_daily_retry(day):
    job_id = "daily_update"
    async with DB_POOL.acquire() as conn:
        row = await conn.fetchrow("SELECT run_at, payload FROM lmu_job WHERE job_id=$1", job_id)
    if not row or _json(row["payload"])["date"] != day:
        return
    claimed, attempt_id = await claim_job(job_id, job_id, None, row["run_at"], daily_date=day)
    if not claimed:
        return
    async with _keep_lease(lambda: _renew_job(job_id, attempt_id)) as lost:
        async with DB_POOL.acquire() as conn:
            actual = await conn.fetchrow(
                "SELECT payload, clock_timestamp() AS now FROM lmu_job WHERE job_id=$1 AND attempt_id=$2",
                job_id, attempt_id,
            )
        if not actual or _json(actual["payload"])["date"] != day:
            return
        if actual["now"].date().isoformat() != day:
            await finish_job(job_id, attempt_id, "abandoned")
            return
        attempt = _json(actual["payload"])["attempt"]
        reason = "daily" if attempt == 1 else "daily_retry"
        result = await _job_update((job_id, attempt_id, None), reason, lost)
        if lost.is_set():
            return
        if result and result.ok:
            await finish_job(job_id, attempt_id)
            return
        async with DB_POOL.acquire() as conn:
            now = await _db_now(conn)
        retry_at = now + timedelta(minutes=DAILY_RETRY_MINUTES)
        if attempt < DAILY_MAX_ATTEMPTS and retry_at.date().isoformat() == day:
            await reschedule_job(job_id, retry_at, attempt_id=attempt_id,
                                 payload={"date": day, "attempt": attempt + 1})
        elif await finish_job(job_id, attempt_id, "abandoned"):
            err = result.error if result else "exception"
            await alert_admin(f"⛔ Ежедневное обновление не удалось после {attempt} попыток: {err}")


async def _prepare_week(key):
    start = _week_start(key) + timedelta(hours=WEEKLY_PREPARE_HOUR, minutes=WEEKLY_PREPARE_MINUTE)
    send_at, end = auto_send_window(key)
    async with DB_POOL.acquire() as conn:
        if not in_window(await _db_now(conn), (start, end)):
            return
    job_id = f"weekly_cycle:{key}"
    claimed, attempt_id = await claim_job(job_id, "weekly_cycle", key, start)
    if not claimed:
        return
    async with _keep_lease(lambda: _renew_job(job_id, attempt_id)) as lost:
        week = await get_week_row(key)
        if week["manual_hold"] or week["send_completed_at"]:
            await finish_job(job_id, attempt_id, "abandoned")
            return
        result = None
        if week["snapshot_id"] is None and not week["send_started_at"]:
            reason = "weekly_retry" if week["attempt_count"] else "weekly_prepare"
            result = await _job_update((job_id, attempt_id, key), reason, lost)
        if lost.is_set():
            return
        async with DB_POOL.acquire() as conn:
            async with conn.transaction():
                await _lock_week(conn, key)
                if not await _owns_job(conn, job_id, attempt_id):
                    return
                now = await _db_now(conn)
                row = await conn.fetchrow("SELECT * FROM lmu_week_state WHERE week_key=$1", key)
                if not in_window(now, (start, end)) or row["manual_hold"] or row["send_completed_at"]:
                    await _transition_job(conn, job_id, attempt_id, "abandoned")
                    return
                candidate = _result_from_week(row) if row["snapshot_id"] else result
                if await _check_week(conn, key, row, candidate, now):
                    snapshot_id = row["snapshot_id"] or await confirm_week_snapshot(conn, candidate, key)
                    if snapshot_id is None:
                        raise RuntimeError("snapshot_not_confirmed")
                    await _insert_job(conn, f"weekly_digest:{key}", "weekly_digest", key, max(send_at, now))
                    if not await _transition_job(conn, job_id, attempt_id, "completed"):
                        raise RuntimeError("job_lost")
                else:
                    retry = now + timedelta(minutes=WEEKLY_RETRY_MINUTES)
                    await conn.execute(
                        "UPDATE lmu_week_state SET attempt_count=attempt_count+1, updated_at=NOW() "
                        "WHERE week_key=$1", key,
                    )
                    if not await _transition_job(
                        conn, job_id, attempt_id, "planned" if retry < end else "abandoned", retry,
                    ):
                        raise RuntimeError("job_lost")


@guard_job("weekly_cycle")
async def weekly_cycle(attempt=1):
    if os.getenv("DISABLE_AUTO_DIGEST", "").lower() in ("1", "true", "yes"):
        logger.info("weekly_cycle skipped: DISABLE_AUTO_DIGEST is set")
        return
    now = datetime.now(timezone.utc)
    if DB_POOL is not None:
        await _prepare_week(week_key(now))
        return
    tue = racing_week_start(now)
    key = tue.date().isoformat()
    window_end = tue + timedelta(
        hours=WEEKLY_PREPARE_HOUR + WEEKLY_WINDOW_HOURS,
        minutes=WEEKLY_PREPARE_MINUTE,
    )
    if now >= window_end:
        await _weekly_final_alert(now)
        return
    reason = "weekly_prepare" if attempt <= 1 else "weekly_retry"
    try:
        result = await update_rc_cache(force=True, reason=reason)
    except Exception as exc:
        result = None
        logger.error("weekly update attempt failed: %s", _safe_error(exc))
    now = datetime.now(timezone.utc)
    if not await db_week_confirmed(result, now):
        await _weekly_pre_send_retry(attempt, now)
        return
    send_at = max(now, auto_send_window(key)[0])
    if send_at > now:
        scheduler.add_job(weekly_digest, "date", run_date=send_at,
                          id=f"weekly_digest:{key}", kwargs={"result": result, "attempt": attempt},
                          replace_existing=True)
        return
    await weekly_digest(result, attempt=attempt)

# ---------- Handlers ----------
@dp.message(Command("start"))
async def cmd_start(msg: types.Message):
    lang = await get_lang(msg.chat.id)
    subscribed = await is_subscribed(msg.chat.id)
    sub_status = "✅ " + ("Вы подписаны на рассылку" if lang == "ru" else "Ви підписані на розсилку" if lang == "uk" else "You are subscribed")
    if not subscribed:
        sub_status = "❌ " + ("Вы не подписаны. /subscribe" if lang == "ru" else "Ви не підписані. /subscribe" if lang == "uk" else "Not subscribed. /subscribe")
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🏁 " + ("Ближайшие" if lang == "ru" else "Найближчі" if lang == "uk" else "Nearest"), callback_data="menu:next")],
        [InlineKeyboardButton(text="📅 " + ("Расписание Daily" if lang == "ru" else "Розклад Daily" if lang == "uk" else "Schedule Daily"), callback_data="menu:schedule")],
        [InlineKeyboardButton(text=("✅ Подписаться" if lang == "ru" else "✅ Підписатися" if lang == "uk" else "✅ Subscribe") if not subscribed else ("❌ Отписаться" if lang == "ru" else "❌ Відписатися" if lang == "uk" else "❌ Unsubscribe"), callback_data="menu:sub" if not subscribed else "menu:unsub")],
        [InlineKeyboardButton(text="⚙️ " + ("Настройки" if lang == "ru" else "Налаштування" if lang == "uk" else "Settings"), callback_data="menu:settings")],
        [InlineKeyboardButton(text="💡 " + ("Обратная связь" if lang == "ru" else "Зворотний зв'язок" if lang == "uk" else "Feedback"), callback_data="menu:feedback")],
    ])
    if _is_admin_sender(msg):
        kb.inline_keyboard.append([InlineKeyboardButton(text="🔧 Admin", callback_data="menu:admin")])
    await msg.answer(
        tr("start", lang) + f"\n{sub_status}",
        reply_markup=kb
    )


@dp.callback_query(F.data == "menu:next")
async def cb_menu_next(callback: types.CallbackQuery):
    await callback.answer()
    await cmd_next(callback.message)


@dp.callback_query(F.data == "menu:schedule")
async def cb_menu_schedule(callback: types.CallbackQuery):
    await callback.answer()
    await cmd_schedule(callback.message)


@dp.callback_query(F.data == "menu:sub")
async def cb_menu_sub(callback: types.CallbackQuery, event_update: types.Update | None = None):
    await _subscription_callback(callback, 1, event_update)


@dp.callback_query(F.data == "menu:unsub")
async def cb_menu_unsub(callback: types.CallbackQuery, event_update: types.Update | None = None):
    await _subscription_callback(callback, 0, event_update)


@dp.callback_query(F.data == "menu:settings")
async def cb_menu_settings(callback: types.CallbackQuery):
    await callback.answer()
    lang = await _safe_admin_lang(callback.from_user.id)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🕐 " + ("Часовой пояс" if lang == "ru" else "Часовий пояс" if lang == "uk" else "Timezone"), callback_data="settings:tz")],
        [InlineKeyboardButton(text="🌐 " + ("Язык" if lang == "ru" else "Мова" if lang == "uk" else "Language"), callback_data="settings:lang")],
    ])
    await callback.message.answer("⚙️ " + ("Настройки" if lang == "ru" else "Налаштування" if lang == "uk" else "Settings"), reply_markup=kb)


@dp.callback_query(F.data == "settings:tz")
async def cb_settings_tz(callback: types.CallbackQuery):
    await callback.answer()
    lang = await _safe_admin_lang(callback.from_user.id)
    tz = await get_tz(callback.from_user.id)
    off = await get_offset_minutes(callback.from_user.id)
    label = tz_label(tz, off)
    await callback.message.edit_text(
        ("Ваш часовой пояс: " if lang == "ru" else "Ваш часовий пояс: " if lang == "uk" else "Your timezone: ") + label + "\n\n" +
        ("Выберите из списка или введите вручную:" if lang == "ru" else "Оберіть зі списку або введіть вручну:" if lang == "uk" else "Choose from list or enter manually:"),
        reply_markup=tz_keyboard()
    )


@dp.callback_query(F.data == "settings:lang")
async def cb_settings_lang(callback: types.CallbackQuery):
    await callback.answer()
    lang = await _safe_admin_lang(callback.from_user.id)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🇷🇺 Русский", callback_data="lang:ru")],
        [InlineKeyboardButton(text="🇺🇦 Українська", callback_data="lang:uk")],
        [InlineKeyboardButton(text="🇬🇧 English", callback_data="lang:en")],
    ])
    await callback.message.edit_text(
        "Текущий язык: " + lang if lang == "ru" else "Поточна мова: " + lang if lang == "uk" else "Current language: " + lang,
        reply_markup=kb
    )


@dp.callback_query(F.data == "menu:admin")
async def cb_menu_admin(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    await _send_admin_panel(callback.message)
    await callback.answer()


@dp.callback_query(F.data == "menu:feedback")
async def cb_menu_feedback(callback: types.CallbackQuery):
    lang = await _safe_admin_lang(callback.from_user.id)
    await set_feedback_mode(callback.from_user.id, True)
    await _try_telegram_reply(callback.answer)
    await callback.message.answer(
        "💡 " + ("Напишите ваше пожелание следующим сообщением." if lang == "ru"
                 else "💡 Напишіть ваше побажання наступним повідомленням." if lang == "uk"
                 else "💡 Please send your feedback as the next message.")
    )


TZ_OPTIONS = [
    ("UTC", "UTC"),
    ("Europe/Kyiv", "Киев"),
    ("Europe/Moscow", "Москва"),
    ("Europe/London", "Лондон"),
    ("Europe/Berlin", "Берлин"),
    ("Europe/Paris", "Париж"),
    ("Europe/Rome", "Рим"),
    ("Europe/Madrid", "Мадрид"),
    ("Europe/Warsaw", "Варшава"),
    ("Europe/Istanbul", "Стамбул"),
    ("America/New_York", "Нью-Йорк"),
    ("America/Chicago", "Чикаго"),
    ("America/Denver", "Денвер"),
    ("America/Los_Angeles", "Лос-Анджелес"),
    ("America/Toronto", "Торонто"),
    ("America/Sao_Paulo", "Сан-Паулу"),
    ("Asia/Tokyo", "Токио"),
    ("Asia/Shanghai", "Шанхай"),
    ("Asia/Dubai", "Дубай"),
    ("Asia/Kolkata", "Калькутта"),
    ("Asia/Singapore", "Сингапур"),
    ("Asia/Seoul", "Сеул"),
    ("Australia/Sydney", "Сидней"),
    ("Pacific/Auckland", "Окленд"),
]


def tz_keyboard():
    rows = []
    for tz, label in TZ_OPTIONS:
        rows.append([InlineKeyboardButton(text=f"{label} ({tz})", callback_data=f"tz:{tz}")])
    rows.append([InlineKeyboardButton(text="✏️ Ввести вручную (+3 / Europe/...)", callback_data="tz:manual")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


@dp.message(Command("tz"))
async def cmd_tz(msg: types.Message):
    args = (msg.text or "").split(maxsplit=1)
    if len(args) >= 2:
        tz = args[1].strip()
        lang = await get_lang(msg.chat.id)
        if not valid_tz(tz):
            await msg.answer(tr("tz_invalid", lang))
            return
        lang = await get_lang(msg.chat.id)
        off = parse_offset(tz)
        if off is None:
            await set_tz(msg.chat.id, tz, 0)
            await msg.answer(tr("tz_set", lang, tz=tz))
        else:
            await set_tz(msg.chat.id, "UTC", off)
            label = tz_label("UTC", off)
            await msg.answer(tr("tz_set", lang, tz=label))
        return
    lang = await get_lang(msg.chat.id)
    tz = await get_tz(msg.chat.id)
    off = await get_offset_minutes(msg.chat.id)
    label = tz_label(tz, off)
    await msg.answer(
        tr("tz_current", lang, tz=label) + "\n",
        reply_markup=tz_keyboard()
    )


@dp.callback_query(F.data.startswith("tz:"))
async def cb_tz(callback: types.CallbackQuery):
    tz = callback.data.split(":", 1)[1]
    if tz == "manual":
        await cb_tz_manual(callback)
        return
    if not valid_tz(tz):
        await callback.answer("Неверный пояс", show_alert=True)
        return
    off = parse_offset(tz)
    lang = await _safe_admin_lang(callback.from_user.id)
    if off is None:
        await set_tz(callback.from_user.id, tz, 0)
        await callback.message.edit_text(tr("tz_set", lang, tz=tz))
    else:
        await set_tz(callback.from_user.id, "UTC", off)
        label = tz_label("UTC", off)
        await callback.message.edit_text(tr("tz_set", lang, tz=label))
    await callback.answer()


@dp.callback_query(F.data == "tz:manual")
async def cb_tz_manual(callback: types.CallbackQuery):
    await callback.message.edit_text(
        "Введите часовой пояс командой:\n"
        "/tz +3  или  /tz Europe/Kyiv\n\n"
        "Поддерживаются IANA-зоны и смещения (+3, -5, +05:30)."
    )
    await callback.answer()


def has_future_starts(events, now=None):
    now = now or datetime.now(timezone.utc)
    for e in events:
        try:
            if parse_dt(e["start_utc"]) > now:
                return True
        except Exception:
            continue
    return False


def _daily_snapshot_date(now, lang):
    if DB_POOL is None or _db_schedule_loaded_at is None:
        return None
    expected = now.replace(hour=0, minute=25, second=0, microsecond=0)
    if now < expected:
        expected -= timedelta(days=1)
    if _db_schedule_loaded_at >= expected:
        return None
    label = {"ru": "Данные от", "uk": "Дані від"}.get(lang, "Data from")
    return f"{label} {_db_schedule_loaded_at:%d.%m.%Y %H:%M} UTC"


@dp.message(Command("next"))
async def cmd_next(msg: types.Message):
    """M4: четыре состояния, без внепланового скрапа."""
    now = datetime.now(timezone.utc)
    events = load_events()
    lang = await get_lang(msg.chat.id)
    header = tr("next", lang)
    if not events:
        await msg.answer(tr("no_events", lang))
        return
    future = []
    today_has_data = False
    for e in events:
        try:
            dt = parse_dt(e["start_utc"])
        except Exception:
            continue
        if dt.date() == now.date():
            today_has_data = True
        if dt > now:
            future.append((dt, e))
    if not future:
        if today_has_data:
            await msg.answer(header + "\n\n" + tr("all_started", lang))
        else:
            await msg.answer(header + "\n\n" + tr("stale_cache", lang))
        return
    tz_name = await get_tz(msg.chat.id)
    off = await get_offset_minutes(msg.chat.id)
    tz = get_tzinfo(tz_name, off)
    label = tz_label(tz_name, off)
    by_cat = {}
    for dt, e in future:
        cat = (e.get("class") or "").strip() or "Other"
        if cat not in by_cat or dt < by_cat[cat][0]:
            by_cat[cat] = (dt, e)
    order = ["Beginner", "Intermediate", "Advanced"]
    medals = {"Beginner": "🥉", "Intermediate": "🥈", "Advanced": "🥇"}
    lines = [header]
    if snapshot_date := _daily_snapshot_date(now, lang):
        lines.append(snapshot_date)
    for cat in order + [c for c in by_cat if c not in order]:
        if cat not in by_cat:
            continue
        dt, e = by_cat[cat]
        delta = dt - now
        hours = int(delta.total_seconds() // 3600)
        mins = int((delta.total_seconds() % 3600) // 60)
        medal = medals.get(cat, "🏅")
        dur = e.get("duration", "")
        dur_line = f"\n{tr('dur', lang, dur=format_duration(dur))}" if dur else ""
        local = dt.astimezone(tz)
        lines.append(
            f"\n{medal} {cat} {medal}\n"
            f"{e['title']} — {e['track']}\n"
            f"⏰ {local.strftime('%H:%M')} ({label}) ({tr('start_in', lang, h=hours, m=mins)}){dur_line}"
        )
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📤 " + ("Поделиться" if lang == "ru" else "Поділитися" if lang == "uk" else "Share"), switch_inline_query="")],
        [InlineKeyboardButton(text="🔄 " + ("Обновить" if lang == "ru" else "Оновити" if lang == "uk" else "Refresh"), callback_data="next:refresh")],
    ])
    await msg.answer("\n".join(lines), reply_markup=kb)


def format_schedule_body(events, now, tz, label):
    """Единый формат расписания для кнопки «Расписание» и еженедельной рассылки.

    Источник данных выбирает вызывающая сторона: /schedule передаёт актуальный
    кэш, рассылка — только события утверждённого snapshot недели. Группировка
    Beginner / Intermediate / Advanced, названия серий, трассы, длительность,
    отсутствие повторов и сгруппированные времена стартов одинаковы в обоих
    путях; отдельные даты стартов не выводятся.
    """
    by_cat = {}
    durations = {}
    for e in events:
        try:
            dt = parse_dt(e["start_utc"])
        except Exception:
            continue
        cat = (e.get("class") or "").strip() or "Other"
        key = (e.get("title"), e.get("track"))
        by_cat.setdefault(cat, {}).setdefault(key, []).append(dt)
        # Длительность принадлежит конкретной комбинации категории и серии:
        # одинаковые title/track в разных категориях могут длиться по-разному.
        durations[(cat, key)] = e.get("duration", "")
    order = ["Beginner", "Intermediate", "Advanced"]
    medals = {"Beginner": "🥉", "Intermediate": "🥈", "Advanced": "🥇"}
    lines = []
    for cat in order + [c for c in by_cat if c not in order]:
        if cat not in by_cat:
            continue
        medal = medals.get(cat, "🏅")
        lines.append(f"\n{medal} {cat} {medal}")
        races = sorted(by_cat[cat].items(), key=lambda x: min(x[1]))
        for idx, ((title, track), times) in enumerate(races):
            future_times = [t for t in times if t > now]
            times_sorted = list(dict.fromkeys(
                t.astimezone(tz).strftime("%H:%M") for t in sorted(future_times)))
            duration = durations.get((cat, (title, track)), "")
            dur_str = f" ({format_duration(duration)})" if duration else ""
            lines.append(f"• {title} — {track}{dur_str}")
            if future_times:
                lines.append(f"⏰ {', '.join(times_sorted)} ({label})")
            if idx < len(races) - 1:
                lines.append("")
        lines.append("")
    return "\n".join(lines)


@dp.message(Command("schedule"))
async def cmd_schedule(msg: types.Message):
    """M3: последний корректный состав, прошедшие времена скрываются только при выводе."""
    now = datetime.now(timezone.utc)
    events = load_events()
    lang = await get_lang(msg.chat.id)
    if not events:
        await msg.answer(tr("no_events", lang))
        return
    tz_name = await get_tz(msg.chat.id)
    off = await get_offset_minutes(msg.chat.id)
    tz = get_tzinfo(tz_name, off)
    label = tz_label(tz_name, off)
    lines = [tr("schedule", lang)]
    if snapshot_date := _daily_snapshot_date(now, lang):
        lines.append(snapshot_date)
    lines.append(format_schedule_body(events, now, tz, label))
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📤 " + ("Поделиться" if lang == "ru" else "Поділитися" if lang == "uk" else "Share"), switch_inline_query="")],
        [InlineKeyboardButton(text="🔄 " + ("Обновить" if lang == "ru" else "Оновити" if lang == "uk" else "Refresh"), callback_data="schedule:refresh")],
    ])
    await msg.answer("\n".join(lines), reply_markup=kb)


@dp.callback_query(F.data == "schedule:refresh")
async def cb_schedule_refresh(callback: types.CallbackQuery):
    await callback.answer()
    await cmd_schedule(callback.message)


@dp.callback_query(F.data == "next:refresh")
async def cb_next_refresh(callback: types.CallbackQuery):
    await callback.answer()
    await cmd_next(callback.message)


async def _try_telegram_reply(send, *args, **kwargs):
    """A Telegram reply is best effort after the durable step has succeeded."""
    try:
        async with asyncio.timeout(2):
            await send(*args, **kwargs)
    except (TelegramAPIError, TimeoutError) as exc:
        logger.warning("Telegram reply failed: %s", type(exc).__name__)


async def _change_subscription(message, daily, event_update, callback=None):
    try:
        if event_update is None:
            change = subscribe if daily else unsubscribe
            await change(message.chat.id)
            applied = True
        else:
            applied = await set_subscription_from_update(message.chat.id, daily, event_update.update_id)
    except Exception as exc:
        logger.warning("subscription write failed: %s", type(exc).__name__)
        if event_update is not None:
            raise
        await _try_telegram_reply(message.answer, "Subscription change failed. Please try again later.")
        return

    if callback is not None:
        await _try_telegram_reply(callback.answer)
    if applied:
        text = tr("subscribed", await _safe_admin_lang(message.chat.id)) if daily else "❌ Вы отписаны от уведомлений."
        await _try_telegram_reply(message.answer, text)


async def _subscription_callback(callback, daily, event_update):
    if callback.message is None or isinstance(callback.message, types.InaccessibleMessage):
        await _try_telegram_reply(callback.answer)
        return
    await _change_subscription(callback.message, daily, event_update, callback)


@dp.message(Command("subscribe"))
async def cmd_subscribe(msg: types.Message, event_update: types.Update | None = None):
    await _change_subscription(msg, 1, event_update)


@dp.message(Command("unsubscribe"))
async def cmd_unsubscribe(msg: types.Message, event_update: types.Update | None = None):
    await _change_subscription(msg, 0, event_update)


@dp.message(Command("lang"))
async def cmd_lang(msg: types.Message):
    lang = await get_lang(msg.chat.id)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🇷🇺 Русский", callback_data="lang:ru")],
        [InlineKeyboardButton(text="🇺🇦 Українська", callback_data="lang:uk")],
        [InlineKeyboardButton(text="🇬🇧 English", callback_data="lang:en")],
    ])
    await msg.answer(f"Текущий язык: {lang}\nCurrent language: {lang}", reply_markup=kb)


def get_commands(lang, is_admin=False):
    if lang == "uk":
        cmds = [
            BotCommand(command="start", description="Запуск бота"),
            BotCommand(command="next", description="Найближчі гонки за категоріями"),
            BotCommand(command="schedule", description="Розклад Daily"),
            BotCommand(command="subscribe", description="Підписатися на розсилку"),
            BotCommand(command="unsubscribe", description="Відписатися"),
            BotCommand(command="tz", description="Часовий пояс"),
            BotCommand(command="lang", description="Мова"),
            BotCommand(command="help", description="Допомога"),
        ]
    elif lang == "en":
        cmds = [
            BotCommand(command="start", description="Start bot"),
            BotCommand(command="next", description="Nearest races by category"),
            BotCommand(command="schedule", description="Schedule Daily"),
            BotCommand(command="subscribe", description="Subscribe to weekly digest"),
            BotCommand(command="unsubscribe", description="Unsubscribe"),
            BotCommand(command="tz", description="Timezone"),
            BotCommand(command="lang", description="Language"),
            BotCommand(command="help", description="Help"),
        ]
    else:
        cmds = [
            BotCommand(command="start", description="Запуск бота"),
            BotCommand(command="next", description="Ближайшие гонки по категориям"),
            BotCommand(command="schedule", description="Расписание Daily"),
            BotCommand(command="subscribe", description="Подписаться на рассылку"),
            BotCommand(command="unsubscribe", description="Отписаться"),
            BotCommand(command="tz", description="Часовой пояс"),
            BotCommand(command="lang", description="Язык"),
        ]
    desc = {"ru": "Запуск бота", "uk": "Запуск бота", "en": "Start bot"}
    return [BotCommand(command="start", description=desc.get(lang, "Запуск бота"))]


@dp.callback_query(F.data.startswith("lang:"))
async def cb_lang(callback: types.CallbackQuery):
    lang = callback.data.split(":", 1)[1]
    await set_lang(callback.from_user.id, lang)
    is_admin = _admin_authorized(callback)
    try:
        await bot.set_my_commands(get_commands(lang, is_admin), scope=BotCommandScopeChat(chat_id=callback.from_user.id))
    except Exception:
        pass
    if lang == "en":
        txt = f"✅ Language set: {lang}"
    elif lang == "uk":
        txt = f"✅ Мову встановлено: {lang}"
    else:
        txt = f"✅ Язык установлен: {lang}"
    await callback.message.edit_text(txt)
    await callback.answer()


@dp.message(Command("refresh"))
async def cmd_refresh(msg: types.Message):
    if not _is_admin_sender(msg):
        return
    await _enqueue_admin_action(f"message:{msg.chat.id}:{msg.message_id}", "refresh", msg.chat.id)


async def _admin_refresh(chat_id, reply, *, edit):
    lang = await _safe_admin_lang(chat_id)
    progress = "🔄 " + ("Обновляю расписание..." if lang == "ru" else "Updating schedule...")
    await reply(progress)
    result = await update_rc_cache(force=True, reason="admin")
    text = tr("refresh_ok", lang, n=result.count) if result.ok else tr("refresh_fail", lang)
    await reply(text, reply_markup=_admin_section_keyboard("admin:panel", lang) if edit else None)


def _stats_text(lang, last_update):
    """Сначала сохраняемый формат Stage 1, затем новая статистика Stage 3 отдельно."""
    attempt = _last_rc_attempt
    success = _last_rc_success

    def _fmt(res):
        if res is None:
            return "—"
        local = res.finished_at.strftime("%d.%m.%Y %H:%M UTC")
        return (f"{local} | {res.reason} | {res.outcome} | {res.count}"
                + (f" | {res.error}" if res.error else ""))

    if lang == "ru":
        return (
            f"🕒 Последнее обновление: {last_update}\n"
            f"🕒 Последняя попытка: {_fmt(attempt)}\n"
            f"✅ Последнее успешное обновление: {_fmt(success)}"
        )
    return (
        f"🕒 Last update: {last_update}\n"
        f"🕒 Last attempt: {_fmt(attempt)}\n"
        f"✅ Last successful update: {_fmt(success)}"
    )


async def _last_update_label(chat_id):
    if not _last_rc_update:
        return "—"
    tz_name = await get_tz(chat_id)
    off = await get_offset_minutes(chat_id)
    tz = get_tzinfo(tz_name, off)
    label = tz_label(tz_name, off)
    local = _last_rc_update.astimezone(tz)
    return f"{local.strftime('%d.%m.%Y %H:%M')} ({label})"


@dp.message(Command("health"))
async def cmd_health(msg: types.Message):
    if not _is_admin_sender(msg):
        return
    lang = await get_lang(msg.chat.id)
    tg_ok = "✅"
    try:
        await bot.get_me()
    except Exception:
        tg_ok = "❌"
    db_ok = "✅"
    users = 0
    subs = 0
    events = 0
    try:
        async with DB_POOL.acquire() as conn:
            await conn.fetchval("SELECT 1")
            users = await conn.fetchval("SELECT COUNT(*) FROM users")
            subs = await conn.fetchval("SELECT COUNT(*) FROM subscribers WHERE daily=1")
        events = len(load_events())
    except Exception:
        db_ok = "❌"
    last_update = await _last_update_label(msg.chat.id)
    if lang == "ru":
        text = (
            "Проверка LMU Schedule Bot\n\n"
            f"{tg_ok} Telegram API: работает\n"
            f"{db_ok} Supabase / PostgreSQL: работает\n\n"
            f"👥 Пользователей: {users}\n"
            f"📨 Подписчиков: {subs}\n"
            f"✅ Расписание: {events} событий\n" + _stats_text(lang, last_update)
        )
    else:
        text = (
            "LMU Schedule Bot health check\n\n"
            f"{tg_ok} Telegram API: ok\n"
            f"{db_ok} Supabase / PostgreSQL: ok\n\n"
            f"👥 Users: {users}\n"
            f"📨 Subscribers: {subs}\n"
            f"✅ Schedule: {events} events\n" + _stats_text(lang, last_update)
        )
    await msg.answer(text)


@dp.message(Command("admin"))
async def cmd_admin(msg: types.Message):
    if not _is_admin_sender(msg):
        return
    await _send_admin_panel(msg)


async def _send_admin_panel(message):
    lang = await _safe_admin_lang(message.chat.id)
    text = await _admin_panel_text(lang)
    kb = _admin_panel_keyboard(lang)
    await message.answer(text, reply_markup=kb)


@dp.callback_query(F.data == "admin:refresh")
async def cb_admin_refresh(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    message = callback.message
    await _enqueue_admin_action(f"callback:{callback.id}", "refresh", message.chat.id,
                                message_id=message.message_id)
    await _try_telegram_reply(callback.answer)


@dp.callback_query(F.data == "admin:broadcast")
async def cb_admin_broadcast(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    await callback.answer()
    lang = await _safe_admin_lang(callback.from_user.id)
    await _safe_edit_text(
        callback.message,
        "📢 Введите команду:\n/broadcast <текст сообщения>"
        if lang == "ru" else
        "📢 Enter command:\n/broadcast <message text>",
        reply_markup=_admin_section_keyboard("admin:panel", lang),
    )


@dp.callback_query(F.data == "admin:health")
async def cb_admin_health(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    lang = await _safe_admin_lang(callback.from_user.id)
    tg_ok = "✅"
    try:
        await bot.get_me()
    except Exception:
        tg_ok = "❌"
    db_ok = "✅"
    users = 0
    subs = 0
    events = 0
    try:
        async with DB_POOL.acquire() as conn:
            await conn.fetchval("SELECT 1")
            users = await conn.fetchval("SELECT COUNT(*) FROM users")
            subs = await conn.fetchval("SELECT COUNT(*) FROM subscribers WHERE daily=1")
        events = len(load_events())
    except Exception:
        db_ok = "❌"
    last_update = await _last_update_label(callback.from_user.id)
    if lang == "ru":
        text = (
            "Проверка LMU Schedule Bot\n\n"
            f"{tg_ok} Telegram API: работает\n"
            f"{db_ok} Supabase / PostgreSQL: работает\n\n"
            f"👥 Пользователей: {users}\n"
            f"📨 Подписчиков: {subs}\n"
            f"✅ Расписание: {events} событий\n" + _stats_text(lang, last_update)
        )
    else:
        text = (
            "LMU Schedule Bot health check\n\n"
            f"{tg_ok} Telegram API: ok\n"
            f"{db_ok} Supabase / PostgreSQL: ok\n\n"
            f"👥 Users: {users}\n"
            f"📨 Subscribers: {subs}\n"
            f"✅ Schedule: {events} events\n" + _stats_text(lang, last_update)
        )
    await callback.message.edit_text(text)
    await callback.answer()


@dp.message(F.text & ~F.text.startswith("/"))
async def handle_text(msg: types.Message):
    if await get_feedback_mode(msg.chat.id):
        await set_feedback_mode(msg.chat.id, False)
        lang = await get_lang(msg.chat.id)
        if ADMIN_CHAT_ID:
            await bot.send_message(
                int(ADMIN_CHAT_ID),
                f"💡 Feedback from {msg.chat.id} ({msg.from_user.full_name}):\n{msg.text}"
            )
        await msg.answer("✅ " + ("Спасибо! Пожелание отправлено." if lang == "ru"
                                 else "✅ Дякуємо! Побажання надіслано." if lang == "uk"
                                 else "✅ Thanks! Feedback sent."))


def _inline_id(event_id: str) -> str:
    raw = str(event_id)
    if len(raw.encode("utf-8")) <= 64:
        return raw
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


@dp.inline_query()
async def inline_query_handler(inline_query: types.InlineQuery):
    query = (inline_query.query or "").strip().lower()
    now = datetime.now(timezone.utc)
    results = []
    for e in load_events():
        dt = parse_dt(e["start_utc"])
        if dt <= now:
            continue
        if query and query not in e["title"].lower() and query not in (e.get("track") or "").lower():
            continue
        text = (
            f"🏁 {e['title']}\n"
            f"Трасса: {e['track']} | Класс: {e['class']}\n"
            f"Старт: {e['start_utc']} UTC\n"
            f"Длительность: {format_duration(e.get('duration', ''))}"
        )
        results.append(InlineQueryResultArticle(
            id=_inline_id(e["id"]),
            title=e["title"],
            description=f"{e['track']} | {e['class']} | {e['start_utc']}",
            input_message_content=InputTextMessageContent(message_text=text),
        ))
    await inline_query.answer(results[:50], cache_time=300)


@dp.message(Command("broadcast"))
async def cmd_broadcast(msg: types.Message):
    if not _is_admin_sender(msg):
        return
    if _mass_send_disabled():
        await msg.answer("Массовые отправки отключены")
        return
    args = (msg.text or "").split(maxsplit=1)
    if len(args) < 2:
        await msg.answer("Использование: /broadcast <текст>")
        return
    await _enqueue_admin_action(f"message:{msg.chat.id}:{msg.message_id}", "broadcast", msg.chat.id,
                                payload={"text": args[1]})


async def _broadcast(text, reply):
    # The action may have been queued before DISABLE_AUTO_DIGEST was enabled.
    if _mass_send_disabled():
        await reply("Массовые отправки отключены")
        return
    await reply("🔄 Начинаю рассылку...")
    subs = await all_subscribers(only_daily=True)
    count = 0
    failed = 0
    consecutive_failures = 0
    for row in subs:
        chat_id = row[0]
        try:
            if not await is_subscribed(chat_id):
                continue
        except Exception as exc:
            failed += 1
            logger.warning("broadcast subscription check failed: %s", type(exc).__name__)
            continue
        # Final admission check after the pause and every earlier await.
        if _mass_send_disabled() or _shutting_down:
            await reply("Рассылка остановлена")
            return
        try:
            if not await is_subscribed(chat_id):
                continue
        except Exception as exc:
            failed += 1
            logger.warning("broadcast subscription check failed: %s", type(exc).__name__)
            continue
        # No await between this check and the network call: a stop or a
        # deployment switch observed during the last SQL check must win.
        if _mass_send_disabled() or _shutting_down:
            await reply("Рассылка остановлена")
            return
        try:
            await bot.send_message(chat_id, text)
            count += 1
            consecutive_failures = 0
        except TelegramRetryAfter:
            failed += 1
            break
        except TelegramEntityTooLarge:
            failed += 1
            consecutive_failures = 0
        except (TelegramNetworkError, TelegramServerError):
            failed += 1
            consecutive_failures += 1
            if consecutive_failures >= 10:
                break
        except Exception as exc:
            failed += 1
            consecutive_failures = 0
            logger.warning("broadcast local failure: %s", type(exc).__name__)
        await asyncio.sleep(0.05)
    unprocessed = len(subs) - count - failed
    await reply(f"✅ Отправлено: {count}; ошибок: {failed}; не обработано: {unprocessed}")


@dp.message(Command("help"))
async def cmd_help(msg: types.Message):
    lang = await get_lang(msg.chat.id)
    await msg.answer(
        tr("help", lang) + "\n"
        "/next — " + tr("next", lang) + "\n"
        "/schedule — " + tr("schedule", lang) + "\n"
        "/subscribe — " + tr("subscribed", lang).split(chr(10))[0] + "\n"
        "/unsubscribe — " + tr("unsubscribed", lang) + "\n"
        "/tz — " + ("часовой пояс" if lang == "ru" else "timezone") + "\n"
        "/lang — " + ("язык" if lang == "ru" else "language") + "\n"
        "/refresh — " + ("обновить расписание" if lang == "ru" else "refresh schedule")
    )


# ---------- Notifications ----------
PERMANENT_SEND_ERRORS = (
    "chat not found",
    "user is deactivated",
    "bot was blocked by the user",
)


def _is_permanent_send_error(exc: TelegramBadRequest) -> bool:
    text = (exc.message or "").lower()
    return any(fragment in text for fragment in PERMANENT_SEND_ERRORS)


class SendResult(Enum):
    OK = "ok"
    LOCAL = "local"
    SYSTEM = "system"
    SERVICE_FAILURE = "service_failure"
    FLOOD_STOP = "flood_stop"


async def safe_send(chat_id: int, text: str, *, retries: int = 2) -> SendResult:
    """Stage 1: отписка только при постоянной недоступности чата."""
    for attempt in range(retries + 1):
        try:
            await bot.send_message(chat_id, text)
            return SendResult.OK
        except TelegramRetryAfter as exc:
            if attempt >= retries or exc.retry_after > 30:
                logger.warning("flood wait %ss for chat %s, skipping", exc.retry_after, chat_id)
                return SendResult.FLOOD_STOP
            await asyncio.sleep(exc.retry_after + 1)
        except TelegramForbiddenError as exc:
            logger.info("chat %s unreachable, unsubscribing", chat_id)
            await unsubscribe(chat_id)
            return SendResult.LOCAL
        except TelegramBadRequest as exc:
            if _is_permanent_send_error(exc):
                logger.info("chat %s permanently unreachable, unsubscribing", chat_id)
                await unsubscribe(chat_id)
            else:
                logger.warning("send to %s rejected: %s", chat_id, type(exc).__name__)
            return SendResult.LOCAL
        except TelegramEntityTooLarge:
            logger.error("message for chat %s exceeds Telegram limits", chat_id)
            return SendResult.LOCAL
        except TelegramMigrateToChat as exc:
            logger.warning("chat %s migrated to %s; manual action required", chat_id, exc.migrate_to_chat_id)
            return SendResult.LOCAL
        except TelegramUnauthorizedError as exc:
            logger.error("telegram unauthorized (service failure): %s", type(exc).__name__)
            return SendResult.SERVICE_FAILURE
        except ClientDecodeError as exc:
            # Delivery may already have happened: never retry this chat.
            logger.error("telegram response decode failed: %s", type(exc).__name__)
            return SendResult.SERVICE_FAILURE
        except TelegramNetworkError as exc:
            if attempt >= retries:
                logger.warning("network error sending to %s: %s", chat_id, type(exc).__name__)
                return SendResult.SYSTEM
            await asyncio.sleep(2 ** attempt)
        except TelegramServerError as exc:
            if attempt >= retries:
                logger.warning("telegram server error: %s", type(exc).__name__)
                return SendResult.SYSTEM
            await asyncio.sleep(2 ** attempt)
        except TelegramAPIError as exc:
            logger.warning("unclassified Telegram error: %s", type(exc).__name__)
            return SendResult.LOCAL
    return SendResult.LOCAL


async def _weekly_send_admission(chat_id, key, attempt_id, job_id, job_attempt,
                                 window, *, snapshot_id=None):
    """Last-moment gate after claim/pauses; returns a denial reason or None."""
    if _shutting_down:
        return "shutting_down"
    if _mass_send_disabled():
        return "mass_send_disabled"
    async with DB_POOL.acquire() as conn:
        now = await _db_now(conn)
        row = await conn.fetchrow(
            """
            SELECT w.manual_hold, w.send_completed_at, w.snapshot_id,
                   r.status, r.lease_until,
                   EXISTS (SELECT 1 FROM subscribers s
                            WHERE s.chat_id=r.chat_id AND s.daily=1) AS subscribed,
                   EXISTS (SELECT 1 FROM lmu_job j
                            WHERE j.job_id=$3 AND j.attempt_id=$4
                              AND j.state='running' AND j.lease_until>$6) AS job_owned
              FROM lmu_week_recipient r
              JOIN lmu_week_state w ON w.week_key=r.week_key
             WHERE r.week_key=$1 AND r.chat_id=$2 AND r.attempt_id=$5
            """,
            key, chat_id, job_id, job_attempt, attempt_id, now,
        )
    if row is None or row["status"] != "sending":
        return "claim_lost"
    if not row["subscribed"]:
        return "unsubscribed"
    if row["manual_hold"] or row["send_completed_at"]:
        return "week_held"
    if not in_window(now, window):
        return "window_closed"
    if not row["job_owned"] or row["lease_until"] is None or row["lease_until"] <= now:
        return "lease_lost"
    if snapshot_id is not None and str(row["snapshot_id"]) != str(snapshot_id):
        return "version_changed"
    return None


async def _digest_rows(week_key):
    if DB_POOL is None:
        return []
    async with DB_POOL.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT r.chat_id, r.attempts, s.daily, s.tz, s.offset_minutes, s.lang
              FROM lmu_week_recipient r
              JOIN lmu_week_state w ON w.week_key = r.week_key
              LEFT JOIN subscribers s ON s.chat_id=r.chat_id
             WHERE r.week_key=$1 AND r.status IN ('pending','deferred')
               AND (r.next_retry_at IS NULL OR r.next_retry_at <= clock_timestamp())
               AND (w.next_retry_at IS NULL OR w.next_retry_at <= clock_timestamp())
             ORDER BY r.chat_id
            """,
            week_key,
        )
    return [(r["chat_id"], r["daily"] == 1, r["tz"], r["offset_minutes"], r["lang"], r["attempts"])
            for r in rows]


async def send_weekly_message(chat_id, text):
    """Strict single attempt: returns (status, error_code, retry_after)."""
    try:
        await bot.send_message(chat_id, text)
        return "sent", None, None
    except TelegramRetryAfter as exc:
        return "deferred", "retry_after", int(exc.retry_after)
    except TelegramForbiddenError:
        return "skipped", "forbidden", None
    except TelegramBadRequest as exc:
        if _is_permanent_send_error(exc):
            return "skipped", "permanent_bad_request", None
        return "failed", "bad_request", None
    except TelegramUnauthorizedError as exc:
        # Service-wide refusal: not this chat's fault, do not condemn recipients.
        return "system", "unauthorized", None
    except ClientDecodeError as exc:
        # The reply is unreadable, so delivery may already have happened.
        return "uncertain", "client_decode_error", None
    except (TelegramNetworkError, TelegramServerError, asyncio.TimeoutError) as exc:
        # Telegram мог принять сообщение до ошибки — повтор запрещён.
        return "uncertain", _safe_error(exc), None
    except TelegramAPIError as exc:
        return "failed", _safe_error(exc), None
    except asyncio.CancelledError:
        raise


async def send_weekly_document(chat_id, text, lang=None):
    """Отправка полного расписания документом (один сетевой вызов)."""
    try:
        file = BufferedInputFile(text.encode("utf-8"), filename="lmu_schedule.txt")
        await bot.send_document(chat_id, file, caption=tr("weekly_title", lang or "ru"))
        return "sent", None, None
    except TelegramRetryAfter as exc:
        return "deferred", "retry_after", int(exc.retry_after)
    except TelegramForbiddenError:
        return "skipped", "forbidden", None
    except TelegramBadRequest as exc:
        if _is_permanent_send_error(exc):
            return "skipped", "permanent_bad_request", None
        return "failed", "bad_request", None
    except TelegramUnauthorizedError as exc:
        return "system", "unauthorized", None
    except ClientDecodeError as exc:
        return "uncertain", "client_decode_error", None
    except (TelegramNetworkError, TelegramServerError, asyncio.TimeoutError) as exc:
        return "uncertain", _safe_error(exc), None
    except TelegramAPIError as exc:
        return "failed", _safe_error(exc), None
    except asyncio.CancelledError:
        raise


async def send_weekly_payload(chat_id, text, lang=None):
    # Telegram measures sendMessage text in characters (not UTF-8 bytes).
    if len(text) <= 4096:
        return await send_weekly_message(chat_id, text)
    # One document carries the whole schedule: never truncate races silently.
    return await send_weekly_document(chat_id, text, lang)


async def _persistent_digest(key, job_id=None):
    if _mass_send_disabled():
        logger.info("persistent digest skipped: mass send disabled")
        return
    job_id = job_id or f"weekly_digest:{key}"
    async with DB_POOL.acquire() as conn:
        job = await conn.fetchrow("SELECT * FROM lmu_job WHERE job_id=$1 AND week_key=$2", job_id, key)
        if not job:
            return
        manual = job["kind"] == "digest_resume"
        window = manual_send_window(key) if manual else auto_send_window(key)
        if not in_window(await _db_now(conn), window):
            return
    claimed, job_attempt = await claim_job(job_id, job["kind"], key, job["run_at"])
    if not claimed:
        return

    async with _keep_lease(lambda: _renew_job(job_id, job_attempt)) as lost:
        async with DB_POOL.acquire() as conn:
            async with conn.transaction():
                await _lock_week(conn, key)
                if not await _owns_job(conn, job_id, job_attempt):
                    return
                row = await conn.fetchrow("SELECT * FROM lmu_week_state WHERE week_key=$1", key)
                now = await _db_now(conn)
                snapshot_id = row["snapshot_id"]
                payload = _json(job["payload"]) or {}
                result = _result_from_week(row)
                if (not in_window(now, window) or (manual and str(snapshot_id) != payload.get("snapshot_id"))
                        or not await _check_week(conn, key, row, result, now, manual=manual, persisted=True)):
                    await _transition_job(conn, job_id, job_attempt, "abandoned")
                    return
                if row["next_retry_at"] and row["next_retry_at"] > now:
                    state = "planned" if row["next_retry_at"] < window[1] else "abandoned"
                    await _transition_job(conn, job_id, job_attempt, state, row["next_retry_at"])
                    return
                if row["send_started_at"] is None:
                    if not await freeze_recipients(key, *window, conn=conn):
                        await _transition_job(conn, job_id, job_attempt, "abandoned")
                        return
        events = future_starts(result.snapshot, now)
        for chat_id, active, tz_name, off, lang, attempts in await _digest_rows(key):
            if lost.is_set() or _shutting_down:
                return
            if not active:
                await set_recipient_status(key, chat_id, "skipped", "unsubscribed")
                continue
            if attempts >= RECIPIENT_MAX_ATTEMPTS:
                await set_recipient_status(key, chat_id, "failed", "attempt_limit")
                continue
            tz, label = resolve_timezone(tz_name or "UTC", off or 0)
            lines = [tr("weekly_title", lang or "ru")]
            # Only events from the approved week snapshot reach this formatter.
            lines.append(format_schedule_body(
                [e for _dt, e in events], now, tz, label))
            text = "\n".join(lines)
            attempt_id = str(uuid.uuid4())
            if not await claim_recipient(key, chat_id, attempt_id, job_id, job_attempt,
                                         *window, manual, snapshot_id=snapshot_id):
                await set_recipient_status(key, chat_id, "skipped", "unsubscribed")
                continue
            if lost.is_set() or _shutting_down:
                return
            async with _keep_lease(lambda: _renew_recipient(key, chat_id, attempt_id)) as recipient_lost:
                renewed = await _renew_recipient(key, chat_id, attempt_id, job=(job_id, job_attempt))
                if not renewed or lost.is_set() or recipient_lost.is_set() or _shutting_down:
                    return
                # Proactive pacing: do not wait for the first 429 from Telegram.
                await REAL_SLEEP(WEEKLY_SEND_PAUSE_SECONDS)
                denial = await _weekly_send_admission(
                    chat_id, key, attempt_id, job_id, job_attempt, window,
                    snapshot_id=snapshot_id,
                )
                if denial:
                    # Nothing was sent: keep the claim recoverable without a resend.
                    if denial in ("unsubscribed", "claim_lost", "version_changed"):
                        await finish_recipient(key, chat_id, attempt_id, "skipped", denial)
                        continue
                    await finish_recipient(
                        key, chat_id, attempt_id, "deferred", denial,
                        now + timedelta(minutes=WEEKLY_RETRY_MINUTES),
                    )
                    return
                # Last DB await has completed; re-read the flags before the
                # network call with no intervening await.
                if _shutting_down or _mass_send_disabled():
                    await finish_recipient(
                        key, chat_id, attempt_id, "deferred", "stopped",
                        now + timedelta(minutes=WEEKLY_RETRY_MINUTES),
                    )
                    return
                status, error_code, retry_after = await send_weekly_payload(chat_id, text, lang or "ru")
                if status == "system":
                    # Global Telegram refusal: do not spend this recipient's
                    # personal attempts; it stays claimable after recovery.
                    await record_system_failure(key, now)
                    await release_recipient_after_service_failure(
                        key, chat_id, attempt_id)
                    break
                if status == "uncertain" and error_code == "client_decode_error":
                    # One ambiguous answer is already one delivery attempt: no replay.
                    failures = await finish_recipient(
                        key, chat_id, attempt_id, "uncertain", error_code)
                    if failures is None:
                        return
                    break
                retry_at = None
                if status == "deferred":
                    async with DB_POOL.acquire() as conn:
                        now = await _db_now(conn)
                    retry_at = now + timedelta(seconds=max(int(retry_after or 0), WEEKLY_RETRY_MINUTES * 60))
                failures = await finish_recipient(key, chat_id, attempt_id, status, error_code, retry_at)
            if failures is None:
                return
            if status == "deferred" or (status == "uncertain" and failures >= SYSTEM_FAILURE_LIMIT):
                break
        async with DB_POOL.acquire() as conn:
            async with conn.transaction():
                await _lock_week(conn, key)
                if not await _owns_job(conn, job_id, job_attempt):
                    return
                if await _close_processed_week(conn, key):
                    return
                now = await _db_now(conn)
                row = await conn.fetchrow("SELECT manual_hold, next_retry_at, send_completed_at "
                                          "FROM lmu_week_state WHERE week_key=$1", key)
                retry_at = max(now + timedelta(minutes=WEEKLY_RETRY_MINUTES), row["next_retry_at"] or now)
                state = "planned" if retry_at < window[1] and not row["manual_hold"] else "abandoned"
                await _transition_job(conn, job_id, job_attempt, state, retry_at)


async def weekly_digest(result=None, attempt=1, *, key=None):
    """Единственный безопасный путь рассылки; повтор до отправки через общий цикл."""
    global _weekly_dispatch_week
    if _mass_send_disabled():
        logger.info("weekly digest skipped: mass send disabled")
        return
    if DB_POOL is not None:
        await _persistent_digest(key or week_key(datetime.now(timezone.utc)))
        return
    async with _weekly_dispatch_lock:
        now = datetime.now(timezone.utc)
        if not verify_week_confirmation(result, now):
            logger.info("weekly digest skipped: week confirmation failed")
            return
        tue = racing_week_start(now)
        allow_at = tue + timedelta(hours=WEEKLY_PREPARE_HOUR, minutes=WEEKLY_DIGEST_MINUTE)
        if now < allow_at:
            logger.info("weekly digest skipped: before 10:30 UTC")
            return
        window_end = tue + timedelta(
            hours=WEEKLY_PREPARE_HOUR + WEEKLY_WINDOW_HOURS,
            minutes=WEEKLY_PREPARE_MINUTE,
        )
        key = week_key(now)
        if _weekly_dispatch_week == key:
            logger.info("weekly digest already dispatched for week %s", key)
            return
        snapshot = result.snapshot  # один проверенный снимок для gate и текста

        def _future_starts(at):
            found = []
            for e in snapshot:
                try:
                    dt = parse_dt(e["start_utc"])
                except Exception:
                    continue
                if 0 <= (dt - at).total_seconds() <= 7 * 86400:
                    found.append((dt, e))
            found.sort(key=lambda x: x[0])
            return found

        events = _future_starts(now)
        if not events:
            await alert_admin("⛔ Рассылка пропущена: в подтверждённом снимке нет актуальных будущих стартов.")
            return

        # Сбой до начала отправки: цикл ещё не зарезервирован, повтор разрешён.
        try:
            subs = await all_subscribers(only_daily=True)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("weekly digest failed before send: %s", _safe_error(exc))
            await _weekly_pre_send_retry(attempt, datetime.now(timezone.utc))
            return

        # Повторная проверка после await, до резервирования и первой отправки.
        now = datetime.now(timezone.utc)
        if now > window_end or now < allow_at or not verify_week_confirmation(result, now):
            await _weekly_pre_send_retry(attempt, now)
            return
        events = _future_starts(now)
        if not events:
            await alert_admin("⛔ Рассылка пропущена: в подтверждённом снимке нет актуальных будущих стартов.")
            return
        key = week_key(now)
        if _weekly_dispatch_week == key:
            logger.info("weekly digest already dispatched for week %s", key)
            return
        if not subs:
            return
        _weekly_dispatch_week = key  # атомарное резервирование перед первой отправкой

        consecutive_failures = 0
        active = [row for row in subs if row[4]]
        for index, (chat_id, n24, n1, ns, daily, tz_name, off, lang) in enumerate(active):
            try:
                tz, label = resolve_timezone(tz_name or "UTC", off)
                lang = lang or "ru"
                lines = [tr("weekly_title", lang)]
                # DB-less path still uses the very same verified snapshot.
                lines.append(format_schedule_body(
                    [e for _dt, e in events], now, tz, label))
                text = "\n".join(lines)
                # Proactive pacing and final guards right before Telegram.
                await REAL_SLEEP(WEEKLY_SEND_PAUSE_SECONDS)
                current = datetime.now(timezone.utc)
                if (_mass_send_disabled() or _shutting_down
                        or current > window_end or current < allow_at):
                    return
                # The same strict-once sender as the PostgreSQL path: a long
                # schedule goes out as one full document, never truncated.
                status, error_code, _retry_after = await send_weekly_payload(
                    chat_id, text, lang)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("digest failed for chat %s: %s", chat_id, _safe_error(exc))
                status, error_code = "failed", _safe_error(exc)

            if status == "deferred":
                logger.warning("digest flood wait; unprocessed=%d", len(active) - index - 1)
                break
            if status == "system" or (status == "uncertain" and error_code == "client_decode_error"):
                # Service-wide refusal or an unreadable reply: stop the cohort.
                logger.error("digest aborted on %s (%s); unprocessed=%d",
                             status, error_code, len(active) - index - 1)
                break
            if status == "skipped":
                if error_code in ("forbidden", "permanent_bad_request"):
                    try:
                        await unsubscribe(chat_id)
                    except Exception as exc:
                        logger.warning("unsubscribe failed: %s", _safe_error(exc))
                consecutive_failures = 0
            elif status == "uncertain":
                # Delivery may already have happened: never replay this chat,
                # but keep the cohort breaker for the remaining recipients.
                consecutive_failures += 1
                if consecutive_failures >= 10:
                    logger.error("digest aborted; unprocessed=%d", len(active) - index - 1)
                    break
            else:
                consecutive_failures = 0


# ---------- Stage 3 admin control and reconciliation ----------
def future_starts(snapshot, now):
    found = []
    for e in snapshot:
        try:
            dt = parse_dt(e["start_utc"])
        except Exception:
            continue
        if 0 <= (dt - now).total_seconds() <= 7 * 86400:
            found.append((dt, e))
    found.sort(key=lambda x: x[0])
    return found


async def _enqueue_admin_action(request_key, kind, chat_id, *, message_id=None,
                                payload=None, offer_ttl=None):
    # Telegram message/callback IDs and confirmation tokens also deduplicate
    # retries after a restart, independently of the in-memory update cache.
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO lmu_admin_action (request_key, kind, chat_id, message_id, payload, state, expires_at)
            VALUES ($1, $2, $3, $4, $5::jsonb,
                    CASE WHEN $6::interval IS NULL THEN 'pending' ELSE 'offered' END,
                    clock_timestamp() + $6::interval)
            ON CONFLICT (request_key) DO NOTHING
            """,
            request_key, kind, chat_id, message_id, json.dumps(payload or {}), offer_ttl,
        )


async def _make_confirm(mode, week_key, snapshot_id):
    token = uuid.uuid4().hex
    await _enqueue_admin_action(
        f"digest:{token}", mode, int(ADMIN_CHAT_ID),
        payload={"week_key": week_key, "snapshot_id": snapshot_id},
        offer_ttl=timedelta(seconds=CONFIRM_TOKEN_TTL_SECONDS),
    )
    return token


async def _accept_confirm(token, mode, week_key, chat_id, message_id):
    async with DB_POOL.acquire() as conn:
        accepted = await conn.fetchval(
            """
            UPDATE lmu_admin_action
               SET state='pending', accepted_at=clock_timestamp(), message_id=$5
             WHERE request_key=$1 AND kind=$2 AND chat_id=$3 AND payload->>'week_key'=$4
               AND state='offered' AND expires_at > clock_timestamp()
            RETURNING TRUE
            """,
            f"digest:{token}", mode, chat_id, week_key, message_id,
        )
        return accepted or await conn.fetchval(
            """
            SELECT TRUE FROM lmu_admin_action
             WHERE request_key=$1 AND kind=$2 AND chat_id=$3 AND state <> 'offered'
            """,
            f"digest:{token}", mode, chat_id,
        )


async def process_admin_action():
    async with DB_POOL.acquire() as conn:
        action = await conn.fetchrow("""
            WITH next_action AS (
                SELECT request_key FROM lmu_admin_action WHERE state='pending'
                ORDER BY accepted_at, request_key LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE lmu_admin_action AS a SET state='running', started_at=clock_timestamp()
             FROM next_action WHERE a.request_key=next_action.request_key
            RETURNING a.request_key, a.kind, a.chat_id, a.message_id, a.payload
            """)
    if action is None:
        return False

    state = "completed"
    try:
        await _run_admin_action(action)
    except Exception as exc:
        # A send may already have happened; an automatic replay could duplicate it.
        state = "uncertain"
        logger.warning("admin %s action failed: %s", action["kind"], _safe_error(exc))
    async with DB_POOL.acquire() as conn:
        await conn.execute("""
            UPDATE lmu_admin_action SET state=$2, payload='{}'::jsonb, finished_at=clock_timestamp()
             WHERE request_key=$1 AND state='running'
            """, action["request_key"], state)
    return True


async def _run_admin_action(action):
    chat_id, message_id, kind = action["chat_id"], action["message_id"], action["kind"]
    if str(chat_id) != ADMIN_CHAT_ID:
        return

    async def reply(text, reply_markup=None):
        if message_id is None:
            await _try_telegram_reply(bot.send_message, chat_id, text, reply_markup=reply_markup)
        else:
            await _try_telegram_reply(bot.edit_message_text, chat_id=chat_id, message_id=message_id,
                                      text=text, reply_markup=reply_markup)

    if kind == "refresh":
        await _admin_refresh(chat_id, reply, edit=message_id is not None)
    elif kind == "broadcast":
        await _broadcast(json.loads(action["payload"])["text"], reply)
    else:
        await _run_manual_digest(kind, json.loads(action["payload"]), reply)


async def admin_action_worker():
    while DB_POOL is not None and not _shutting_down:
        try:
            if await process_admin_action():
                continue
        except Exception as exc:
            logger.warning("admin action queue unavailable: %s", _safe_error(exc))
        await asyncio.sleep(1)


async def cleanup_admin_actions():
    async with DB_POOL.acquire() as conn:
        await conn.execute("""
            UPDATE lmu_admin_action SET state='uncertain', payload='{}'::jsonb, finished_at=clock_timestamp()
             WHERE state='running' AND started_at < clock_timestamp() - INTERVAL '1 day'
            """)
        await conn.execute("""
            DELETE FROM lmu_admin_action
             WHERE (state='offered' AND expires_at <= clock_timestamp())
                OR (state IN ('completed','uncertain') AND finished_at < clock_timestamp() - INTERVAL '2 days')
            """)


async def _admin_keyboard(week_key, kind):
    # Notifications may be disabled or addressed to a group. Only a private
    # admin can accept a confirmation, so there is no offer to persist then.
    if DB_POOL is None or kind == "completed" or not re.fullmatch(r"[1-9][0-9]{0,15}", ADMIN_CHAT_ID or ""):
        return None
    offer = await _manual_offer(week_key)
    buttons = [[InlineKeyboardButton(text="📊 Статус рассылки", callback_data="adm:st")]]
    if offer and offer[0] == WEEKLY_MANUAL_START_AT:
        token = await _make_confirm(offer[0], week_key, offer[1])
        buttons.append([InlineKeyboardButton(
            text="▶️ Запустить рассылку вручную", callback_data=f"adm:st:{token}")])
    elif offer:
        token = await _make_confirm(offer[0], week_key, offer[1])
        buttons.append([InlineKeyboardButton(
            text="↻ Возобновить рассылку", callback_data=f"adm:rs:{token}")])
    return InlineKeyboardMarkup(inline_keyboard=buttons)


async def _notification_state(week_key):
    if DB_POOL is None:
        return "unknown", "Нет данных о недельной рассылке."
    row = await get_week_row(week_key)
    if row is None:
        return "not_started", f"Неделя {week_key}: данные отсутствуют. Рассылка не начиналась."
    if row["send_completed_at"]:
        return "completed", f"Неделя {week_key}: обработка получателей завершена."
    if row["send_started_at"] is None:
        return "not_started", f"Неделя {week_key}: автоматическая рассылка не начиналась."
    return "partial", f"Неделя {week_key}: рассылка выполнена частично."


async def deliver_admin_notifications():
    """Единый источник состояния уведомлений — lmu_admin_notification."""
    if DB_POOL is None or not ADMIN_CHAT_ID:
        return
    async with DB_POOL.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT DISTINCT week_key FROM lmu_admin_notification
             WHERE state='pending'
               AND (next_retry_at IS NULL OR next_retry_at <= clock_timestamp())
             ORDER BY week_key
            """
        )
    for r in rows:
        key, kind = r["week_key"], "final_alert"
        async with DB_POOL.acquire() as conn:
            now = await _db_now(conn)
        if now < auto_send_window(key)[1]:
            continue
        await ensure_notification(key)
        claimed, attempt_id = await claim_notification(key, kind)
        if not claimed:
            continue
        async with _keep_lease(lambda: _renew_notification(key, kind, attempt_id)) as lost:
            try:
                state, text = await _notification_state(key)
                if state == "completed" and not await _week_delivery_issues(key):
                    await finish_notification(key, kind, attempt_id, "suppressed", "already_completed")
                    continue
                markup = await _admin_keyboard(key, state) if in_window(now, manual_send_window(key)) else None
                async with DB_POOL.acquire() as conn:
                    now = await _db_now(conn)
                if not in_window(now, manual_send_window(key)):
                    markup = None
            except Exception as exc:
                await finish_notification(key, kind, attempt_id, "pending", _safe_error(exc),
                                          now + timedelta(minutes=WEEKLY_RETRY_MINUTES))
                continue
            if lost.is_set():
                continue
            renewed = await _renew_notification(key, kind, attempt_id)
            if not renewed or lost.is_set():
                continue
            try:
                await bot.send_message(int(ADMIN_CHAT_ID), text, reply_markup=markup)
            except TelegramRetryAfter as exc:
                async with DB_POOL.acquire() as conn:
                    now = await _db_now(conn)
                await finish_notification(key, kind, attempt_id, "pending", "retry_after",
                                          now + timedelta(seconds=max(int(exc.retry_after), 60)))
            except (TelegramForbiddenError, TelegramBadRequest) as exc:
                await finish_notification(key, kind, attempt_id, "suppressed", _safe_error(exc))
            except Exception as exc:
                await finish_notification(key, kind, attempt_id, "uncertain", _safe_error(exc))
            else:
                await finish_notification(key, kind, attempt_id, "delivered")


async def _week_delivery_issues(key):
    async with DB_POOL.acquire() as conn:
        return await conn.fetchval(
            "SELECT TRUE FROM lmu_week_recipient WHERE week_key=$1 AND "
            "(status IN ('failed','uncertain') OR error_code='window_closed') LIMIT 1", key,
        )


async def retention_cleanup():
    """90 дней истории; активные и доступные для ручного восстановления циклы не трогаем."""
    if DB_POOL is None:
        return
    async with DB_POOL.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT week_key FROM lmu_week_state WHERE updated_at < NOW()-INTERVAL '90 days' AND NOT manual_hold
            UNION
            SELECT c.week_key FROM lmu_control_capture c
             WHERE c.started_at < NOW()-INTERVAL '90 days'
               AND NOT EXISTS (SELECT 1 FROM lmu_week_state w WHERE w.week_key=c.week_key)
            """
        )
        for row in rows:
            key = row["week_key"]
            async with conn.transaction():
                await _lock_week(conn, key)
                if await _db_now(conn) < manual_send_window(key)[1]:
                    continue
                await conn.execute(
                    """
                    DELETE FROM lmu_week_state w
                     WHERE week_key=$1 AND updated_at < NOW()-INTERVAL '90 days' AND NOT manual_hold
                       AND NOT EXISTS (SELECT 1 FROM lmu_job j WHERE j.week_key=w.week_key
                                        AND j.state IN ('planned','running','expired'))
                       AND NOT EXISTS (SELECT 1 FROM lmu_week_recipient r WHERE r.week_key=w.week_key
                                        AND r.status IN ('pending','deferred','sending'))
                       AND NOT EXISTS (SELECT 1 FROM lmu_admin_notification n WHERE n.week_key=w.week_key
                                        AND n.state IN ('pending','reserved'))
                    """, key,
                )
                await conn.execute(
                    "DELETE FROM lmu_control_capture c WHERE week_key=$1 "
                    "AND NOT EXISTS (SELECT 1 FROM lmu_week_state w WHERE w.week_key=c.week_key)",
                    key,
                )


async def _reconcile_week(key, applied):
    send_at, auto_end = auto_send_window(key)
    _, manual_end = manual_send_window(key)
    prepare_at = _week_start(key) + timedelta(hours=WEEKLY_PREPARE_HOUR, minutes=WEEKLY_PREPARE_MINUTE)
    notify = False
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, key)
            now = await _db_now(conn)
            row = await conn.fetchrow("SELECT * FROM lmu_week_state WHERE week_key=$1", key)
            if row and row["manual_hold"]:
                return
            if row and now >= manual_end:
                await conn.execute(
                    """
                    UPDATE lmu_week_recipient SET status='skipped', error_code='window_closed',
                           finished_at=clock_timestamp(), next_retry_at=NULL, updated_at=NOW()
                     WHERE week_key=$1 AND status IN ('pending','deferred')
                    """, key,
                )
            closed = bool(row and (row["send_completed_at"] or await _close_processed_week(conn, key)))
            if row and (now >= auto_end or closed):
                await conn.execute(
                    """
                    UPDATE lmu_job SET state=$2, attempt_id=NULL, owner_id=NULL, lease_until=NULL, updated_at=NOW()
                     WHERE week_key=$1 AND (kind<>'digest_resume' OR $3)
                       AND (state IN ('planned','expired') OR (state='running' AND lease_until <= clock_timestamp()))
                    """, key, "completed" if closed else "abandoned", closed or now >= manual_end,
                )
            eligible = applied is not None and _week_start(key).date() >= applied.date()
            if (not _mass_send_disabled()) and eligible and not closed and in_window(now, (prepare_at, auto_end)):
                await _ensure_week_row(conn, key)
                if row and row["snapshot_id"]:
                    await _insert_job(conn, f"weekly_digest:{key}", "weekly_digest", key,
                                      max(send_at, row["next_retry_at"] or send_at))
                elif not row or not row["send_started_at"]:
                    await _insert_job(conn, f"weekly_cycle:{key}", "weekly_cycle", key, prepare_at)
            notify = (eligible and ADMIN_CHAT_ID and auto_end <= now < manual_end + timedelta(days=90))
            if closed and notify:
                notify = await conn.fetchval(
                    "SELECT TRUE FROM lmu_week_recipient WHERE week_key=$1 AND "
                    "(status IN ('failed','uncertain') OR error_code='window_closed') LIMIT 1", key,
                )
    if notify:
        await ensure_notification(key)


async def _run_due_job(kind, key, job_id, payload):
    if _shutting_down:
        return
    if kind in ("weekly_cycle", "weekly_digest", "digest_resume") and _mass_send_disabled():
        logger.info("due job %s skipped: mass send disabled", kind)
        return
    if kind == "daily_update":
        await _run_daily_retry(payload["date"])
    elif kind == "weekly_cycle":
        await _prepare_week(key)
    elif kind == "weekly_digest":
        await weekly_digest(key=key)
    elif kind == "digest_resume":
        await _persistent_digest(key, job_id)


async def reconcile():
    """Rebuild local wake-ups and close stale work using persisted state."""
    if _shutting_down or DB_POOL is None:
        return
    await expire_stale_claims()
    await restore_schedule_from_db()
    async with DB_POOL.acquire() as conn:
        now = await _db_now(conn)
        applied = await conn.fetchval("SELECT applied_at FROM lmu_schema_meta WHERE version=1")
        rows = await conn.fetch(
            "SELECT week_key FROM lmu_week_state WHERE week_key <= $1 AND NOT manual_hold "
            "AND (updated_at >= NOW()-INTERVAL '100 days' OR EXISTS "
            "(SELECT 1 FROM lmu_job j WHERE j.week_key=lmu_week_state.week_key "
            "AND j.state IN ('planned','running','expired')))",
            week_key(now),
        )
    current = week_key(now)
    last_ended = current if now >= auto_send_window(current)[1] else week_key(now - timedelta(days=7))
    for key in sorted({current, last_ended, *(row["week_key"] for row in rows)}):
        await _reconcile_week(key, applied)
    await _ensure_daily_job()
    async with DB_POOL.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT j.job_id, j.kind, j.week_key, j.payload FROM lmu_job j
            LEFT JOIN lmu_week_state w USING (week_key)
             WHERE j.state IN ('planned','expired') AND j.run_at <= clock_timestamp()
               AND NOT COALESCE(w.manual_hold, FALSE)
               AND (j.job_id='daily_update' OR j.kind IN ('weekly_cycle','weekly_digest','digest_resume'))
             ORDER BY j.run_at
            """
        )
    for row in rows:
        if _mass_send_disabled() and row["kind"] in ("weekly_cycle", "weekly_digest", "digest_resume"):
            continue
        scheduler.add_job(
            _run_due_job, "date", id=f"due:{row['job_id']}", replace_existing=True,
            args=(row["kind"], row["week_key"], row["job_id"], _json(row["payload"])),
        )
    await deliver_admin_notifications()
    await retention_cleanup()

@dp.callback_query(F.data == "adm:st")
async def cb_admin_digest_status(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    key = manual_cycle_key(datetime.now(timezone.utc))
    state, text = await _notification_state(key)
    await callback.message.edit_text(text, reply_markup=await _admin_keyboard(key, state))
    await callback.answer()


@dp.callback_query(F.data.startswith("adm:st:"))
async def cb_admin_digest_start(callback: types.CallbackQuery):
    await _queue_manual_digest(callback, WEEKLY_MANUAL_START_AT)


@dp.callback_query(F.data.startswith("adm:rs:"))
async def cb_admin_digest_resume(callback: types.CallbackQuery):
    await _queue_manual_digest(callback, WEEKLY_MANUAL_RESUME_AT)


async def _queue_manual_digest(callback, mode):
    if not _admin_authorized(callback):
        return
    if _mass_send_disabled():
        await _try_telegram_reply(callback.answer, "Массовые отправки отключены", show_alert=True)
        return
    key = manual_cycle_key(datetime.now(timezone.utc))
    token = callback.data.split(":", 2)[2]
    message = callback.message
    if not await _accept_confirm(token, mode, key, message.chat.id, message.message_id):
        await _try_telegram_reply(callback.answer, "Кнопка устарела", show_alert=True)
        return
    await _try_telegram_reply(callback.answer)


def _snapshot_token(value):
    return None if value is None or str(value) == "none" else str(value)


async def _manual_offer(key):
    if DB_POOL is None:
        return None
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, key)
            row = await conn.fetchrow("SELECT * FROM lmu_week_state WHERE week_key=$1", key)
            return await _manual_offer_locked(conn, key, row, await _db_now(conn))


async def _manual_offer_locked(conn, key, row, now):
    if not in_window(now, manual_send_window(key)):
        return None
    if row and (row["manual_hold"] or row["send_completed_at"]):
        return None
    if not await _trusted_control(conn, key, row):
        return None
    if await conn.fetchval(
        """
        SELECT 1 FROM lmu_job WHERE week_key=$1
           AND ((kind IN ('weekly_digest','digest_resume') AND state='running'
                 AND lease_until > clock_timestamp())
                OR (kind='digest_resume' AND state IN ('planned','expired')))
        LIMIT 1
        """, key,
    ):
        return None
    if not row or row["send_started_at"] is None:
        return WEEKLY_MANUAL_START_AT, _snapshot_token(row["snapshot_id"] if row else None)
    if _result_from_week(row) is None or not await conn.fetchval(
        "SELECT 1 FROM lmu_week_recipient WHERE week_key=$1 AND status IN ('pending','deferred') "
        "AND attempts < $2 LIMIT 1", key, RECIPIENT_MAX_ATTEMPTS,
    ):
        return None
    return WEEKLY_MANUAL_RESUME_AT, str(row["snapshot_id"])


async def _run_manual_digest(mode, payload, reply):
    # A confirmation token can outlive the deployment switch; re-check at run time.
    if _mass_send_disabled():
        await reply("Массовые отправки отключены")
        return
    key = payload["week_key"]
    snapshot_id = _snapshot_token(payload["snapshot_id"])
    window = manual_send_window(key)
    async with DB_POOL.acquire() as conn:
        now = await _db_now(conn)
    if not in_window(now, window):
        await reply("Ручное окно закрыто.")
        return
    start = mode == WEEKLY_MANUAL_START_AT
    if await _manual_offer(key) != (mode, snapshot_id):
        await reply("Состояние недели изменилось; кнопка недействительна.")
        return
    previous = await result_from_db(key)
    refresh = start or previous is None or not future_starts(previous.snapshot, now)
    result = await update_rc_cache(force=True, reason=mode) if refresh else previous
    job_id, reason = await _authorize_manual_digest(key, mode, snapshot_id, result, refresh)
    if job_id is None:
        await reply(reason)
        return
    await _persistent_digest(key, job_id)
    final = await get_week_row(key)
    completed = final and final["send_completed_at"]
    if start:
        await reply("Ручная рассылка завершена." if completed else "Ручная рассылка выполнена частично.")
    else:
        await reply("Возобновление завершено." if completed else "Возобновление выполнено частично.")


async def _authorize_manual_digest(key, mode, expected_id, result, refresh):
    async with DB_POOL.acquire() as conn:
        async with conn.transaction():
            await _lock_week(conn, key)
            row = await conn.fetchrow("SELECT * FROM lmu_week_state WHERE week_key=$1", key)
            now = await _db_now(conn)
            if await _manual_offer_locked(conn, key, row, now) != (mode, expected_id):
                return None, "Состояние недели изменилось; кнопка недействительна."
            if not await _check_week(conn, key, row, result, now, manual=True, persisted=not refresh):
                return None, ("Неделя не подтверждена; рассылка не запущена."
                              if mode == WEEKLY_MANUAL_START_AT
                              else "Снимок не подтверждён; возобновление невозможно.")
            if mode == WEEKLY_MANUAL_RESUME_AT and result.composition_signature != row["composition_signature"]:
                return None, "Состав недели изменился; возобновление с новым снимком запрещено."
            if row is None or row["control_state"] == "missing":
                control = await _trusted_control(conn, key, row)
                await _ensure_week_row(conn, key)
                await conn.execute(
                    "UPDATE lmu_week_state SET control_state='valid', control_signature=$2, control_captured_at=$3 "
                    "WHERE week_key=$1", key, control["composition_signature"],
                    datetime.fromisoformat(control["captured_at"]),
                )
            snapshot_id = (await confirm_week_snapshot(conn, result, key, replace=True)
                           if refresh else row["snapshot_id"])
            if snapshot_id is None:
                raise RuntimeError("snapshot_not_confirmed")
            retry_at = max(now, row["next_retry_at"] or now) if row else now
            # A token authorizes only this persisted version and manual window.
            job_id = f"digest_resume:{key}:{uuid.uuid4().hex}"
            await _insert_job(conn, job_id, "digest_resume", key, retry_at, {"snapshot_id": str(snapshot_id)})
            return job_id, None

# ---------- Admin panel Stage 4 ----------
def _admin_panel_keyboard(lang):
    ru = lang == "ru"
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=("👥 Пользователи" if ru else "👥 Users"), callback_data="admin:users"),
         InlineKeyboardButton(text=("📨 Рассылка" if ru else "📨 Digest"), callback_data="admin:digest")],
        [InlineKeyboardButton(text=("🏁 Расписание" if ru else "🏁 Schedule"), callback_data="admin:schedule"),
         InlineKeyboardButton(text=("⚙️ Система" if ru else "⚙️ System"), callback_data="admin:system")],
        [InlineKeyboardButton(text=("🔄 Обновить расписание" if ru else "🔄 Refresh schedule"), callback_data="admin:refresh"),
         InlineKeyboardButton(text=("📢 Объявление" if ru else "📢 Broadcast"), callback_data="admin:broadcast")],
    ])


def _admin_section_keyboard(section, lang):
    ru = lang == "ru"
    rows = []
    if section != "admin:panel":
        rows.append([InlineKeyboardButton(text=("🔄 Обновить" if ru else "🔄 Refresh"), callback_data=section)])
    rows.append([InlineKeyboardButton(text=("⬅️ Назад" if ru else "⬅️ Back"), callback_data="admin:panel")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def _pct(num, den):
    if not den:
        return "0%"
    return f"{round(num / den * 100)}%"


def _fmt_dt(value):
    if value is None:
        return "Нет данных"
    try:
        return value.strftime("%d.%m.%Y %H:%M UTC")
    except Exception:
        return str(value)


async def _admin_users_metrics():
    if DB_POOL is None:
        return None
    try:
        async with DB_POOL.acquire() as conn:
            # One statement = one snapshot: numerator and denominator cannot
            # come from different moments while subscriptions change.
            row = await conn.fetchrow(
                """
                WITH all_chats AS (
                    SELECT chat_id FROM users
                    UNION
                    SELECT chat_id FROM subscribers
                )
                SELECT
                    (SELECT COUNT(*) FROM all_chats) AS users,
                    (SELECT COUNT(DISTINCT chat_id) FROM subscribers
                      WHERE daily = 1) AS subscribers,
                    (SELECT COUNT(*) FROM users
                      WHERE last_seen >= NOW() - INTERVAL '1 day') AS active_1d,
                    (SELECT COUNT(*) FROM users
                      WHERE last_seen >= NOW() - INTERVAL '7 days') AS active_7d,
                    (SELECT COUNT(*) FROM users
                      WHERE last_seen >= NOW() - INTERVAL '30 days') AS active_30d,
                    (SELECT COUNT(*) FROM users
                      WHERE first_seen >= NOW() - INTERVAL '7 days') AS new_7d,
                    (SELECT COUNT(*) FROM users
                      WHERE first_seen >= NOW() - INTERVAL '30 days') AS new_30d,
                    (SELECT COALESCE(jsonb_agg(jsonb_build_object(
                                'lang', t.lang, 'n', t.n)), '[]'::jsonb)
                       FROM (SELECT COALESCE(lang, 'ru') AS lang, COUNT(*) AS n
                               FROM subscribers GROUP BY 1) t) AS langs
                """
            )
        langs = sorted(
            ((item["lang"], item["n"]) for item in json.loads(row["langs"] or "[]")),
            key=lambda item: (-item[1], item[0]),
        )
        return {
            "users": row["users"] or 0,
            "subscribers": row["subscribers"] or 0,
            "active_1d": row["active_1d"] or 0,
            "active_7d": row["active_7d"] or 0,
            "active_30d": row["active_30d"] or 0,
            "new_7d": row["new_7d"] or 0,
            "new_30d": row["new_30d"] or 0,
            "langs": langs,
        }
    except Exception:
        return None


def _admin_users_text(lang, m):
    ru = lang == "ru"
    if m is None:
        return "👥 " + ("Пользователи\n\nНет данных" if ru else "Users\n\nNo data")
    langs = ", ".join(f"{name}: {count}" for name, count in m["langs"]) or ("Нет данных" if ru else "No data")
    return "\n".join([
        "👥 " + ("Пользователи" if ru else "Users"),
        "",
        f"{'Всего пользователей' if ru else 'Total users'}: {m['users']}",
        f"{'Подписчики' if ru else 'Subscribers'}: {m['subscribers']} ({_pct(m['subscribers'], m['users'])})",
        f"{'Активные 24ч' if ru else 'Active 24h'}: {m['active_1d']}",
        f"{'Активные 7д' if ru else 'Active 7d'}: {m['active_7d']}",
        f"{'Активные 30д' if ru else 'Active 30d'}: {m['active_30d']}",
        f"{'Новые 7д' if ru else 'New 7d'}: {m['new_7d']}",
        f"{'Новые 30д' if ru else 'New 30d'}: {m['new_30d']}",
        f"{'Языки' if ru else 'Languages'}: {langs}",
    ])


async def _admin_digest_metrics():
    if DB_POOL is None:
        return None
    now = datetime.now(timezone.utc)
    # Until Tuesday 10:00 UTC the manual/control cycle still belongs to the
    # previous week; use the same key for the panel, history and DB gate.
    current_week = manual_cycle_key(now)
    try:
        async with DB_POOL.acquire() as conn:
            row = await conn.fetchrow("SELECT * FROM lmu_week_state WHERE week_key = $1", current_week)
            status_rows = await conn.fetch("SELECT status, COUNT(*) AS n FROM lmu_week_recipient WHERE week_key = $1 GROUP BY status", current_week)
            history_rows = await conn.fetch(
                """
                SELECT w.week_key, w.send_started_at, w.send_completed_at
                  FROM lmu_week_state w
                 WHERE w.week_key <= $1
                   AND (
                        w.send_started_at IS NOT NULL
                     OR w.send_completed_at IS NOT NULL
                     OR w.snapshot_id IS NOT NULL
                     OR w.confirmed_at IS NOT NULL
                     OR w.recipients_frozen_at IS NOT NULL
                     OR w.attempt_count > 0
                     OR w.next_retry_at IS NOT NULL
                     OR EXISTS (SELECT 1 FROM lmu_job j
                                 WHERE j.week_key = w.week_key AND j.kind <> 'daily_update')
                     OR EXISTS (SELECT 1 FROM lmu_week_recipient r WHERE r.week_key = w.week_key)
                   )
                 ORDER BY w.week_key DESC LIMIT 10
                """,
                current_week,
            )
            all_status_rows = await conn.fetch("SELECT week_key, status, COUNT(*) AS n FROM lmu_week_recipient GROUP BY week_key, status")
            # The same gate the sending path uses: committed control with a
            # trusted signature/time, no manual hold and no completed cycle.
            control = await _trusted_control(conn, current_week, row)
        counts = {s: 0 for s in ("pending", "sending", "sent", "deferred", "failed", "uncertain", "skipped")}
        for r in status_rows:
            if r["status"] in counts:
                counts[r["status"]] = r["n"]
        recipients = sum(counts.values())
        history_map = {}
        for r in all_status_rows:
            history_map.setdefault(r["week_key"], {})[r["status"]] = r["n"]
        history = []
        for hr in history_rows:
            wk = hr["week_key"]
            hc = history_map.get(wk, {})
            hrecipients = sum(hc.values())
            hsent = hc.get("sent", 0)
            history.append((wk, hrecipients, hsent, hr["send_started_at"], hr["send_completed_at"]))
        gate_ok = bool(control and not (row and (row["manual_hold"] or row["send_completed_at"])))
        return {
            "week_key": current_week,
            "row": row,
            "counts": counts,
            "recipients": recipients,
            "history": history,
            "gate_ok": gate_ok,
        }
    except Exception:
        return None


def _admin_digest_text(lang, m):
    ru = lang == "ru"
    if m is None:
        return "📨 " + ("Недельная рассылка\n\nНет данных" if ru else "Weekly digest\n\nNo data")
    counts = m["counts"]
    recipients = m["recipients"]
    sent = counts.get("sent", 0)
    lines = [
        "📨 " + ("Недельная рассылка" if ru else "Weekly digest"),
        "",
        f"{'Неделя' if ru else 'Week'}: {m['week_key']}",
        f"{'Получатели' if ru else 'Recipients'}: {recipients}",
        f"{'Отправлено' if ru else 'Sent'}: {counts.get('sent', 0)}",
        f"{'Ошибки' if ru else 'Errors'}: {counts.get('failed', 0)}",
        f"{'Ожидающие' if ru else 'Pending'}: {counts.get('pending', 0)}",
        f"{'Отправка' if ru else 'Sending'}: {counts.get('sending', 0)}",
        f"{'Отложенные' if ru else 'Deferred'}: {counts.get('deferred', 0)}",
        f"{'Неопределённые' if ru else 'Uncertain'}: {counts.get('uncertain', 0)}",
        f"{'Пропущенные' if ru else 'Skipped'}: {counts.get('skipped', 0)}",
        f"{'Успешность' if ru else 'Success rate'}: {_pct(sent, recipients)}",
        "",
        ("История последних 10 недель:" if ru else "Last 10 weeks:"),
    ]
    if not m["history"]:
        lines.append("Нет данных" if ru else "No data")
    else:
        for wk, hrecipients, hsent, started, completed in m["history"]:
            status = "✅" if completed else ("⏳" if started else "—")
            lines.append(f"{status} {wk}: {hsent}/{hrecipients} ({_pct(hsent, hrecipients)})")
    row = m["row"]
    lines.extend([
        "",
        f"{'Готовность' if ru else 'Ready'}: "
        + ("✅" if m.get("gate_ok") else "⛔"),
    ])
    if row is not None:
        lines.extend([
            f"{'Удержание' if ru else 'Manual hold'}: "
            + ("✅" if row.get("manual_hold") else "—"),
            f"{'Подтверждение' if ru else 'Confirmation'}: {row.get('control_state', 'Нет данных')}",
            f"{'Подтверждено' if ru else 'Confirmed at'}: {_fmt_dt(row.get('confirmed_at'))}",
        ])
    return "\n".join(lines)


async def _admin_schedule_metrics():
    if DB_POOL is None:
        return None
    now = datetime.now(timezone.utc)
    current_week = racing_week_start(now).date().isoformat()
    try:
        async with DB_POOL.acquire() as conn:
            await conn.fetchval("SELECT 1")
            week_row = await conn.fetchrow("SELECT control_state, confirmed_at, snapshot_id, control_captured_at FROM lmu_week_state WHERE week_key = $1", current_week)
            persisted = await conn.fetchrow("SELECT stored_at, load_finished_at, snapshot_id FROM lmu_schedule_state WHERE id = 1")
        return {
            "week_row": week_row,
            "persisted": persisted,
            "events": len(load_events()),
        }
    except Exception:
        return None


def _rc_state():
    res = _last_rc_attempt
    if res is None:
        return "Нет данных"
    outcome = getattr(res, "outcome", None)
    if outcome == UpdateOutcome.SUCCESS.value:
        return "OK"
    if outcome == UpdateOutcome.SKIPPED_THROTTLE.value:
        return "Пропущено"
    return "Ошибка"


def _fmt_update_result(res):
    if res is None:
        return "Нет данных"
    try:
        local = res.finished_at.strftime("%d.%m.%Y %H:%M UTC")
    except Exception:
        local = "Нет данных"
    return f"{local} | {getattr(res, 'reason', '')} | {getattr(res, 'outcome', '')} | {getattr(res, 'count', 0)}" + (f" | {res.error}" if getattr(res, "error", None) else "")


def _last_successful_update_text(persisted, in_memory):
    if in_memory is not None:
        return _fmt_update_result(in_memory)
    if persisted is not None and persisted.get("load_finished_at") is not None:
        return _fmt_dt(persisted["load_finished_at"])
    if persisted is not None and persisted.get("stored_at") is not None:
        return _fmt_dt(persisted["stored_at"])
    return "Нет данных"


def _admin_schedule_text(lang, m):
    ru = lang == "ru"
    if m is None:
        return "🏁 " + ("Расписание\n\nНет данных" if ru else "Schedule\n\nNo data")
    persisted = m.get("persisted") if m else None
    week_row = m.get("week_row") if m else None
    rc_state = _rc_state()
    next_runs = [j.next_run_time for j in scheduler.get_jobs() if getattr(j, "func", None) in (daily_update_job, weekly_cycle) and getattr(j, "next_run_time", None) is not None]
    next_update = min(next_runs) if next_runs else None
    lines = [
        "🏁 " + ("Расписание" if ru else "Schedule"),
        "",
        f"{'RaceControl' if ru else 'RaceControl'}: {rc_state}",
        f"{'Последняя попытка' if ru else 'Last attempt'}: {_fmt_update_result(_last_rc_attempt)}",
        f"{'Последнее успешное обновление' if ru else 'Last successful update'}: {_last_successful_update_text(persisted, _last_rc_success)}",
        f"{'Сохранено в БД' if ru else 'Stored in DB'}: {_fmt_dt(persisted['stored_at'] if persisted else None)}",
        f"{'Следующее обновление' if ru else 'Next update'}: {_fmt_dt(next_update)}",
        f"{'События' if ru else 'Events'}: {m.get('events', 0)}",
    ]
    if week_row is not None:
        lines.extend([
            f"{'Состояние недели' if ru else 'Week state'}: {week_row.get('control_state', 'Нет данных')}",
            f"{'Подтверждено' if ru else 'Confirmed at'}: {_fmt_dt(week_row.get('confirmed_at'))}",
            f"{'ID снимка' if ru else 'Snapshot ID'}: {week_row.get('snapshot_id') or 'Нет данных'}",
        ])
    else:
        lines.append("Нет данных" if ru else "No data")
    return "\n".join(lines)


async def _admin_system_metrics():
    if DB_POOL is None:
        db_ready = False
        pool_size = None
        pool_idle = None
    else:
        db_ready = False
        try:
            async with DB_POOL.acquire() as conn:
                await conn.fetchval("SELECT 1")
            db_ready = True
        except Exception:
            db_ready = False
        pool_size = getattr(DB_POOL, "get_size", lambda: None)()
        pool_idle = getattr(DB_POOL, "get_idle_size", lambda: None)()
    jobs = scheduler.get_jobs() if scheduler is not None else []
    next_runs = [j.next_run_time for j in jobs if getattr(j, "next_run_time", None) is not None]
    next_run = min(next_runs) if next_runs else None
    last_error = "Нет данных"
    if _last_rc_attempt is not None and getattr(_last_rc_attempt, "error", None):
        last_error = _last_rc_attempt.error
    return {
        "db_ready": db_ready,
        "pool_size": pool_size,
        "pool_idle": pool_idle,
        "scheduler_running": getattr(scheduler, "running", False),
        "jobs": len(jobs),
        "next_run": next_run,
        "uptime": round(time.monotonic() - _boot_monotonic, 1),
        "version": APP_VERSION,
        "last_error": last_error,
    }


def _admin_system_text(lang, m):
    ru = lang == "ru"
    if m is None:
        return "⚙️ " + ("Система\n\nНет данных" if ru else "System\n\nNo data")
    db_text = "OK" if m["db_ready"] else "Нет данных"
    pool_text = "Нет данных" if m["pool_size"] is None else f"{m['pool_size']} (idle {m['pool_idle']})"
    sched_text = ("работает" if m["scheduler_running"] else "остановлен") if ru else ("running" if m["scheduler_running"] else "stopped")
    return "\n".join([
        "⚙️ " + ("Система" if ru else "System"),
        "",
        f"{'PostgreSQL' if ru else 'PostgreSQL'}: {db_text}",
        f"{'Пул соединений' if ru else 'Connection pool'}: {pool_text}",
        f"{'Планировщик' if ru else 'Scheduler'}: {sched_text}",
        f"{'Задач' if ru else 'Jobs'}: {m['jobs']}",
        f"{'Ближайшая задача' if ru else 'Next job'}: {_fmt_dt(m['next_run'])}",
        f"{'Uptime' if ru else 'Uptime'}: {m['uptime']} с",
        f"{'Версия' if ru else 'Version'}: {m['version']}",
        f"{'Последняя ошибка' if ru else 'Last error'}: {m['last_error']}",
    ])


async def _safe_admin_lang(chat_id):
    try:
        return await get_lang(chat_id)
    except Exception:
        return "ru"


async def _admin_panel_text(lang):
    ru = lang == "ru"
    users = await _admin_users_metrics()
    digest = await _admin_digest_metrics()
    schedule = await _admin_schedule_metrics()
    system = await _admin_system_metrics()
    u_total = users["users"] if users is not None else None
    u_subs = users["subscribers"] if users is not None else None
    d_recipients = digest["recipients"] if digest is not None else None
    d_sent = digest["counts"].get("sent", 0) if digest is not None else None
    s_events = schedule["events"] if schedule is not None else None
    s_rc = _rc_state()
    return "\n".join([
        ("Админ-панель" if ru else "Admin panel"),
        "",
        ("Краткая сводка:" if ru else "Summary:"),
        f"👥 {'Пользователи' if ru else 'Users'}: {u_total if u_total is not None else 'Нет данных'} ({'подписчики' if ru else 'subscribers'} {u_subs if u_subs is not None else 'Нет данных'})",
        f"📨 {'Рассылка' if ru else 'Digest'}: {(d_sent if d_sent is not None else 'Нет данных')}/{(d_recipients if d_recipients is not None else 'Нет данных')} ({_pct(d_sent or 0, d_recipients or 0) if d_recipients is not None else 'Нет данных'})",
        f"🏁 {'Расписание' if ru else 'Schedule'}: {s_rc}, {'событий' if ru else 'events'} {s_events if s_events is not None else 'Нет данных'}",
        f"⚙️ {'Система' if ru else 'System'}: {'OK' if system and system['db_ready'] else 'Нет данных'}, uptime {(system['uptime'] if system else 'Нет данных')}",
    ])


async def _safe_edit_text(message, text, reply_markup=None):
    try:
        await message.edit_text(text, reply_markup=reply_markup)
    except TelegramBadRequest as exc:
        if "not modified" not in str(exc).lower():
            raise


async def _admin_panel_render(target, lang):
    text = await _admin_panel_text(lang)
    kb = _admin_panel_keyboard(lang)
    if hasattr(target, "message") and getattr(target, "message", None) is not None:
        await _safe_edit_text(target.message, text, reply_markup=kb)
        await target.answer()
    else:
        await target.answer(text, reply_markup=kb)


async def _admin_section_render(target, section, lang, text):
    kb = _admin_section_keyboard(section, lang)
    if hasattr(target, "message") and getattr(target, "message", None) is not None:
        await _safe_edit_text(target.message, text, reply_markup=kb)
        await target.answer()
    else:
        await target.answer(text, reply_markup=kb)


@dp.callback_query(F.data == "admin:panel")
async def cb_admin_panel(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    lang = await _safe_admin_lang(callback.from_user.id)
    await _admin_panel_render(callback, lang)


@dp.callback_query(F.data == "admin:users")
async def cb_admin_users(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    lang = await _safe_admin_lang(callback.from_user.id)
    metrics = await _admin_users_metrics()
    text = _admin_users_text(lang, metrics)
    await _admin_section_render(callback, "admin:users", lang, text)


async def _admin_digest_keyboard(week_key, lang):
    ru = lang == "ru"
    rows = [[InlineKeyboardButton(text=("🔄 Обновить" if ru else "🔄 Refresh"), callback_data="admin:digest")],
            [InlineKeyboardButton(text=("⬅️ Назад" if ru else "⬅️ Back"), callback_data="admin:panel")]]
    try:
        offer = await _manual_offer(week_key)
        if offer and offer[0] == WEEKLY_MANUAL_START_AT:
            token = await _make_confirm(offer[0], week_key, offer[1])
            rows.insert(0, [InlineKeyboardButton(text=("▶️ Запустить рассылку вручную" if ru else "▶️ Start digest manually"), callback_data=f"adm:st:{token}")])
        elif offer:
            token = await _make_confirm(offer[0], week_key, offer[1])
            rows.insert(0, [InlineKeyboardButton(text=("↻ Возобновить рассылку" if ru else "↻ Resume digest"), callback_data=f"adm:rs:{token}")])
    except Exception:
        pass
    return InlineKeyboardMarkup(inline_keyboard=rows)


@dp.callback_query(F.data == "admin:digest")
async def cb_admin_digest(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    lang = await _safe_admin_lang(callback.from_user.id)
    metrics = await _admin_digest_metrics()
    text = _admin_digest_text(lang, metrics)
    week_key = metrics["week_key"] if metrics else manual_cycle_key(datetime.now(timezone.utc))
    kb = await _admin_digest_keyboard(week_key, lang)
    await _safe_edit_text(callback.message, text, reply_markup=kb)
    await callback.answer()


@dp.callback_query(F.data == "admin:schedule")
async def cb_admin_schedule(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    lang = await _safe_admin_lang(callback.from_user.id)
    metrics = await _admin_schedule_metrics()
    text = _admin_schedule_text(lang, metrics)
    await _admin_section_render(callback, "admin:schedule", lang, text)


@dp.callback_query(F.data == "admin:system")
async def cb_admin_system(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    lang = await _safe_admin_lang(callback.from_user.id)
    metrics = await _admin_system_metrics()
    text = _admin_system_text(lang, metrics)
    await _admin_section_render(callback, "admin:system", lang, text)


@dp.callback_query(F.data == "admin:back")
async def cb_admin_back(callback: types.CallbackQuery):
    if not _admin_authorized(callback):
        return
    lang = await _safe_admin_lang(callback.from_user.id)
    await _admin_panel_render(callback, lang)


# ---------- Web ----------
async def telegram_webhook(request):
    token = request.headers.get("X-Telegram-Bot-Api-Secret-Token", "")
    if (not WEBHOOK_SECRET or not _WEBHOOK_SECRET_RE.fullmatch(token)
            or not hmac.compare_digest(token, WEBHOOK_SECRET)):
        raise web.HTTPUnauthorized()
    if _shutting_down:
        raise web.HTTPServiceUnavailable()
    try:
        async with asyncio.timeout(WEBHOOK_TIMEOUT_SECONDS):
            try:
                update = types.Update.model_validate(await request.json(), context={"bot": bot})
            except ValueError:
                raise web.HTTPBadRequest() from None
            # feed_webhook_update may acknowledge on its own timeout. Use the
            # dispatcher entry point that propagates completion and errors.
            await dp.feed_update(bot, update)
    except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as exc:
        logger.warning("webhook retry: %s", _safe_error(exc))
        raise web.HTTPServiceUnavailable() from None
    return web.json_response({})


async def health(request):
    return web.Response(text="ok")


async def healthz(request):
    db_ready = False
    if DB_POOL is not None:
        try:
            async with asyncio.timeout(2):
                async with DB_POOL.acquire() as conn:
                    await conn.fetchval("SELECT 1")
            db_ready = True
        except Exception:
            db_ready = False
    ready = db_ready and scheduler.running and not _shutting_down
    status_code = 200 if ready else 503
    return web.json_response({
        "status": "shutting_down" if _shutting_down else ("ok" if ready else "degraded"),
        "db_ready": db_ready,
        "scheduler_running": scheduler.running,
        "shutting_down": _shutting_down,
        "last_update_at": _last_rc_update.isoformat() if _last_rc_update else None,
        "uptime_seconds": round(time.monotonic() - _boot_monotonic, 1),
    }, status=status_code)


REFRESH_MIN_INTERVAL_SECONDS = 60
_last_refresh_monotonic = None
_refresh_in_progress = False


async def refresh_endpoint(request):
    """HTTP-контракт M8 сохранён полностью."""
    global _last_refresh_monotonic, _refresh_in_progress
    if not REFRESH_SECRET:
        return web.json_response({"error": "refresh is not configured"}, status=503)

    token = request.headers.get("X-Refresh-Token", "")
    if not hmac.compare_digest(token.encode("utf-8"), REFRESH_SECRET.encode("utf-8")):
        return web.json_response({"error": "forbidden"}, status=403)

    now = time.monotonic()
    if _refresh_in_progress:
        return web.json_response({"error": "refresh in progress"}, status=429, headers={"Retry-After": "60"})
    wait = 0 if _last_refresh_monotonic is None else REFRESH_MIN_INTERVAL_SECONDS - (now - _last_refresh_monotonic)
    if wait > 0:
        retry_after = int(wait) + 1
        return web.json_response(
            {"error": "too many requests", "retry_after": retry_after},
            status=429,
            headers={"Retry-After": str(retry_after)},
        )

    _last_refresh_monotonic = now
    _refresh_in_progress = True
    try:
        result = await update_rc_cache(force=True, reason="http")
        ok = result is not None and result.outcome == UpdateOutcome.SUCCESS.value
        payload = {"updated": result.count if result is not None else 0,
                   "status": "ok" if ok else "failed"}
        if result is not None and result.error:
            payload["error"] = result.error
        return web.json_response(payload, status=200 if ok else 503)
    finally:
        _refresh_in_progress = False


def _result_payload(result):
    if result is None:
        return None
    return {
        "reason": result.reason,
        "outcome": result.outcome,
        "count": result.count,
        "finished_at": result.finished_at.isoformat() if result.finished_at else None,
        "error": result.error,
    }


async def metrics(request):
    if not REFRESH_SECRET:
        return web.json_response({"error": "metrics is not configured"}, status=503)
    token = request.headers.get("X-Refresh-Token", "")
    if not hmac.compare_digest(token.encode("utf-8"), REFRESH_SECRET.encode("utf-8")):
        return web.json_response({"error": "forbidden"}, status=403)
    data = {
        "last_update": _last_rc_update.isoformat() if _last_rc_update else None,
        "events": len(load_events()),
        "last_attempt": _result_payload(_last_rc_attempt),
        "last_success": _result_payload(_last_rc_success),
    }
    return web.json_response(data)


def _request_stop(*_args):
    """Single stop entry point for signals and shutdown: one deadline, one event."""
    global _shutting_down, _shutdown_deadline, _stop_event
    _shutting_down = True
    if _shutdown_deadline is None:
        _shutdown_deadline = time.monotonic() + SHUTDOWN_BUDGET_SECONDS
    setter = getattr(_stop_event, "set", None)
    if callable(setter):
        setter()


def _remaining(deadline):
    return max(0.0, deadline - time.monotonic())


def _consume_task_result(task):
    """Retrieve a best-effort cancelled task's result to avoid warnings."""
    try:
        if not task.cancelled():
            task.exception()
    except Exception:
        pass


async def _await_within(awaitable, timeout, label):
    """Await an awaitable under a hard bound from the shared shutdown budget.

    asyncio.wait_for() cancels its inner task on timeout and then waits for
    that task to finish. A cleanup coroutine that suppresses CancelledError
    therefore extends the wait past the deadline. asyncio.wait() returns when
    the bound expires: the inner task is cancelled once but never awaited
    again, so a stubborn cleanup cannot stretch the single shutdown budget.
    TimeoutError is raised on expiry to preserve the wait_for() contract that
    the shutdown callers rely on.
    """
    if timeout is None or timeout <= 0:
        raise TimeoutError("%s: shutdown budget exhausted" % label)
    task = REAL_ENSURE_FUTURE(awaitable)
    try:
        _done, pending = await REAL_WAIT({task}, timeout=timeout)
    except REAL_CANCELLED_ERROR:
        if not task.done():
            task.cancel()
            task.add_done_callback(_consume_task_result)
        raise
    if pending:
        task.cancel()
        task.add_done_callback(_consume_task_result)
        raise TimeoutError("%s: shutdown budget exhausted" % label)
    return task.result()


class _StartupStopped(Exception):
    """A startup stage was interrupted by a stop signal, not a startup failure."""


async def _await_cancellation(*awaitables):
    """Drain cancelled awaitables, but never past the shared shutdown budget.

    asyncio.wait() returns at the deadline instead of waiting for the rest of
    the cancellation, which wait_for(gather(...)) would do after a timeout.
    """
    left = _remaining(_shutdown_deadline) if _shutdown_deadline else SHUTDOWN_BUDGET_SECONDS
    if left <= 0 or not awaitables:
        return
    try:
        await REAL_WAIT(awaitables, timeout=left)
    except TimeoutError:
        pass


async def _startup_stage(awaitable):
    """Await a startup stage, but cancel it as soon as a stop is requested."""
    wait = getattr(_stop_event, "wait", None)
    if not callable(wait):
        return await awaitable
    task = REAL_ENSURE_FUTURE(awaitable)
    waiter = REAL_ENSURE_FUTURE(wait())
    try:
        done, _ = await REAL_WAIT({task, waiter}, return_when=REAL_FIRST_COMPLETED)
    except REAL_CANCELLED_ERROR:
        waiter.cancel()
        if not task.done():
            task.cancel()
        await _await_cancellation(task, waiter)
        raise
    waiter.cancel()
    if waiter in done and _shutting_down and task not in done:
        task.cancel()
        await _await_cancellation(task, waiter)
        raise _StartupStopped()
    if not waiter.done():
        await _await_cancellation(waiter)
    return await task


async def _wait_for_tasks(deadline):
    """Give active tasks a bounded grace period, then cancel the remainder."""
    tasks = [t for t in REAL_ALL_TASKS() if t is not REAL_CURRENT_TASK()]
    if not tasks:
        return
    grace = min(SHUTDOWN_GRACE_SECONDS, _remaining(deadline))
    if grace > 0:
        try:
            done, pending = await REAL_WAIT(tasks, timeout=grace)
            if not pending:
                return
        except REAL_CANCELLED_ERROR:
            for task in tasks:
                if not task.done():
                    task.cancel()
            raise
    else:
        pending = list(tasks)
    pending = [task for task in pending if not task.done()]
    for task in pending:
        task.cancel()
    if not pending:
        return
    # A task may suppress CancelledError. Give it the rest of the budget once,
    # then stop waiting regardless of whether it actually finished.
    left = _remaining(deadline)
    if left <= 0:
        logger.warning("shutdown timeout: %s tasks still pending", len(pending))
        return
    try:
        _done, still_pending = await REAL_WAIT(pending, timeout=left)
    except REAL_CANCELLED_ERROR:
        raise
    if still_pending:
        logger.warning("shutdown timeout: %s tasks still pending", len(still_pending))


async def _finalize_tasks(tasks, timeout):
    """Bound finalization of leftover tasks; never wait unbounded.

    ``asyncio.run()`` finalizes by cancelling leftover tasks and gathering them
    without any deadline, which can wait unbounded after the shutdown budget is
    exhausted. The finalization here is bounded by ``timeout`` instead.
    """
    pending = [t for t in REAL_ALL_TASKS() if t is not REAL_CURRENT_TASK() and not t.done()]
    if not pending or timeout is None or timeout <= 0:
        return
    for task in pending:
        task.cancel()
    try:
        await REAL_WAIT(pending, timeout=timeout)
    except REAL_CANCELLED_ERROR:
        raise
    for task in pending:
        if not task.done():
            logger.warning("finalization: task %s still pending after bound", task)


async def _bot_main():
    """Run main() and bound finalization of leftover tasks by the shutdown budget.

    Never adds SHUTDOWN_GRACE_SECONDS on top of the exhausted shared budget:
    the remaining time is the only allowed finalization window.
    """
    try:
        await main()
    finally:
        tasks = [t for t in REAL_ALL_TASKS() if t is not REAL_CURRENT_TASK() and not t.done()]
        if tasks:
            deadline = _shutdown_deadline if _shutdown_deadline is not None else time.monotonic() + SHUTDOWN_BUDGET_SECONDS
            await _finalize_tasks(tasks, _remaining(deadline))


async def shutdown():
    """Graceful shutdown inside one budget:

    scheduler -> HTTP -> tasks (grace, then cancel) -> Telegram -> PostgreSQL.
    PostgreSQL is terminated when its close cannot finish inside the budget.
    """
    global DB_POOL, _app_runner
    _request_stop()
    deadline = _shutdown_deadline
    cancelled = False
    # pause() stops new jobs without cancelling coroutine jobs that are already
    # running. shutdown(wait=False) is deferred until after the task grace below.
    try:
        pause = getattr(scheduler, "pause", None)
        if callable(pause):
            pause()
    except Exception as exc:
        logger.warning("scheduler pause: %s", _safe_error(exc))
    runner, _app_runner = _app_runner, None
    if runner is not None:
        try:
            left = _remaining(deadline)
            if left > 0:
                await _await_within(runner.cleanup(), left, "http cleanup")
            else:
                logger.warning("http cleanup skipped: shutdown budget exhausted")
        except Exception as exc:
            logger.warning("http cleanup: %s", _safe_error(exc))
    try:
        await _wait_for_tasks(deadline)
    except REAL_CANCELLED_ERROR:
        cancelled = True
    try:
        scheduler.shutdown(wait=False)
    except Exception as exc:
        logger.warning("scheduler shutdown: %s", _safe_error(exc))
    try:
        left = _remaining(deadline)
        if left > 0:
            await _await_within(bot.session.close(), left, "telegram close")
        else:
            logger.warning("telegram close skipped: shutdown budget exhausted")
    except REAL_CANCELLED_ERROR:
        cancelled = True
    except Exception as exc:
        logger.warning("telegram session close: %s", _safe_error(exc))
    pool, DB_POOL = DB_POOL, None
    if pool is not None:
        try:
            await _close_pool(pool, deadline)
        except REAL_CANCELLED_ERROR:
            cancelled = True
    if cancelled:
        raise REAL_CANCELLED_ERROR


async def main():
    global _shutting_down, _shutdown_deadline, _stop_event, _app_runner
    _shutting_down = False
    _shutdown_deadline = None
    _stop_event = asyncio.Event()
    try:
        validate_config()
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        try:
            loop = REAL_GET_RUNNING_LOOP()
            loop.add_signal_handler(signal.SIGTERM, _request_stop)
            loop.add_signal_handler(signal.SIGINT, _request_stop)
        except (NotImplementedError, RuntimeError, ValueError):
            for sig in (signal.SIGTERM, signal.SIGINT):
                try:
                    signal.signal(sig, _request_stop)
                except Exception:
                    pass

        await _startup_stage(init_db_with_retry())
        if _shutting_down:
            return
        await _startup_stage(restore_schedule_from_db())
        if _shutting_down:
            return

        try:
            await _startup_stage(bot.delete_my_commands())
        except _StartupStopped:
            raise
        except Exception:
            pass
        await _startup_stage(bot.set_my_commands(get_commands("ru", False)))
        if _shutting_down:
            return
        asyncio.create_task(update_rc_cache(reason="startup"))

        app = web.Application()
        setup_application(app, dp, bot=bot)
        app.router.add_post("/webhook", telegram_webhook)
        app.router.add_get("/", health)
        app.router.add_get("/healthz", healthz)
        app.router.add_get("/metrics", metrics)
        app.router.add_post("/refresh", refresh_endpoint)

        runner = web.AppRunner(app)
        await _startup_stage(runner.setup())
        _app_runner = runner
        site = web.TCPSite(runner, host="0.0.0.0", port=PORT)
        await _startup_stage(site.start())
        if _shutting_down:
            return

        if WEBHOOK_URL:
            await _startup_stage(bot.set_webhook(
                WEBHOOK_URL,
                secret_token=WEBHOOK_SECRET,
                drop_pending_updates=False,
            ))
        if _shutting_down:
            return

        scheduler.add_job(daily_update_job, "cron", hour=0, minute=25)
        if os.getenv("DISABLE_AUTO_DIGEST", "").lower() not in ("1", "true", "yes"):
            scheduler.add_job(weekly_cycle, "cron", day_of_week="tue",
                              hour=WEEKLY_PREPARE_HOUR, minute=WEEKLY_PREPARE_MINUTE)
        else:
            logger.warning("DISABLE_AUTO_DIGEST is set: weekly digest cron disabled")
        scheduler.add_job(cleanup_inactive, "cron", hour=3, minute=0)
        scheduler.add_job(cleanup_admin_actions, "cron", hour=3, minute=0)
        scheduler.add_job(reconcile, "interval", minutes=1, id="reconcile",
                          next_run_time=datetime.now(timezone.utc))
        if _shutting_down:
            return
        scheduler.start()
        asyncio.create_task(admin_action_worker())

        await _stop_event.wait()
    except _StartupStopped:
        pass
    except (Exception, REAL_CANCELLED_ERROR) as exc:
        if not isinstance(exc, REAL_CANCELLED_ERROR):
            logger.exception("startup failed: %s", exc)
        raise
    finally:
        _request_stop()
        await shutdown()


async def _drain_entry(loop, tasks, deadline):
    """Drain cancelled leftovers and async generators inside the deadline.

    Each wait is bounded by the remaining shared shutdown budget, so a task
    that suppresses CancelledError or an async generator that blocks cleanup
    cannot push process exit past the budget.
    """
    left = _remaining(deadline)
    if tasks and left > 0:
        try:
            await REAL_WAIT(tasks, timeout=left)
        except REAL_CANCELLED_ERROR:
            pass
    left = _remaining(deadline)
    if left > 0:
        try:
            await _await_within(loop.shutdown_asyncgens(), left, "shutdown_asyncgens")
        except (REAL_CANCELLED_ERROR, TimeoutError):
            pass


def _run_bounded(loop, awaitable, timeout, label):
    """Run an awaitable in ``loop`` with a hard bound, without wait_for().

    Called from the synchronous entry point. asyncio.wait() returns at the
    bound even when a cleanup coroutine suppresses CancelledError; wait_for()
    would await that coroutine's suppressed cancellation past the budget.
    """
    if timeout is None or timeout <= 0:
        return None
    task = loop.create_task(awaitable)
    try:
        _done, pending = loop.run_until_complete(REAL_WAIT({task}, timeout=timeout))
    except REAL_CANCELLED_ERROR:
        if not task.done():
            task.cancel()
            task.add_done_callback(_consume_task_result)
        return None
    if pending:
        task.cancel()
        task.add_done_callback(_consume_task_result)
        return None
    try:
        return task.result()
    except (Exception, REAL_CANCELLED_ERROR) as exc:
        logger.warning("%s failed: %s", label, _safe_error(exc))
        return None


def _run_entry():
    """Run _bot_main() and bound finalization at event-loop level.

    ``asyncio.run()`` finalizes by cancelling leftover tasks and gathering
    them without any deadline; a task that suppresses CancelledError would
    block process exit unboundedly (M-04). The entry point here cancels
    once and waits only for the remainder of the shared shutdown budget,
    then closes the loop so the process exits even if a task keeps
    suppressing cancellation. No unconditional forced process termination
    is used.
    """
    try:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            loop.run_until_complete(_bot_main())
        finally:
            tasks = [t for t in asyncio.all_tasks(loop) if not t.done()]
            if tasks:
                for task in tasks:
                    task.cancel()
            deadline = _shutdown_deadline if _shutdown_deadline is not None else time.monotonic() + SHUTDOWN_BUDGET_SECONDS
            left = _remaining(deadline)
            if left > 0:
                _run_bounded(loop, _drain_entry(loop, tasks, deadline), left, "entry drain")
            loop.close()
    finally:
        asyncio.set_event_loop(None)


if __name__ == "__main__":
    _run_entry()
