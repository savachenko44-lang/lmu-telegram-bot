import os
import json
import asyncio
import re
import copy
import hashlib
import hmac
import logging
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone, timedelta
from enum import Enum
from functools import wraps
from pathlib import Path
from zoneinfo import ZoneInfo

import asyncpg
import httpx
from bs4 import BeautifulSoup
from aiohttp import web
from aiogram import Bot, Dispatcher, types, F
from aiogram.types import InlineQueryResultArticle, InputTextMessageContent, BufferedInputFile
from aiogram.types import BotCommand, BotCommandScopeChat
from aiogram.types import InlineKeyboardMarkup, InlineKeyboardButton
from aiogram.filters import Command
from aiogram.webhook.aiohttp_server import SimpleRequestHandler, setup_application
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramEntityTooLarge,
    TelegramForbiddenError,
    TelegramMigrateToChat,
    TelegramNetworkError,
    TelegramRetryAfter,
    TelegramServerError,
)
from apscheduler.schedulers.asyncio import AsyncIOScheduler

logger = logging.getLogger("lmu_bot")

TOKEN = os.getenv("BOT_TOKEN")
WEBHOOK_URL = os.getenv("WEBHOOK_URL")
PORT = int(os.getenv("PORT", "10000"))
DATABASE_URL = os.getenv("DATABASE_URL")
ADMIN_CHAT_ID = os.getenv("ADMIN_CHAT_ID")
REFRESH_SECRET = os.getenv("REFRESH_SECRET")
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET")
_WEBHOOK_SECRET_RE = re.compile(r"^[A-Za-z0-9_-]{1,256}$")

if not TOKEN:
    raise SystemExit("BOT_TOKEN is not set")


def validate_config() -> None:
    if not WEBHOOK_URL or not WEBHOOK_SECRET:
        raise SystemExit("WEBHOOK_URL and WEBHOOK_SECRET are required")
    if WEBHOOK_SECRET and not _WEBHOOK_SECRET_RE.fullmatch(WEBHOOK_SECRET):
        raise SystemExit("WEBHOOK_SECRET must match ^[A-Za-z0-9_-]{1,256}$")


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
WEEKLY_WINDOW_HOURS = 6
WEEKLY_PREPARE_HOUR = 10
WEEKLY_PREPARE_MINUTE = 25
WEEK_CONTROL_HOUR = 10
WEEKLY_DIGEST_MINUTE = 30
UPDATE_MIN_INTERVAL_SECONDS = 3600

bot = Bot(token=TOKEN)
dp = Dispatcher()


@dp.update.outer_middleware()
async def dedup_middleware(handler, event, data):
    global _last_update_id
    update_id = getattr(event, "update_id", None)
    if update_id is not None:
        if update_id <= _last_update_id:
            return None
        _last_update_id = update_id
    return await handler(event, data)


_ACTIVITY_TTL_SECONDS = 3600
from collections import OrderedDict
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
_last_update_id = 0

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


def parse_duration_minutes(dur):
    """H5: длительность в минутах; 30 — безопасный fallback."""
    s = (str(dur) if dur else "").lower()
    s = s.replace("minutes", "min").replace("minute", "min")
    s = s.replace("hours", "h").replace("hour", "h")
    total, matched = 0, False
    m = re.search(r"(\d+)\s*h", s)
    if m:
        total += int(m.group(1)) * 60
        matched = True
    m = re.search(r"(\d+)\s*min", s)
    if m:
        total += int(m.group(1))
        matched = True
    return total if matched and total > 0 else 30


def load_events():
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
async def init_db():
    global DB_POOL
    DB_POOL = await asyncpg.create_pool(DATABASE_URL, min_size=1, max_size=5, statement_cache_size=0)
    async with DB_POOL.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS subscribers (
                chat_id BIGINT PRIMARY KEY,
                notify_24h INTEGER DEFAULT 1,
                notify_1h INTEGER DEFAULT 1,
                notify_start INTEGER DEFAULT 1,
                daily INTEGER DEFAULT 1,
                tz TEXT DEFAULT 'UTC',
                offset_minutes INTEGER DEFAULT 0,
                lang TEXT DEFAULT 'ru'
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS sent (
                event_id TEXT,
                chat_id BIGINT,
                kind TEXT,
                PRIMARY KEY (event_id, chat_id, kind)
            )
        """)
        # migration
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                chat_id BIGINT PRIMARY KEY,
                first_seen TIMESTAMPTZ DEFAULT NOW(),
                last_seen TIMESTAMPTZ DEFAULT NOW()
            )
        """)
        await conn.execute("ALTER TABLE users ADD COLUMN IF NOT EXISTS last_seen TIMESTAMPTZ DEFAULT NOW()")
        await conn.execute("ALTER TABLE subscribers ADD COLUMN IF NOT EXISTS lang TEXT DEFAULT 'ru'")
        await conn.execute("ALTER TABLE subscribers ADD COLUMN IF NOT EXISTS feedback_mode INTEGER DEFAULT 0")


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


async def fetch_racecontrol_events():
    last_err = None
    for attempt in range(3):
        try:
            async with httpx.AsyncClient(timeout=60, follow_redirects=True) as client:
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
        except (ScheduleParseError, ScheduleValidationError):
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
        "badges_seen": 0,
        "badges_parsed": 0,
        "badges_failed": 0,
        "duplicate_badges": 0,
    }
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

        marquee = card.find("div", class_="marquee-content")
        badges = marquee.find_all("span", class_="badge") if marquee else []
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


def _validate_events(events, now):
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
        delta = dt - now
        if not (-timedelta(days=DAILY_HORIZON_PAST_DAYS) <= delta
                <= timedelta(days=DAILY_HORIZON_FUTURE_DAYS)):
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


async def _perform_update(force, reason):
    global _last_rc_attempt, _last_rc_success, _last_rc_update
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
    try:
        parsed = await fetch_racecontrol_events()
        diagnostics = parsed.diagnostics
        ok, err = _validate_events(parsed.events, started)
        if not ok:
            raise ScheduleValidationError(err)
        snapshot = copy.deepcopy(parsed.events)
        composition_signature, times_signature = compute_signatures(snapshot)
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
        outcome = UpdateOutcome.SUCCESS
        _last_rc_success = result
        _last_rc_update = finished
        capture_state = maybe_capture_week_control(result)
        if capture_state == "error":
            logger.error("week control signature was not saved for the target cycle")
    except ScheduleParseError as exc:
        outcome, error = UpdateOutcome.FAILED_PARSE, _safe_error(exc)
    except ScheduleValidationError as exc:
        outcome, error = UpdateOutcome.FAILED_VALIDATION, _safe_error(exc)
    except ScheduleWriteError as exc:
        outcome, error = UpdateOutcome.FAILED_WRITE, _safe_error(exc)
    except asyncio.CancelledError:
        cancelled = True
        raise
    except Exception as exc:
        outcome, error = UpdateOutcome.FAILED_FETCH, _safe_error(exc)
    finally:
        if result is None and not cancelled:
            result = UpdateResult(reason, outcome.value, 0, started,
                                  datetime.now(timezone.utc), error=error)
        if result is not None:
            _last_rc_attempt = result
    return result


async def update_rc_cache(*, force=False, reason="manual"):
    """Единая точка обновления: coalescing без параллельных загрузок."""
    global _inflight_task
    if _inflight_task is None or _inflight_task.done():
        task = asyncio.create_task(_perform_update(force=force, reason=reason))

        def _clear(done):
            global _inflight_task
            if _inflight_task is done:
                _inflight_task = None
            if not done.cancelled() and done.exception() is not None:
                logger.error("update task failed: %s", _safe_error(done.exception()))

        task.add_done_callback(_clear)
        _inflight_task = task
    return await asyncio.shield(_inflight_task)


def verify_week_confirmation(result, now=None):
    """Gate: проверяет время, подпись, состав и актуальные старты без доверия флагам."""
    if result is None or not getattr(result, "ok", False):
        return False
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        return False
    tue = racing_week_start(now)
    key = tue.date().isoformat()
    if key in _blocked_control_weeks:
        return False
    confirm_at = tue + timedelta(hours=WEEKLY_PREPARE_HOUR, minutes=WEEKLY_PREPARE_MINUTE)
    window_end = tue + timedelta(
        hours=WEEKLY_PREPARE_HOUR + WEEKLY_WINDOW_HOURS,
        minutes=WEEKLY_PREPARE_MINUTE,
    )
    if not (confirm_at <= now <= window_end):
        return False
    started = result.started_at
    finished = result.finished_at
    if started is None or finished is None or started.tzinfo is None or finished.tzinfo is None:
        return False
    if not (confirm_at <= started <= window_end):
        return False
    if not (started <= finished <= window_end):
        return False
    if finished > now:  # результат не может быть из будущего относительно текущего времени
        return False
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
    if not (tue - timedelta(days=7) <= captured <= tue + timedelta(hours=WEEK_CONTROL_HOUR)):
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


async def alert_admin(text):
    if not ADMIN_CHAT_ID:
        return
    try:
        await bot.send_message(int(ADMIN_CHAT_ID), text)
    except Exception as exc:
        logger.warning("admin alert delivery failed: %s", _safe_error(exc))


@guard_job("daily_update")
async def daily_update_job(attempt=1):
    global _daily_alerted_day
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
        scheduler.add_job(weekly_cycle, "date", run_date=run_date,
                          kwargs={"attempt": attempt + 1})
    else:
        await _weekly_final_alert(now)


async def _weekly_final_alert(now):
    global _weekly_alerted_week
    key = week_key(now)
    if _weekly_alerted_week != key:
        _weekly_alerted_week = key
        await alert_admin(
            "⛔ Окно повторных попыток завершилось; рассылка пропущена. "
            "Подтверждение обновления недели не получено."
        )


@guard_job("weekly_cycle")
async def weekly_cycle(attempt=1):
    now = datetime.now(timezone.utc)
    tue = racing_week_start(now)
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

    # Время пересчитывается после завершения асинхронной загрузки.
    now = datetime.now(timezone.utc)
    if now >= window_end:
        await _weekly_final_alert(now)
        return

    if not verify_week_confirmation(result, now):
        run_date = now + timedelta(minutes=WEEKLY_RETRY_MINUTES)
        if run_date <= window_end:
            scheduler.add_job(weekly_cycle, "date", run_date=run_date,
                              kwargs={"attempt": attempt + 1})
        else:
            await _weekly_final_alert(now)
        return

    send_at = max(now, tue + timedelta(hours=WEEKLY_PREPARE_HOUR, minutes=WEEKLY_DIGEST_MINUTE))
    if send_at > now:
        if send_at <= window_end:
            scheduler.add_job(weekly_digest, "date", run_date=send_at,
                              kwargs={"result": result, "attempt": attempt})
        return
    await weekly_digest(result, attempt=attempt)


# ---------- Handlers ----------
@dp.message(Command("start"))
async def cmd_start(msg: types.Message):
    lang = await get_lang(msg.chat.id)
    sub_status = "✅ " + ("Вы подписаны на рассылку" if lang == "ru" else "Ви підписані на розсилку" if lang == "uk" else "You are subscribed")
    if not await is_subscribed(msg.chat.id):
        sub_status = "❌ " + ("Вы не подписаны. /subscribe" if lang == "ru" else "Ви не підписані. /subscribe" if lang == "uk" else "Not subscribed. /subscribe")
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🏁 " + ("Ближайшие" if lang == "ru" else "Найближчі" if lang == "uk" else "Nearest"), callback_data="menu:next")],
        [InlineKeyboardButton(text="📅 " + ("Расписание Daily" if lang == "ru" else "Розклад Daily" if lang == "uk" else "Schedule Daily"), callback_data="menu:schedule")],
        [InlineKeyboardButton(text=("✅ Подписаться" if lang == "ru" else "✅ Підписатися" if lang == "uk" else "✅ Subscribe") if not await is_subscribed(msg.chat.id) else ("❌ Отписаться" if lang == "ru" else "❌ Відписатися" if lang == "uk" else "❌ Unsubscribe"), callback_data="menu:sub" if not await is_subscribed(msg.chat.id) else "menu:unsub")],
        [InlineKeyboardButton(text="⚙️ " + ("Настройки" if lang == "ru" else "Налаштування" if lang == "uk" else "Settings"), callback_data="menu:settings")],
        [InlineKeyboardButton(text="💡 " + ("Обратная связь" if lang == "ru" else "Зворотний зв'язок" if lang == "uk" else "Feedback"), callback_data="menu:feedback")],
    ])
    if ADMIN_CHAT_ID and str(msg.chat.id) == str(ADMIN_CHAT_ID):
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
async def cb_menu_sub(callback: types.CallbackQuery):
    await callback.answer()
    await cmd_subscribe(callback.message)


@dp.callback_query(F.data == "menu:unsub")
async def cb_menu_unsub(callback: types.CallbackQuery):
    await callback.answer()
    await cmd_unsubscribe(callback.message)


@dp.callback_query(F.data == "menu:settings")
async def cb_menu_settings(callback: types.CallbackQuery):
    await callback.answer()
    lang = await get_lang(callback.from_user.id)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🕐 " + ("Часовой пояс" if lang == "ru" else "Часовий пояс" if lang == "uk" else "Timezone"), callback_data="settings:tz")],
        [InlineKeyboardButton(text="🌐 " + ("Язык" if lang == "ru" else "Мова" if lang == "uk" else "Language"), callback_data="settings:lang")],
    ])
    await callback.message.answer("⚙️ " + ("Настройки" if lang == "ru" else "Налаштування" if lang == "uk" else "Settings"), reply_markup=kb)


@dp.callback_query(F.data == "settings:tz")
async def cb_settings_tz(callback: types.CallbackQuery):
    await callback.answer()
    lang = await get_lang(callback.from_user.id)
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
    lang = await get_lang(callback.from_user.id)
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
    await callback.answer()
    await cmd_admin(callback.message)


@dp.callback_query(F.data == "menu:feedback")
async def cb_menu_feedback(callback: types.CallbackQuery):
    await callback.answer()
    lang = await get_lang(callback.from_user.id)
    await set_feedback_mode(callback.from_user.id, True)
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
    lang = await get_lang(callback.from_user.id)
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
        durations[key] = e.get("duration", "")
    order = ["Beginner", "Intermediate", "Advanced"]
    medals = {"Beginner": "🥉", "Intermediate": "🥈", "Advanced": "🥇"}
    lines = [tr("schedule", lang)]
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
            dur_str = f" ({format_duration(durations.get((title, track), ''))})" if durations.get((title, track)) else ""
            lines.append(f"• {title} — {track}{dur_str}")
            if future_times:
                lines.append(f"⏰ {', '.join(times_sorted)} ({label})")
            if idx < len(races) - 1:
                lines.append("")
        lines.append("")
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📤 " + ("Поделиться" if lang == "ru" else "Поділитися" if lang == "uk" else "Share"), switch_inline_query="")],
        [InlineKeyboardButton(text="🔄 " + ("Обновить" if lang == "ru" else "Оновити" if lang == "uk" else "Refresh"), callback_data="schedule:refresh")],
    ])
    await msg.answer("\n".join(lines), reply_markup=kb)


@dp.message(Command("export"))
async def cmd_export(msg: types.Message):
    now = datetime.now(timezone.utc)
    lines = [
        "BEGIN:VCALENDAR",
        "VERSION:2.0",
        "PRODID:-//LMU Bot//EN",
        "CALSCALE:GREGORIAN",
    ]
    for e in load_events():
        dt = parse_dt(e["start_utc"])
        if dt <= now:
            continue
        dur_str = e.get("duration", "")
        mins = parse_duration_minutes(dur_str)
        end = dt + timedelta(minutes=mins)
        lines.append("BEGIN:VEVENT")
        lines.append(f"UID:{e['id']}@lmu-bot")
        lines.append(f"DTSTAMP:{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}")
        lines.append(f"DTSTART:{dt.strftime('%Y%m%dT%H%M%SZ')}")
        lines.append(f"DTEND:{end.strftime('%Y%m%dT%H%M%SZ')}")
        lines.append(f"SUMMARY:{e['title']} - {e['track']}")
        lines.append(f"DESCRIPTION:Class: {e['class']}\\nDuration: {dur_str}")
        lines.append("STATUS:CONFIRMED")
        lines.append("END:VEVENT")
    lines.append("END:VCALENDAR")
    content = "\n".join(lines)
    file = BufferedInputFile(content.encode("utf-8"), filename="lmu_schedule.ics")
    await msg.answer_document(
        file,
        caption="📅 Расписание гонок LMU (.ics)\n\nСкачайте файл и импортируйте в Google/Apple Calendar."
    )


@dp.callback_query(F.data == "schedule:refresh")
async def cb_schedule_refresh(callback: types.CallbackQuery):
    await callback.answer()
    await cmd_schedule(callback.message)


@dp.callback_query(F.data == "next:refresh")
async def cb_next_refresh(callback: types.CallbackQuery):
    await callback.answer()
    await cmd_next(callback.message)


@dp.message(Command("subscribe"))
async def cmd_subscribe(msg: types.Message):
    try:
        await subscribe(msg.chat.id)
        lang = await get_lang(msg.chat.id)
        await msg.answer(tr("subscribed", lang))
    except Exception as ex:
        await msg.answer(f"❌ Ошибка подписки: {ex}")


@dp.message(Command("unsubscribe"))
async def cmd_unsubscribe(msg: types.Message):
    await unsubscribe(msg.chat.id)
    await msg.answer("❌ Вы отписаны от уведомлений.")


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
    is_admin = bool(ADMIN_CHAT_ID) and str(callback.from_user.id) == str(ADMIN_CHAT_ID)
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
    if ADMIN_CHAT_ID and str(msg.chat.id) != str(ADMIN_CHAT_ID):
        return
    lang = await get_lang(msg.chat.id)
    await msg.answer("🔄 " + ("Обновляю расписание..." if lang == "ru" else "Updating schedule..."))
    result = await update_rc_cache(force=True, reason="admin")
    if result.ok:
        await msg.answer(tr("refresh_ok", lang, n=result.count))
    else:
        await msg.answer(tr("refresh_fail", lang))


def _stats_text(lang):
    attempt = _last_rc_attempt
    success = _last_rc_success
    def _fmt(res):
        if res is None:
            return "—"
        local = res.finished_at.strftime("%d.%m.%Y %H:%M UTC")
        return f"{local} | {res.reason} | {res.outcome} | {res.count}" + (f" | {res.error}" if res.error else "")
    if lang == "ru":
        return (
            f"🕒 Последняя попытка: {_fmt(attempt)}\n"
            f"✅ Последнее успешное обновление: {_fmt(success)}"
        )
    return (
        f"🕒 Last attempt: {_fmt(attempt)}\n"
        f"✅ Last successful update: {_fmt(success)}"
    )


@dp.message(Command("health"))
async def cmd_health(msg: types.Message):
    if not ADMIN_CHAT_ID or str(msg.chat.id) != str(ADMIN_CHAT_ID):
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
    if lang == "ru":
        text = (
            "Проверка LMU Schedule Bot\n\n"
            f"{tg_ok} Telegram API: работает\n"
            f"{db_ok} Supabase / PostgreSQL: работает\n\n"
            f"👥 Пользователей: {users}\n"
            f"📨 Подписчиков: {subs}\n"
            f"✅ Расписание: {events} событий\n" + _stats_text(lang)
        )
    else:
        text = (
            "LMU Schedule Bot health check\n\n"
            f"{tg_ok} Telegram API: ok\n"
            f"{db_ok} Supabase / PostgreSQL: ok\n\n"
            f"👥 Users: {users}\n"
            f"📨 Subscribers: {subs}\n"
            f"✅ Schedule: {events} events\n" + _stats_text(lang)
        )
    await msg.answer(text)


@dp.message(Command("admin"))
async def cmd_admin(msg: types.Message):
    if not ADMIN_CHAT_ID or str(msg.chat.id) != str(ADMIN_CHAT_ID):
        return
    lang = await get_lang(msg.chat.id)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="🔄 Обновить расписание" if lang == "ru" else "🔄 Refresh schedule", callback_data="admin:refresh")],
        [InlineKeyboardButton(text="📊 Проверка бота" if lang == "ru" else "📊 Health check", callback_data="admin:health")],
        [InlineKeyboardButton(text="📢 Рассылка" if lang == "ru" else "📢 Broadcast", callback_data="admin:broadcast")],
    ])
    await msg.answer("Админ-панель:" if lang == "ru" else "Admin panel:", reply_markup=kb)


@dp.callback_query(F.data == "admin:refresh")
async def cb_admin_refresh(callback: types.CallbackQuery):
    if not ADMIN_CHAT_ID or str(callback.from_user.id) != str(ADMIN_CHAT_ID):
        return
    lang = await get_lang(callback.from_user.id)
    await callback.message.edit_text("🔄 " + ("Обновляю..." if lang == "ru" else "Updating..."))
    result = await update_rc_cache(force=True, reason="admin")
    text = tr("refresh_ok", lang, n=result.count) if result.ok else tr("refresh_fail", lang)
    await callback.message.edit_text(text)
    await callback.answer()


@dp.callback_query(F.data == "admin:broadcast")
async def cb_admin_broadcast(callback: types.CallbackQuery):
    if not ADMIN_CHAT_ID or str(callback.from_user.id) != str(ADMIN_CHAT_ID):
        return
    lang = await get_lang(callback.from_user.id)
    await callback.message.edit_text(
        "📢 Введите команду:\n/broadcast <текст сообщения>"
        if lang == "ru" else
        "📢 Enter command:\n/broadcast <message text>"
    )
    await callback.answer()


@dp.callback_query(F.data == "admin:health")
async def cb_admin_health(callback: types.CallbackQuery):
    if not ADMIN_CHAT_ID or str(callback.from_user.id) != str(ADMIN_CHAT_ID):
        return
    lang = await get_lang(callback.from_user.id)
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
    if lang == "ru":
        text = (
            "Проверка LMU Schedule Bot\n\n"
            f"{tg_ok} Telegram API: работает\n"
            f"{db_ok} Supabase / PostgreSQL: работает\n\n"
            f"👥 Пользователей: {users}\n"
            f"📨 Подписчиков: {subs}\n"
            f"✅ Расписание: {events} событий\n" + _stats_text(lang)
        )
    else:
        text = (
            "LMU Schedule Bot health check\n\n"
            f"{tg_ok} Telegram API: ok\n"
            f"{db_ok} Supabase / PostgreSQL: ok\n\n"
            f"👥 Users: {users}\n"
            f"📨 Subscribers: {subs}\n"
            f"✅ Schedule: {events} events\n" + _stats_text(lang)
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
            id=e["id"],
            title=e["title"],
            description=f"{e['track']} | {e['class']} | {e['start_utc']}",
            input_message_content=InputTextMessageContent(message_text=text),
        ))
    await inline_query.answer(results[:50], cache_time=300)


@dp.message(Command("broadcast"))
async def cmd_broadcast(msg: types.Message):
    if not ADMIN_CHAT_ID or str(msg.chat.id) != str(ADMIN_CHAT_ID):
        return
    args = (msg.text or "").split(maxsplit=1)
    if len(args) < 2:
        await msg.answer("Использование: /broadcast <текст>")
        return
    text = args[1]
    await msg.answer("🔄 Начинаю рассылку...")
    subs = await all_subscribers(only_daily=True)
    count = 0
    failed = 0
    consecutive_failures = 0
    for row in subs:
        chat_id = row[0]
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
    await msg.answer(f"✅ Отправлено: {count}; ошибок: {failed}; не обработано: {unprocessed}")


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


async def weekly_digest(result, attempt=1):
    """Единственный безопасный путь рассылки; повтор до отправки через общий цикл."""
    global _weekly_dispatch_week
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
                for dt, e in events[:40]:
                    local = dt.astimezone(tz)
                    lines.append(f"• {local.strftime('%d.%m %H:%M')} ({label}) — {e['title']} ({e['track']}) [{e['class']}]")
                text = "\n".join(lines)
                result_send = await safe_send(chat_id, text)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.warning("digest failed for chat %s", chat_id)
                result_send = SendResult.LOCAL

            if result_send is SendResult.FLOOD_STOP:
                logger.warning("digest flood stop; unprocessed=%d", len(active) - index - 1)
                break
            if result_send is not SendResult.SYSTEM:
                consecutive_failures = 0
            else:
                consecutive_failures += 1
                if consecutive_failures >= 10:
                    logger.error("digest aborted; unprocessed=%d", len(active) - index - 1)
                    break
            await asyncio.sleep(0.05)


# ---------- Web ----------
async def health(request):
    return web.Response(text="ok")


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
        return web.json_response({"updated": result.count})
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
        "composition_signature": result.composition_signature,
        "times_signature": result.times_signature,
    }


async def metrics(request):
    data = {
        "last_update": _last_rc_update.isoformat() if _last_rc_update else None,
        "events": len(load_events()),
        "last_attempt": _result_payload(_last_rc_attempt),
        "last_success": _result_payload(_last_rc_success),
    }
    return web.json_response(data)


async def main():
    validate_config()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    await init_db()
    try:
        await bot.delete_my_commands()
    except Exception:
        pass
    await bot.set_my_commands(get_commands("ru", False))
    asyncio.create_task(update_rc_cache(reason="startup"))

    app = web.Application()
    SimpleRequestHandler(
        dispatcher=dp,
        bot=bot,
        secret_token=WEBHOOK_SECRET,
    ).register(app, path="/webhook")
    setup_application(app, dp, bot=bot)
    app.router.add_get("/", health)
    app.router.add_get("/metrics", metrics)
    app.router.add_post("/refresh", refresh_endpoint)

    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host="0.0.0.0", port=PORT)
    await site.start()

    if WEBHOOK_URL:
        await bot.set_webhook(
            WEBHOOK_URL,
            secret_token=WEBHOOK_SECRET,
            drop_pending_updates=False,
        )

    scheduler.add_job(daily_update_job, "cron", hour=0, minute=25)
    scheduler.add_job(weekly_cycle, "cron", day_of_week="tue",
                      hour=WEEKLY_PREPARE_HOUR, minute=WEEKLY_PREPARE_MINUTE)
    scheduler.add_job(cleanup_inactive, "cron", hour=3, minute=0)
    scheduler.start()

    await asyncio.Event().wait()


if __name__ == "__main__":
    asyncio.run(main())
