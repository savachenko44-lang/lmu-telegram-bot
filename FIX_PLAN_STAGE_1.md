# FIX_PLAN_STAGE_1 — LMU Schedule Bot

> **Адресат:** модель HY4 (исполнитель).
> **Источник:** технический аудит `bot.py` (репозиторий LMU Schedule Bot, коммит `002a342`).
> **Язык реализации:** Python 3.11, aiogram 3.13.1, aiohttp 3.10.5, asyncpg 0.29.0.
> **Статус:** редакция 2 после ревью ChatGPT; план к локальному исполнению, не разрешение на деплой. Исходный код на момент составления плана **не изменялся**.

---

## 0. Как пользоваться этим документом

Документ самодостаточен: в нём есть текущая логика (с номерами строк), предлагаемая логика с готовыми фрагментами кода, порядок изменений, риски, тесты и критерии приёмки. Номера строк соответствуют коммиту `002a342`; после правок они могут смещаться — ориентируйтесь на имена функций и приведённые фрагменты.

Перед началом сверить `git rev-parse --show-toplevel`, `git rev-parse --short HEAD`, `git status --short`. Если HEAD отличается от `002a342`, остановиться и сообщить расхождения; не переключать ветки с чужими изменениями. Работать в согласованной локальной копии, предпочтительно в отдельной ветке `fix/security-stage-1`. Не коммитить, не пушить, не деплоить.

Все шесть исправлений этапа выполняются в одном файле `bot.py` (плюс новый каталог `tests/`). Миграций БД и изменений `requirements.txt` **нет**.

---

## 1. Границы этапа

### 1.1. Что входит в этап

| ID | Название | Область |
|---|---|---|
| **C1** | Защита Telegram Webhook секретным токеном | `bot.py` (конфиг, `main`) |
| **H1** | Не отписывать пользователей при временных ошибках Telegram | `bot.py` (`safe_send`, `weekly_digest`) |
| **H2** | Валидация часовых поясов + изоляция ошибок получателей | `bot.py` (`parse_offset`, `get_tzinfo`, `tz_label`, `cmd_tz`, `cb_tz`, `weekly_digest`) |
| **H4** | Не рассылать отписавшимся (`daily=0`) | `bot.py` (`all_subscribers`, `cmd_broadcast`) |
| **M6** | Учёт активности; не удалять подписчиков за неактивность | `bot.py` (`cleanup_inactive`, новый middleware, `track_user`) |
| **M8** | Защита HTTP-эндпоинта `/refresh` | `bot.py` (`refresh_endpoint`, регистрация маршрута) |

### 1.2. Что категорически запрещено менять

- Источник расписания: `RC_URL`, `fetch_racecontrol_events`, `parse_rc_html`, формат кэша `data/rc_schedule.json`, fallback `data/schedule.json`.
- График обновлений: cron-выражения `00:05`, вторник `10:15`, вторник `10:30`, ежедневно `03:00`.
- Архитектуру: webhook + aiohttp + APScheduler in-process; схему БД (новые колонки/таблицы не добавляются).
- `requirements.txt` (новые зависимости не добавляются).
- Существующие пользовательские данные: никаких массовых `UPDATE`/`DELETE` подписчиков, никаких миграций, переписывающих `tz`/`offset_minutes`. Единственные допустимые записи — `users.last_seen` (M6) и `subscribers.daily=0` при постоянной недоступности чата (H1, как и раньше).
- Секреты не коммитятся в репозиторий и не печатаются в логи.

### 1.3. Базовая карта файлов

| Файл | Роль |
|---|---|
| `bot.py` | Весь бот: конфиг, БД, парсер, хендлеры, рассылка, HTTP-сервер |
| `data/schedule.json` | Резервное расписание (не трогать) |
| `Dockerfile` | `python:3.11-slim`, `CMD python bot.py` (не трогать) |
| `requirements.txt` | Пины зависимостей (не трогать) |
| `README.md` | Инструкции (не трогать в этом этапе) |
| `tests/` | **Новый** каталог с тестами на stdlib `unittest` |

---

## 2. Сводная карта изменений

| ID | Функция/место | Тип изменения | Строк (оценка) |
|---|---|---|---|
| C1 | конфиг (после `bot.py:26`), `main()` `1277-1310` | новые константы, валидация, 2 аргумента | ~20 |
| H1 | `safe_send` `1209-1213`, `weekly_digest` `1238-1253` | переписать функцию, добавить счётчик | ~45 |
| H2 | `parse_offset` `285-293`, `get_tzinfo` `296-302`, `tz_label` `305-313`, `cmd_tz` `676-683`, `cb_tz` `711-712`, `weekly_digest` `1238-1253` | валидация + fallback + форматирование + `try/except` | ~35 |
| H4 | `all_subscribers` `222-227`, `cmd_broadcast` `1180` | параметр `only_daily` + вызов | ~8 |
| M6 | `cleanup_inactive` `339-347`, новый middleware после `44`, `cmd_start` `528` | новый middleware + SQL | ~40 |
| M8 | `refresh_endpoint` `1261-1266`, маршрут `1294` | POST + header + `compare_digest` + rate limit | ~25 |

Порядок реализации: **C1 → H1 → H2 → H4 → M6 → M8**. Обоснование: C1 меняет запуск и должна попасть в тот же деплой; H1 добавляет общий `logger` и классификацию ошибок Telegram, которыми пользуются H2/H4/M6; M8 делается последним, потому что требует одновременного обновления внешнего cron.

### 2.1. Общие предпосылки (добавить до первой правки)

Независимо от порядка, в начало `bot.py` (после существующих импортов, до `TOKEN = ...`) добавляются:

```python
import hmac
import logging
import time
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

logger = logging.getLogger("lmu_bot")
```

Требования:

- `logger` создаётся один раз; повторно в других разделах его не объявлять.
- Глобальную настройку `logging.basicConfig` в этом этапе не добавлять (вне scope); достаточно, что сообщения идут через стандартный root-логгер uvicorn/aiohttp.
- Если правки выполняются не в указанном порядке, блок импортов и `logger` всё равно добавляются **первыми**, иначе `NameError` в H2/H4/M6/M8.
- `import re`, `asyncio`, `json`, `os` уже есть в файле — дублировать не нужно.

---

## 3. Предварительные проверки (baseline)

Исполнитель выполняет только локальные проверки 1–2. Пункты 3–4 и резервная копия ниже — исключительно ручные действия владельца перед деплоем; исполнитель не получает production-секреты и не подключается к рабочим сервисам.

```bash
# 1. Текущий коммит и чистота дерева
git rev-parse HEAD
git status --short

# 2. Синтаксис
python -m py_compile bot.py

# 3. Текущее состояние вебхука (не печатать токен в общий лог)
curl -s "https://api.telegram.org/bot${BOT_TOKEN}/getWebhookInfo"

# 4. Снимок подписчиков ДО изменений (для сверки после H1/H4/M6)
psql "$DATABASE_URL" -c "SELECT COUNT(*) AS total, COUNT(*) FILTER (WHERE daily=1) AS active FROM subscribers;"
psql "$DATABASE_URL" -c "SELECT COUNT(*) FROM users;"
```

Рекомендуется также выгрузить `chat_id,daily` в защищённый файл (не в репозиторий) — это единственная страховка для точечного восстановления флага `daily` в случае сбоя H1:

```bash
psql "$DATABASE_URL" -c "\copy (SELECT chat_id, daily FROM subscribers) TO 'subscribers_backup.csv' CSV HEADER"
```

---

## 4. C1 — защита Telegram Webhook

### 4.1. Текущая логика

`bot.py:21-33`:

```python
TOKEN = os.getenv("BOT_TOKEN")
WEBHOOK_URL = os.getenv("WEBHOOK_URL")
...
bot = Bot(token=TOKEN)
```

`bot.py:1290` и `1301-1302`:

```python
SimpleRequestHandler(dispatcher=dp, bot=bot).register(app, path="/webhook")
...
if WEBHOOK_URL:
    await bot.set_webhook(WEBHOOK_URL)
```

Секрет не передаётся ни в `set_webhook`, ни в обработчик. `SimpleRequestHandler` в этом случае `verify_secret()` возвращает `True` для любого запроса (проверено по исходникам aiogram v3.13.1: `if self.secret_token: ... return True`). Любой POST на `/webhook` с корректным JSON обрабатывается как настоящий апдейт, включая подделку `message.chat.id = ADMIN_CHAT_ID`.

### 4.2. Предлагаемая логика

1. Новая переменная окружения `WEBHOOK_SECRET` (обязательна для запуска HTTP-сервиса вместе с `WEBHOOK_URL`).
2. Валидация формата: Telegram допускает `A-Z`, `a-z`, `0-9`, `_`, `-`, длина 1–256.
3. Передать секрет в `SimpleRequestHandler(..., secret_token=WEBHOOK_SECRET)` — aiogram сам сравнит заголовок `X-Telegram-Bot-Api-Secret-Token` через `secrets.compare_digest` и вернёт `401 Unauthorized` при несовпадении.
4. Передать секрет в `bot.set_webhook(WEBHOOK_URL, secret_token=WEBHOOK_SECRET)`.
5. Fail-fast: при отсутствии URL или секрета либо с недопустимым секретом — завершить процесс с понятным сообщением (до `init_db`, чтобы не плодить подключения).

Готовый фрагмент (после `bot.py:26`):

```python
WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET")
_WEBHOOK_SECRET_RE = re.compile(r"^[A-Za-z0-9_-]{1,256}$")

if not TOKEN:
    raise SystemExit("BOT_TOKEN is not set")

def validate_config() -> None:
    if not WEBHOOK_URL or not WEBHOOK_SECRET:
        raise SystemExit("WEBHOOK_URL and WEBHOOK_SECRET are required")
    if WEBHOOK_SECRET and not _WEBHOOK_SECRET_RE.fullmatch(WEBHOOK_SECRET):
        raise SystemExit("WEBHOOK_SECRET must match ^[A-Za-z0-9_-]{1,256}$")
```

В `main()` первой строкой:

```python
async def main():
    validate_config()
    ...
```

Замена в `main()`:

```python
SimpleRequestHandler(
    dispatcher=dp,
    bot=bot,
    secret_token=WEBHOOK_SECRET,
).register(app, path="/webhook")
...
if WEBHOOK_URL:
    await bot.set_webhook(
        WEBHOOK_URL,
        secret_token=WEBHOOK_SECRET,
        drop_pending_updates=False,
    )
```

> `SimpleRequestHandler.register()` в aiogram 3.13.1 регистрирует только `POST` (`add_route("POST", ...)`), поэтому GET на `/webhook` уже возвращает `405` — дополнительных маршрутов не требуется.

### 4.3. Последовательность изменений

1. Добавить `WEBHOOK_SECRET` и `_WEBHOOK_SECRET_RE` в блок конфигурации.
2. Добавить проверку `TOKEN` **до** `bot = Bot(token=TOKEN)` (иначе aiogram бросит `TokenValidationError` при импорте).
3. Добавить `validate_config()` и вызвать её в начале `main()`.
4. Передать `secret_token` в `SimpleRequestHandler`.
5. Передать `secret_token` в `set_webhook`.
6. Сгенерировать секрет: `python -c "import secrets; print(secrets.token_urlsafe(32))"`.
7. Добавить секрет в Render **до** деплоя кода (см. §12).

### 4.4. Риски и побочные эффекты

- **Crash loop при забытой переменной.** Митигация: сначала добавить env в Render, затем деплоить; локальные тесты импортируют модуль с фиктивными значениями, не запускают production main.
- **Кратковременные 401 в логах при ротации секрета.** Ожидаемо: Telegram доставит несколько запросов со старым заголовком; после `set_webhook` пойдут с новым.
- **Секрет в логах.** Не логировать `WEBHOOK_SECRET`; не выводить заголовки запросов.
- **Несовместимость с ручными тестами.** Любой внешний POST на `/webhook` без заголовка теперь получит 401 — это ожидаемое поведение, а не регрессия.

### 4.5. Регрессионные тесты

| Тест | Действие | Ожидание |
|---|---|---|
| C1-T1 | `SimpleRequestHandler(...).verify_secret("s", bot)` при `secret_token="s"` | `True` |
| C1-T2 | `verify_secret("x", bot)` | `SendResult.SYSTEM` |
| C1-T3 | `validate_config()` при `WEBHOOK_URL` задан, `WEBHOOK_SECRET=None` | `SystemExit` |
| C1-T4 | `validate_config()` при секрете `"bad secret!"` | `SystemExit` |
| C1-T5 | `POST /webhook` без заголовка (staging) | `401` |
| C1-T6 | `POST /webhook` с неверным заголовком (staging) | `401` |
| C1-T7 | Реальное сообщение боту (staging) | обрабатывается, ответ приходит |

### 4.6. Критерии успеха

- В Render задан `WEBHOOK_SECRET`, приложение стартует без `SystemExit`.
- `getWebhookInfo` не содержит `last_error_message`, `pending_update_count` не растёт.
- Поддельный POST без секрета → `401`; реальные апдейты обрабатываются.
- В логах и в репозитории нет значения секрета.

---

## 5. H1 — не терять подписчиков при временных ошибках Telegram

### 5.1. Текущая логика

`bot.py:1209-1213`:

```python
async def safe_send(chat_id, text):
    try:
        await bot.send_message(chat_id, text)
    except Exception:
        await unsubscribe(chat_id)
```

Любая ошибка — таймаут, `429 Too Many Requests`, `5xx`, `400 message is too long` — приводит к `unsubscribe()` (`UPDATE subscribers SET daily=0`). Единственный вызов — `weekly_digest` (`bot.py:1252`).

### 5.2. Предлагаемая логика

Классифицировать ошибки:

| Исключение aiogram 3.13.1 | HTTP | Действие |
|---|---|---|
| `TelegramRetryAfter` | 429 | `retry_after ≤ 30` и есть попытки → подождать и повторить; иначе остановить прогон, **не отписывать** |
| `TelegramForbiddenError` | 403 (blocked/kicked/deactivated) | отписать, **не повторять** |
| `TelegramBadRequest` | 400 | отписать только при постоянных причинах (`chat not found`, `user is deactivated`, `bot was blocked by the user`, только однозначно постоянные причины; ошибки идентификатора не считать основанием для отписки); иначе залогировать и пропустить |
| `TelegramEntityTooLarge` | 413 | залогировать, **не отписывать** (это ошибка сообщения, а не чата) |
| `TelegramMigrateToChat` | 409 | залогировать, **не отписывать** (требуется ручная миграция) |
| `TelegramNetworkError` | сеть | повтор с backoff, затем пропустить, **не отписывать** |
| `TelegramServerError` (5xx) | — | повтор с backoff, затем пропустить, **не отписывать** |
| Прочие `TelegramAPIError` | — | локальный/неклассифицированный сбой, не отписывать, не учитывать в breaker |

> Порядок `except` критичен: в aiogram 3.13.1 `TelegramEntityTooLarge` наследуется от `TelegramNetworkError`, а `TelegramRetryAfter`/`TelegramForbiddenError`/`TelegramBadRequest` — от `TelegramAPIError`. Проверено по исходникам тега `v3.13.1`.

Импорты:

```python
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
```

Логгер (минимально, без настройки глобального logging):

```python
import logging
logger = logging.getLogger("lmu_bot")
```

Новая реализация вместо `bot.py:1209-1213`:

```python
PERMANENT_SEND_ERRORS = (
    "chat not found",
    "user is deactivated",
    "bot was blocked by the user",

)

def _is_permanent_send_error(exc: TelegramBadRequest) -> bool:
    text = (exc.message or "").lower()
    return any(fragment in text for fragment in PERMANENT_SEND_ERRORS)

from enum import Enum

class SendResult(Enum):
    OK = "ok"
    LOCAL = "local"
    SYSTEM = "system"
    FLOOD_STOP = "flood_stop"

async def safe_send(chat_id: int, text: str, *, retries: int = 2) -> SendResult:
    """Возвращает тип результата доставки. Отписывает только при постоянной недоступности чата."""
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
```

Изменение в `weekly_digest` (цикл `bot.py:1238-1253`): обернуть каждого получателя, считать последовательные сбои и останавливать прогон, чтобы при массовом сбое сети не растягивать рассылку на часы:

```python
    consecutive_failures = 0
    active = [row for row in subs if row[4]]
    for index, (chat_id, n24, n1, ns, daily, tz_name, off, lang) in enumerate(active):
        try:
            tz, label = resolve_timezone(tz_name or "UTC", off)
            lang = lang or "ru"
            if not events:
                text = tr("weekly_empty", lang)
            else:
                lines = [tr("weekly_title", lang)]
                for dt, e in events[:40]:
                    local = dt.astimezone(tz)
                    lines.append(f"• {local.strftime('%d.%m %H:%M')} ({label}) — {e['title']} ({e['track']}) [{e['class']}]")
                text = "\n".join(lines)
            result = await safe_send(chat_id, text)
        except Exception:
            logger.warning("digest failed for chat %s", chat_id)
            result = SendResult.LOCAL

        if result is SendResult.FLOOD_STOP:
            logger.warning("digest flood stop; unprocessed=%d", len(active) - index - 1)
            break
        if result is not SendResult.SYSTEM:
            consecutive_failures = 0
        else:
            consecutive_failures += 1
            if consecutive_failures >= 10:
                logger.error("digest aborted; unprocessed=%d", len(active) - index - 1)
                break
        await asyncio.sleep(0.05)
```

### 5.3. Последовательность изменений

1. Добавить импорты исключений и `logging`/`logger`.
2. Добавить `PERMANENT_SEND_ERRORS` и `_is_permanent_send_error`.
3. Заменить тело `safe_send`, сохранив имя и добавив возвращаемое значение `SendResult`.
4. Обновить `weekly_digest`: использовать результат `safe_send`, добавить `try/except` и счётчик последовательных сбоев.
5. Убедиться, что других вызовов `safe_send` нет (`grep -n "safe_send" bot.py` — ожидается определение + один вызов в `weekly_digest`).

### 5.4. Риски и побочные эффекты

- **Увеличение длительности рассылки.** Ретраи с backoff добавляют до ~6 с на сбойного получателя. Счётчик учитывает только SYSTEM; локальные ошибки сбрасывают серию. Таймауты запросов и flood wait могут увеличить длительность; При 429 с большим retry_after остановить текущий прогон сразу, без отписок, с отчётом о необработанных; для этого выделить отдельный результат FLOOD_STOP и обработать его до счётчика.
- **`safe_send` теперь возвращает `SendResult`.** Старый код игнорировал результат; новый вызывающий обязан его учитывать. Других вызывающих нет.
- **`TelegramForbiddenError` для группового чата.** Если бота удалили из группы, `chat_id` группы будет помечен `daily=0` — это ожидаемо и соответствует прежней логике.
- **`400 message is too long` больше не отписывает.** Это исправление: раньше длинный текст дайджеста мог отписать всех получателей.
- **`unsubscribe` внутри `safe_send` может бросить ошибку БД.** Она попадёт в `try/except` цикла и будет залогирована; рассылка продолжится.

### 5.5. Регрессионные тесты

| Тест | Действие | Ожидание |
|---|---|---|
| H1-T1 | `send_message` бросает `TelegramForbiddenError` | `unsubscribe` вызван 1 раз, `safe_send → SendResult.LOCAL` |
| H1-T2 | `send_message` бросает `TelegramBadRequest("message is too long")` | `unsubscribe` **не** вызван |
| H1-T3 | `send_message` бросает `TelegramBadRequest("chat not found")` | `unsubscribe` вызван |
| H1-T4 | `send_message` бросает `TelegramRetryAfter(retry_after=1)` при `retries=0` | `unsubscribe` не вызван, `SendResult.FLOOD_STOP`, без сна |
| H1-T5 | `send_message` бросает `TelegramNetworkError` при `retries=0` | `unsubscribe` не вызван, `SendResult.SYSTEM` |
| H1-T6 | `send_message` бросает `TelegramEntityTooLarge` | `unsubscribe` не вызван, `SendResult.SYSTEM` |
| H1-T7 | 11 получателей, у всех `TelegramNetworkError` | цикл прерывается после 10, без отписок |
| H1-T8 | 1 «плохой» получатель + 2 здоровых | здоровые получили сообщение |

### 5.6. Критерии успеха

- При имитации 429/сетевой ошибки `daily` не меняется ни у одного получателя.
- При 403 — ровно одна отписка на чат, повторных попыток нет.
- `weekly_digest` доставляет сообщения здоровым получателям, даже если один в середине списка сломан.
- В логах есть причина пропуска, без токенов, текста сообщений и лишних пользовательских данных; идентификаторы чатов при необходимости только в защищённых логах.

---

## 6. H2 — валидация часовых поясов и изоляция ошибок рассылки

### 6.1. Текущая логика

`bot.py:285-293`:

```python
def parse_offset(s):
    s = s.strip().replace("UTC", "").replace("utc", "").strip()
    m = re.match(r"^([+-])(\d{1,2})(?::?(\d{2}))?$", s)
    if not m:
        return None
    sign = 1 if m.group(1) == "+" else -1
    hours = int(m.group(2))
    mins = int(m.group(3)) if m.group(3) else 0
    return sign * (hours * 60 + mins)
```

`bot.py:296-302`:

```python
def resolve_timezone(tz_name, offset_minutes=0):
    try:
        if tz_name == "UTC":
            off = 0 if offset_minutes is None else offset_minutes
            if not isinstance(off, int) or not MIN_OFFSET_MINUTES <= off <= MAX_OFFSET_MINUTES:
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
```
Сверить прежнее поведение для неизвестного IANA-пояса с валидным ненулевым offset: это некорректная запись, новый fallback UTC является намеренным. В дайджесте получать пару одним вызовом. Проверить все места отображения времени.

```python
async def get_offset_minutes(chat_id):
    async with DB_POOL.acquire() as conn:
        row = await conn.fetchrow("SELECT offset_minutes FROM subscribers WHERE chat_id=$1", chat_id)
    return (row["offset_minutes"] or 0) if row else 0
```

В `cmd_tz` (`bot.py:676-683`) и `cb_tz` (`bot.py:704-712`) заменить ручные `off//60`/`abs(off)%60` на:

```python
label = tz_label("UTC", off)
await msg.answer(tr("tz_set", lang, tz=label))
```

### 6.3. Последовательность изменений

1. Добавить константы `MIN_OFFSET_MINUTES`/`MAX_OFFSET_MINUTES` рядом с `parse_offset`.
2. Ужесточить `parse_offset` (минуты + диапазон).
3. Переписать `get_tzinfo` с fallback на UTC.
4. Переписать `tz_label` (знак + `divmod`).
5. Исправить `get_offset_minutes` (`or 0`).
6. Заменить форматирование в `cmd_tz` и `cb_tz` на `tz_label`.
7. Убедиться, что в `weekly_digest` есть `try/except` вокруг получателя (§5.2, шаг 4).

> **Данные не мигрируются.** Пользователи с уже сохранённым `+25` продолжат работать: `get_tzinfo` вернёт UTC, `tz_label` покажет `UTC+0`. При следующем выборе пояса значение перезапишется корректным.

### 6.4. Риски и побочные эффекты

- **Изменение поведения `/tz +15`…`+24`.** Раньше принималось (и ломалось), теперь отклоняется. Это осознанное исправление.
- **Пользователь с сохранённым некорректным смещением увидит UTC.** Время станет корректным (UTC), но не тем, что он ожидал; в логах будет предупреждение. Без изменения его записи.
- **`ZoneInfo` зависит от tzdata в контейнере.** `python:3.11-slim` обычно содержит системную tzdata; проверить в Render Shell: `python -c "from zoneinfo import ZoneInfo; print(ZoneInfo('Europe/Kyiv'))"`. Если ошибка — сообщить, не добавлять зависимость самостоятельно (вне рамок этапа).
- **`tz_label` меняет отображение отрицательных смещений** (`UTC-5:30` вместо `UTC-6:30`) — это исправление, не регрессия.

### 6.5. Регрессионные тесты

| Тест | Вход | Ожидание |
|---|---|---|
| H2-T1 | `parse_offset("+14")` | `840` |
| H2-T2 | `parse_offset("+14:01")` | `None` |
| H2-T3 | `parse_offset("-12")` | `-720` |
| H2-T4 | `parse_offset("-12:01")` | `None` |
| H2-T5 | `parse_offset("+25")`, `parse_offset("+99")` | `None` |
| H2-T6 | `parse_offset("+3:75")` | `None` |
| H2-T7 | `parse_offset("+05:30")`, `parse_offset("UTC+3")` | `330`, `180` |
| H2-T8 | `tz_label("UTC", -330)` | `"UTC-5:30"` |
| H2-T9 | `tz_label("UTC", -345)` | `"UTC-5:45"` |
| H2-T10 | `tz_label("UTC", 330)` | `"UTC+5:30"` |
| H2-T11 | `get_tzinfo("UTC", 1500)` | UTC, без исключения |
| H2-T12 | `get_tzinfo("Not/AZone", 0)` | UTC, без исключения |
| H2-T13 | `cmd_tz("/tz +25")` | ответ `tz_invalid`, `set_tz` не вызван |
| H2-T14 | `weekly_digest` с получателями `[offset=1500, healthy]` | healthy получил сообщение |

### 6.6. Критерии успеха

- `/tz +25` отклоняется, в БД ничего не пишется.
- Ни один хендлер не падает с `ValueError` из-за часового пояса.
- Дайджест доставляется здоровым получателям при наличии «плохой» записи.
- Метки отрицательных смещений совпадают с фактическим `utcoffset()`.

---

## 7. H4 — не рассылать отписавшимся пользователям

### 7.1. Текущая логика

`bot.py:222-227`:

```python
async def all_subscribers():
    async with DB_POOL.acquire() as conn:
        rows = await conn.fetch(
            "SELECT chat_id, notify_24h, notify_1h, notify_start, daily, tz, offset_minutes, lang FROM subscribers"
        )
    return [tuple(r.values()) for r in rows]
```

`bot.py:1180-1189`:

```python
    subs = await all_subscribers()
    count = 0
    for row in subs:
        chat_id = row[0]
        try:
            await bot.send_message(chat_id, text)
            count += 1
            await asyncio.sleep(0.05)
        except Exception:
            pass
```

`/unsubscribe` устанавливает `daily=0`, но `/broadcast` это игнорирует и пишет всем.

### 7.2. Предлагаемая логика

Добавить параметр `only_daily` (по умолчанию `False`, чтобы не менять поведение `weekly_digest`) и параметризованный фильтр:

```python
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
```

В `cmd_broadcast`:

```python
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
            break  # не продолжать флуд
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
```

`weekly_digest` оставить с `all_subscribers()` и существующей проверкой `if not daily: continue` — двойная защита, поведение не меняется.

### 7.3. Последовательность изменений

1. Изменить сигнатуру и SQL `all_subscribers`.
2. В `cmd_broadcast` передать `only_daily=True`.
3. Добавить логирование ошибок и счётчик последовательных сбоев (показывать число доставок, ошибок и необработанных).
4. Проверить, что `weekly_digest` вызывает `all_subscribers()` без аргументов.

### 7.4. Риски и побочные эффекты

- **Админ может ожидать «всем».** Текст кнопки/панели не меняем в этом этапе; в ответе видно фактическое число доставок. При необходимости отдельно добавить в UI пометку «активным подписчикам» (вне этапа).
- **`WHERE (NOT $1::boolean) OR daily = 1`** должен корректно оптимизироваться; при большом числе строк добавить индекс не требуется на текущих объёмах.
- **`daily` может быть `NULL`** (если строка создана вручную): `daily = 1` не пропустит такую запись. Это безопасное поведение (не спамим).
- **`broadcast` не использует `safe_send`**, поэтому не отписывает при 403. Это осознанно: массовая отписка во время рассылки нежелательна; ошибки только логируются. Если нужно — отдельная задача.

### 7.5. Регрессионные тесты

| Тест | Действие | Ожидание |
|---|---|---|
| H4-T1 | `all_subscribers(only_daily=True)` (fake pool) | в SQL есть `daily = 1`, параметр `True` |
| H4-T2 | `all_subscribers()` | параметр `False`, фильтра нет |
| H4-T3 | `cmd_broadcast` с 1 активным и 1 `daily=0` (fake `all_subscribers`, возвращающий только активного) | сообщение только активному, счётчик `1` |
| H4-T4 | `cmd_broadcast`, `send_message` бросает 11 системных ошибок подряд | цикл прерывается, ответ содержит число ошибок |
| H4-T5 | staging: `SELECT COUNT(*) FROM subscribers WHERE daily=0` до/после | не изменилось |

### 7.6. Критерии успеха

- Ни один чат с `daily=0` не получает broadcast (проверка на двух тестовых чатах).
- `weekly_digest` сохраняет фильтрацию подписок с исправлениями H1/H2.
- В ответе админу видно фактическое число доставок и ошибок.

---

## 8. M6 — учёт активности и сохранение подписчиков

### 8.1. Текущая логика

`bot.py:202-207`:

```python
async def track_user(chat_id):
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            "INSERT INTO users (chat_id) VALUES ($1) ON CONFLICT (chat_id) DO UPDATE SET last_seen=NOW()",
            chat_id
        )
```

`bot.py:339-347`:

```python
async def cleanup_inactive(days=90):
    async with DB_POOL.acquire() as conn:
        await conn.execute(
            "DELETE FROM subscribers WHERE chat_id IN (SELECT chat_id FROM users WHERE last_seen < NOW() - INTERVAL '%s days')" % days
        )
        await conn.execute(
            "DELETE FROM users WHERE last_seen < NOW() - INTERVAL '%s days'" % days
        )
    print(f"Cleaned up users inactive for {days} days")
```

`track_user` вызывается только из `/start` (`bot.py:528`). Итог: активный пользователь, который 90 дней не нажимал `/start`, теряет подписку и настройки; пользователи без `/start` не чистятся вовсе.

### 8.2. Предлагаемая логика

1. **Никогда не удалять строки `subscribers`** в автоматической очистке. Требование этапа: подписанные пользователи не удаляются за неактивность.
2. Чистить `users` только тех, у кого **нет** записи в `subscribers`:

```python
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
```

3. Обновлять `last_seen` на любом взаимодействии, а не только на `/start`. Добавить второй outer-middleware на `dp.update` **после** дедупликации (`bot.py:36-44`), с троттлингом — не более одной записи в час на чат:

```python
import time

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
```
Лимит 250 мс — бюджет ожидания, не гарантия при медленной отмене драйвера; проверить на mock и не создавать фоновые задачи без управления жизненным циклом. При перегрузке учёт пропускается, команды продолжаются. LRU может вытеснить свежую запись, поэтому часовой лимит действует пока запись в кэше.

Разместить блок сразу после `dedup_middleware` (после строки `44`, до `scheduler = ...`). `track_user` определён ниже — это нормально, вызов происходит в рантайме.

4. Удалить дублирующий вызов `track_user` из `cmd_start`, если он служит только учёту активности; проверить, что регистрация подписчика и остальная логика `/start` сохранены.

### 8.3. Последовательность изменений

1. Добавить `import time` и `logger` (если ещё не добавлен в H1).
2. Вставить `_ACTIVITY_TTL_SECONDS`, `_last_activity`, `_chat_id_from_update`, `activity_middleware` после дедупликации.
3. Переписать `cleanup_inactive` (без удаления подписчиков, параметризованный интервал).
4. Проверить порядок middleware: дедупликация → активность → хендлеры.
5. Ничего не менять в расписании задачи `03:00`.

### 8.4. Риски и побочные эффекты

- **Рост таблицы `subscribers`.** Она больше не уменьшается автоматически — это требование. Объём мал (одна строка на чат); при необходимости ручная чистка админом (вне этапа).
- **Одна дополнительная запись в БД на чат в час.** При 10k активных чатов — ~10k записей/час, приемлемо. Троттлинг можно увеличить до 6 часов, если нагрузка заметна.
- **Рост in-memory словаря `_last_activity`.** Жёстко ограничен 50k записей через LRU; ~5–10 МБ в худшем случае.
- **Ошибки БД не блокируют обработку апдейтов.** Middleware глотает исключение и логирует.
- **`last_seen` для каналов/групп.** Для `callback_query` без `message` используется `from_user.id`; для inline-запросов chat_id отсутствует — пропускается.
- **Порядок middleware.** Если поставить активность до дедупликации, отброшенные дубликаты будут обновлять `last_seen`; это нежелательно, но не критично.

### 8.5. Регрессионные тесты

| Тест | Действие | Ожидание |
|---|---|---|
| M6-T1 | `cleanup_inactive(0)` (fake conn) | в SQL нет `DELETE FROM subscribers` |
| M6-T2 | SQL содержит `NOT EXISTS` и параметр `days` | да |
| M6-T3 | `activity_middleware` дважды подряд для одного чата | `track_user` вызван 1 раз |
| M6-T4 | `activity_middleware` для двух чатов | 2 вызова |
| M6-T5 | `track_user` бросает исключение | хендлер всё равно выполняется, есть warning |
| M6-T6 | staging: `cleanup_inactive(0)` | `COUNT(*) FROM subscribers` не изменился; удалены только `users` без подписки |
| M6-T7 | `/start`, `/next`, нажатие кнопки | `users.last_seen` обновляется (не чаще раза в час) |

### 8.6. Критерии успеха

- После `cleanup_inactive` число подписчиков не уменьшается ни на одну строку.
- `users.last_seen` отражает активность по командам и кнопкам, а не только `/start`.
- Сбой БД в middleware не приводит к «тишине» бота.

---

## 9. M8 — защита HTTP-эндпоинта обновления расписания

### 9.1. Текущая логика

`bot.py:1261-1266`:

```python
async def refresh_endpoint(request):
    token = request.query.get("token")
    if not REFRESH_SECRET or token != REFRESH_SECRET:
        return web.Response(status=403, text="Forbidden")
    n = await update_rc_cache(force=True)
    return web.json_response({"updated": n})
```

`bot.py:1294`:

```python
app.router.add_get("/refresh", refresh_endpoint)
```

Проблемы: секрет в query-строке (логи, история, прокси), GET меняет состояние, сравнение не constant-time, нет ограничения частоты, `update_rc_cache` может идти до ~3 минут.

### 9.2. Предлагаемая логика

- Только `POST` (GET → `405` автоматически).
- Секрет только в заголовке `X-Refresh-Token`; query-параметр игнорируется.
- Сравнение через `hmac.compare_digest` по `bytes` (безопасно для не-ASCII).
- Если `REFRESH_SECRET` не задан — `503` (fail closed), а не `403`.
- Защита от параллельных HTTP-вызовов до завершения первого (в одном процессе; глобальный H3 вне этапа). Ограничение частоты: не чаще одного принудительного обновления в 60 секунд; иначе `429` + `Retry-After`.
- Ответ не содержит секрет.

```python
import hmac
import time

REFRESH_MIN_INTERVAL_SECONDS = 60
_last_refresh_monotonic = None
_refresh_in_progress = False

async def refresh_endpoint(request):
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
        n = await update_rc_cache(force=True)
        return web.json_response({"updated": n})
    finally:
        _refresh_in_progress = False
```

Регистрация маршрута:

```python
app.router.add_post("/refresh", refresh_endpoint)
```

### 9.3. Последовательность изменений

1. Добавить `import hmac`, `import time` (если ещё не добавлены).
2. Добавить `REFRESH_MIN_INTERVAL_SECONDS` и `_last_refresh_monotonic`.
3. Переписать `refresh_endpoint`.
4. Заменить `add_get` на `add_post`.
5. Обновить внешний cron (см. §12): метод `POST`, заголовок `X-Refresh-Token`, таймаут ≥ 300 с, если поддерживается провайдером; иначе согласовать отдельно.

### 9.4. Риски и побочные эффекты

- **Внешний cron со старым GET+query сломается.** Это осознанно; порядок миграции описан в §12. Ежедневное обновление в `00:05` продолжает работать независимо.
- **Rate limit 60 с может отклонить легитимный повтор.** Возвращается `429` с `Retry-After`; мониторинг должен это учитывать.
- **Долгий ответ.** `update_rc_cache(force=True)` — до 3 попыток × 60 с; таймаут cron/прокси должен быть ≥ 300 с, иначе клиент оборвёт соединение, а обновление продолжится.
- **Секрет в заголовке может попасть в HAR/дампы.** Это лучше query-строки; не логировать заголовки.
- **`hmac.compare_digest` с пустым токеном** корректно вернёт `False`, если секрет задан.

### 9.5. Регрессионные тесты

| Тест | Действие | Ожидание |
|---|---|---|
| M8-T1 | `POST /refresh` без заголовка | `403` |
| M8-T2 | `POST /refresh` с неверным токеном | `403` |
| M8-T3 | `POST /refresh` с верным токеном (stub `update_rc_cache`) | `200`, `{"updated": N}` |
| M8-T4 | повторный `POST` через 1 с | `429`, есть `Retry-After` |
| M8-T5 | `GET /refresh` | `405` |
| M8-T6 | `REFRESH_SECRET` не задан | `503` |
| M8-T7 | `POST /refresh?token=...` без заголовка | `403` (query игнорируется) |
| M8-T8 | access-лог Render | токена в URL нет |

### 9.6. Критерии успеха

- Все запросы без корректного заголовка отклоняются.
- Успешный вызов возвращает `200` и фактическое число событий.
- Секрет отсутствует в URL, логах и ответах.
- Повторные вызовы ограничены 60 секундами.

---

## 10. Совместимость с зависимостями из `requirements.txt`

Проверено по исходникам тега `v3.13.1` (aiogram) и документации; новые зависимости не требуются.

| Зависимость | Версия | Что используется | Статус |
|---|---|---|---|
| `aiogram` | 3.13.1 | `SimpleRequestHandler(..., secret_token=...)`, `set_webhook(..., secret_token=...)`, заголовок `X-Telegram-Bot-Api-Secret-Token`, `secrets.compare_digest` внутри aiogram | ✅ подтверждено по `aiogram/webhook/aiohttp_server.py` тега `v3.13.1` |
| `aiogram` | 3.13.1 | `TelegramForbiddenError`, `TelegramBadRequest`, `TelegramRetryAfter.retry_after`, `TelegramNetworkError`, `TelegramEntityTooLarge`, `TelegramMigrateToChat`, `TelegramAPIError` | ✅ подтверждено по `aiogram/exceptions.py` тега `v3.13.1` |
| `aiohttp` | 3.10.5 | `web.json_response(..., status=..., headers=...)`, `router.add_post`, `request.headers`, `429`/`405` | ✅ стандартный API, изменений нет |
| `asyncpg` | 0.29.0 | `$1::boolean`, `$1::int * INTERVAL '1 day'`, `NOT EXISTS` | ✅ поддерживается; новых типов нет |
| `APScheduler` | 3.10.4 | не затрагивается | ✅ |
| `httpx` | 0.27.2 | не затрагивается | ✅ |
| `beautifulsoup4` | 4.12.3 | не затрагивается | ✅ |
| `python-dotenv` | 1.0.1 | не затрагивается (остаётся неиспользуемым — вне этапа) | ✅ |
| Python | 3.11 (`Dockerfile`) | `zoneinfo`, `hmac`, `time.monotonic`, `dict[int, float]`, `unittest.IsolatedAsyncioTestCase` | ✅ |

Важные нюансы:

- В aiogram 3.13.1 `TelegramEntityTooLarge` — подкласс `TelegramNetworkError`, поэтому в `safe_send` он обрабатывается **раньше** `TelegramNetworkError`.
- `TelegramRetryAfter`, `TelegramForbiddenError`, `TelegramBadRequest`, `TelegramMigrateToChat` — подклассы `TelegramAPIError`, поэтому идут раньше него.
- `SimpleRequestHandler.register()` регистрирует только `POST`; GET на `/webhook` уже даёт `405`.
- `ZoneInfo` требует системной tzdata. Проверить в Render Shell: `python -c "from zoneinfo import ZoneInfo; print(ZoneInfo('Europe/Kyiv'))"`. Если база отсутствует — сообщить, не добавлять `tzdata` в зависимости без отдельного решения.

---

## 11. Переменные окружения Render

| Переменная | Обязательна | Значение / пример | Комментарий |
|---|---|---|---|
| `BOT_TOKEN` | да | `123456:AA...` | существующая, не менять |
| `WEBHOOK_URL` | да (prod) | `https://<app>.onrender.com/webhook` | существующая |
| `WEBHOOK_SECRET` | **да (prod)** | `python -c "import secrets; print(secrets.token_urlsafe(32))"` | **новая**; 43 символа `A-Za-z0-9_-` |
| `DATABASE_URL` | да | `postgresql://...` (Supabase) | существующая |
| `ADMIN_CHAT_ID` | рекомендуется | числовой chat id | существующая; используется для алертов и админ-команд |
| `REFRESH_SECRET` | да, если используется `/refresh` | случайная строка ≥ 32 символов | существующая; обязательно ротировать при деплое и обновить cron |
| `PORT` | нет | Render задаёт автоматически | не задавать вручную |
| `DATA_DIR` | нет | по умолчанию `<repo>/data` | не менять в этом этапе |

Правила:

- Секреты (`WEBHOOK_SECRET`, `REFRESH_SECRET`) хранятся только в Render Environment и в менеджере секретов; не в git, не в README, не в логах.
- `WEBHOOK_SECRET` должен соответствовать `^[A-Za-z0-9_-]{1,256}$`; `token_urlsafe` этому соответствует.
- После изменения любого секрета Render перезапускает сервис; `set_webhook` выполнится на старте с новым значением.

---

## 12. Порядок безопасного развёртывания (только владелец после отдельного одобрения)

### 12.1. Подготовка (до деплоя)

Владелец проверяет наличие внешнего cron и его возможности POST/headers, отключает старый вызов на время перехода, ротирует REFRESH_SECRET и включает новый вызов после деплоя. Если внешнего cron нет, не создавать его. Не публиковать backup, хранить вне репозитория. Проверить режим Render Save only/auto-deploy перед изменением env. Не запускать staging с production токеном или БД.

1. Зафиксировать текущий деплой: Render → сервис → **Deploys** → записать ID/коммит активного деплоя.
2. Выполнить baseline из §3, сохранить counts и (рекомендуется) `subscribers_backup.csv` вне репозитория.
3. Сгенерировать `WEBHOOK_SECRET` и `REFRESH_SECRET` (обязательно для ротации старого REFRESH_SECRET) локально.
4. **Добавить `WEBHOOK_SECRET` в Render Environment до деплоя кода.** Старый код переменную игнорирует, поэтому добавление безопасно и вызовет лишь перезапуск.
5. Убедиться, что `BOT_TOKEN`, `WEBHOOK_URL`, `DATABASE_URL`, `ADMIN_CHAT_ID`, `REFRESH_SECRET` заданы.
6. Прогнать локально `python -m py_compile bot.py` и `python -m unittest discover -s tests -v`.

### 12.2. Деплой

1. Задеплоить коммит с изменениями (Render: Manual Deploy → Deploy latest commit, либо push в подключённую ветку).
2. Смотреть Logs:
   - нет `SystemExit`/`BOT_TOKEN is not set`/`WEBHOOK_SECRET is required`;
   - есть строка о старте aiohttp и отсутствие traceback в `init_db`;
   - нет цикла перезапусков.
3. Проверить вебхук:

```bash
curl -s "https://api.telegram.org/bot${BOT_TOKEN}/getWebhookInfo"
```

Ожидается: `url` совпадает с `WEBHOOK_URL`, `pending_update_count` не растёт, `last_error_message` отсутствует.

4. Проверить, что поддельный запрос отклоняется (без секрета):

```bash
curl -i -X POST "https://<app>.onrender.com/webhook" \
  -H "Content-Type: application/json" \
  -d '{"update_id":1}'
```

Ожидается `401 Unauthorized`. **Не отправлять** запрос с корректным секретом в production — это внедрит фейковый апдейт; проверку успешного пути делать на staging-боте.

5. Проверить бота вручную (staging или админ-аккаунт): `/start`, `/next`, `/schedule`, `/tz +3`, `/tz Europe/Kyiv`, `/tz +25` (должен быть отказ), `/subscribe`, `/unsubscribe`.
6. Обновить внешний cron (cron-job.org или аналог):
   - метод `POST`;
   - URL `https://<app>.onrender.com/refresh`;
   - заголовок `X-Refresh-Token: <REFRESH_SECRET>`;
   - таймаут ≥ 300 с, если поддерживается провайдером; иначе согласовать отдельно;
   - ожидаемый ответ `200 {"updated": N}`; повторные вызовы чаще 60 с дают `429`.
7. Проверить `GET /refresh` → `405`, `POST` без заголовка → `403`.
8. Наблюдение 24–48 часов: количество `daily=1` не падает скачком; в логах нет массовых `unsubscribing`; в ближайший запланированный день дайджест уходит по расписанию.

### 12.3. Ожидаемые кратковременные эффекты

- Несколько `401` в логах при смене секрета — норма.
- Между деплоем и обновлением cron `/refresh` может отвечать `405`/`403`; ежедневное обновление в `00:05` не зависит от cron.
- Cold start Render free tier: первый запрос после сна может занять 30–60 с (init БД + `set_webhook`).

---

## 13. Процедура отката (только владелец)

### 13.1. Быстрый откат кода

1. Предпочесть исправление вперёд или подготовленный защищённый rollback, сохраняющий C1 и запрет удаления подписчиков. Не возвращать уязвимый публичный webhook без отдельного решения владельца; при невозможности безопасного отката временно остановить сервис.
2. Дождаться статуса **Live**, проверить `/` → `ok`, `getWebhookInfo` без ошибок, отправить `/start`.
3. Убедиться, что старый код запустился (в логах нет новых сообщений `activity tracking`/`webhook secret`).

### 13.2. Что происходит с каждым исправлением при откате

| Исправление | После отката |
|---|---|
| C1 | Старый код игнорирует `WEBHOOK_SECRET` → webhook снова принимает запросы без проверки. **C1 временно открыт**; держать откат минимально долго. |
| H1 | Возвращается отписка при любой ошибке; риск массовой потери подписчиков. |
| H2 | Возвращается `ValueError` при некорректном сохранённом смещении. |
| H4 | Broadcast снова пишет `daily=0`. |
| M6 | `cleanup_inactive` снова удаляет подписчиков (следующий запуск в `03:00`). |
| M8 | `/refresh` снова GET+query. |

### 13.3. Если откат нужен из-за 401 на webhook

1. Проверить, что в Render `WEBHOOK_SECRET` совпадает с тем, что использовался при деплое.
2. Перезапустить сервис (Manual Deploy → Restart) — `set_webhook` выполнится заново с текущим env.
3. Если секрет меняли — дождаться, пока Telegram перестанет ретраить старые доставки (несколько минут).
4. Не отключать проверку секрета как «быстрое решение» — это возвращает C1.

### 13.4. Если H1 привёл к неожиданным отпискам

1. Сверить `COUNT(*) FILTER (WHERE daily=1)` с baseline.
2. Восстановить только подтверждённо ошибочно отписанных из `subscribers_backup.csv`, исключив добровольные отписки после снимка (точечно, по `chat_id`), не массовым `UPDATE`:

```sql
UPDATE subscribers SET daily = 1 WHERE chat_id = ANY($1::bigint[]);
```

3. Разобрать логи `unsubscribing`: если причина — не 403/`chat not found`, значит классификация ошибок реализована неверно; откатить H1.

### 13.5. База данных

Схема не меняется, миграций нет. Откат БД не требуется. Единственные записи — `users.last_seen` и `daily=0` при постоянной недоступности; они изменяют состояние, поэтому откат не восстанавливает их автоматически; не отменять добровольные отписки пользователей.

### 13.6. Внешний cron

При откате не возвращать секрет в URL: временно отключить внешний cron и использовать внутреннее расписание. Предпочесть исправление вперёд или защищённый откат с сохранением C1/M8; если это невозможно, владелец отдельно согласует остановку сервиса вместо открытия webhook. Не восстанавливать старый секрет.

---

## 14. Тест-план

### 14.1. Принципы

- Тесты не требуют новых зависимостей: только stdlib `unittest` + `unittest.mock` + `aiohttp.test_utils` (входит в aiohttp).
- Тесты не ходят в Telegram, Supabase и `racecontrol.gg`.
- Для импорта `bot.py` задаётся фиктивный `BOT_TOKEN` корректного формата: `123456:` + 35 символов.
- Запуск: `python -m unittest discover -s tests -v` из корня проекта.
- Тесты размещаются в `tests/test_stage1.py`; каталог `tests/` создаётся в этом этапе.

### 14.2. Каркас тестового файла

```python
import asyncio
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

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
# Импорт только после проверки отсутствия сетевых side effects;
# тестовый runner запрещает внешнюю сеть, разрешая loopback для TestServer.
```

> Если `bot.py` при импорте создаёт `Bot(token=...)`, фиктивный токен должен проходить валидацию aiogram (формат `digits:35+ chars`). Приведённый выше проходит.

### 14.3. Обязательный набор тестов

| Группа | Тесты | Что проверяет |
|---|---|---|
| C1 | C1-T1…T4 | `verify_secret`, `validate_config`, формат секрета |
| H1 | H1-T1…T8 | классификация ошибок, отсутствие отписок при временных сбоях, circuit breaker |
| H2 | H2-T1…T14 | границы смещений, метки, fallback, изоляция дайджеста |
| H4 | H4-T1…T4 | SQL-фильтр, вызов с `only_daily=True`, breaker |
| M6 | M6-T1…T5 | отсутствие `DELETE FROM subscribers`, троттлинг, устойчивость к ошибкам БД |
| M8 | M8-T1…T7 | метод, заголовок, `compare_digest`, `429`, `503` |

### 14.4. Примеры реализации ключевых тестов

**Фейковый пул asyncpg:**

```python
class _Acquire:
    def __init__(self, conn): self.conn = conn
    async def __aenter__(self): return self.conn
    async def __aexit__(self, *exc): return False

class FakePool:
    def __init__(self, conn): self.conn = conn
    def acquire(self): return _Acquire(self.conn)
```

**M6: очистка не удаляет подписчиков:**

```python
class CleanupTests(unittest.IsolatedAsyncioTestCase):
    async def test_cleanup_does_not_touch_subscribers(self):
        captured = {}
        class Conn:
            async def execute(self, query, *args):
                captured["query"] = query
                captured["args"] = args
                return "DELETE 0"
        old_pool = bot.DB_POOL
        bot.DB_POOL = FakePool(Conn())
        try:
            await bot.cleanup_inactive(90)
        finally:
            bot.DB_POOL = old_pool
        self.assertNotIn("DELETE FROM subscribers", captured["query"])
        self.assertIn("NOT EXISTS", captured["query"])
        self.assertEqual(captured["args"], (90,))
```

**M8: HTTP-матрица:**

```python
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

class RefreshEndpointTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        app = web.Application()
        app.router.add_post("/refresh", bot.refresh_endpoint)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        bot.REFRESH_SECRET = "s3cret"
        bot._last_refresh_monotonic = None
        bot._refresh_in_progress = False

    async def asyncTearDown(self):
        await self.client.close()

    async def test_no_header(self):
        resp = await self.client.post("/refresh")
        self.assertEqual(resp.status, 403)

    async def test_get_not_allowed(self):
        resp = await self.client.get("/refresh")
        self.assertEqual(resp.status, 405)

    async def test_ok_and_rate_limit(self):
        with patch.object(bot, "update_rc_cache", new=AsyncMock(return_value=7)):
            resp = await self.client.post("/refresh", headers={"X-Refresh-Token": "s3cret"})
            self.assertEqual(resp.status, 200)
            self.assertEqual((await resp.json())["updated"], 7)
            resp2 = await self.client.post("/refresh", headers={"X-Refresh-Token": "s3cret"})
            self.assertEqual(resp2.status, 429)
```

**H1: отписка только при 403:**

```python
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError

class SafeSendTests(unittest.IsolatedAsyncioTestCase):
    async def test_forbidden_unsubscribes(self):
        sent = AsyncMock(side_effect=TelegramForbiddenError(method=None, message="bot was blocked by the user"))
        unsub = AsyncMock()
        with patch.object(bot.bot, "send_message", sent), patch.object(bot, "unsubscribe", unsub):
            self.assertIs(await bot.safe_send(1, "x", retries=0), bot.SendResult.LOCAL)
        unsub.assert_awaited_once_with(1)

    async def test_too_long_does_not_unsubscribe(self):
        sent = AsyncMock(side_effect=TelegramBadRequest(method=None, message="message is too long"))
        unsub = AsyncMock()
        with patch.object(bot.bot, "send_message", sent), patch.object(bot, "unsubscribe", unsub):
            self.assertIs(await bot.safe_send(1, "x", retries=0), bot.SendResult.LOCAL)
        unsub.assert_not_awaited()
```

> Конструкторы исключений aiogram принимают `method` и `message`; `method=None` допустим для юнит-теста. Если конкретная версия требует объект метода — передать `types.Message`-заглушку не нужно, достаточно `None`.

### 14.4a. Дополнительные обязательные тесты редакции 2

- C1: отсутствующий URL при наличии секрета, отсутствующий секрет, оба отсутствуют; main не регистрирует маршрут и не вызывает init_db. HTTP-тест с фиктивным секретом и mock dispatcher.
- H1/H4: 11 заблокированных чатов, затем здоровый — получает сообщение; смешанные локальные и системные ошибки сбрасывают серию; 10 системных подряд останавливают цикл с точным остатком; 429 останавливает без отписки при исчерпании повторов. Проверить успех после retry, ошибки БД при unsubscribe, неизвестные API-ошибки без отписки. Для H4 429 останавливает сразу.
- H2: None, неизвестный IANA, некорректный тип и смещение, валидный IANA с DST, отрицательные смещения; метка соответствует реально используемому поясу. Проверить callback отдельно (не копировать `msg.answer` в callback без сверки исходника).
- M6: monotonic=0, параллельные обращения одного чата, переполнение LRU (уменьшить лимит в тесте), лимит pending, timeout и исключение, повтор после сбоя, отмена освобождает pending, /start не дублирует запись.
- M8: первый вызов при monotonic=0, конкурентный вызов после 61 с при незавершённом первом, освобождение флага при исключении и отмене, неавторизованный вызов не меняет состояние.
- Все внешние границы (Telegram session, asyncpg connect/create_pool, HTTP-клиенты RaceControl) замокать с запретом неожиданных вызовов. Запускать тесты в изолированной среде без внешней сети; loopback разрешён только для aiohttp TestServer. Не импортировать production .env; не запускать main или scheduler без mock. Если изоляцию обеспечить нельзя, сообщить блокер, не заявлять успешную проверку.
- Проверить реальные SQL-семантики на отдельной локальной тестовой БД только если она доступна и изолирована; fake pool проверяет контракт, не выполнение PostgreSQL. Не использовать production.

### 14.5. Ручная проверка на staging (только владелец)

Использовать **отдельного бота** и **отдельную БД/схему**. Чек-лист:

1. `/start` → приветствие, статус подписки.
2. `/next` и `/schedule` → корректное время в выбранном поясе.
3. `/tz +3`, `/tz -5:30`, `/tz Europe/Kyiv` → успех; `/tz +25`, `/tz +14:01` → отказ.
4. `/subscribe` → `daily=1`; `/unsubscribe` → `daily=0`.
5. `/broadcast test` → сообщение только активному тестовому чату.
6. `cleanup_inactive(0)` на staging → подписчики на месте.
7. `POST /refresh` с заголовком → `200`; без → `403`; GET → `405`; повтор → `429`.
8. Поддельный `POST /webhook` без секрета → `401`.
9. Дайджест: 3 тестовых получателя — активный, `daily=0`, с `offset_minutes=1500`; активный получает сообщение, остальные не ломают прогон.

### 14.6. Что нельзя делать при тестировании

- Запускать `weekly_digest`/`/broadcast` на production-БД.
- Отправлять реальные уведомления реальным пользователям.
- Подставлять настоящий `WEBHOOK_SECRET` в ручные POST на production.
- Делать `UPDATE`/`DELETE` в production для «проверки» фильтров.

---

## 15. Критерии готовности этапа (Definition of Done)

### 15.1. Готовность к ревью (исполнитель останавливается здесь)

- [ ] Все шесть исправлений реализованы, `python -m py_compile bot.py` проходит.
- [ ] `python -m unittest discover -s tests -v` — все тесты зелёные, без сети и БД.
- [ ] `requirements.txt` не изменён; новых зависимостей нет.
- [ ] Схема БД не изменена; миграций нет.
- [ ] Источник расписания, парсер и cron-выражения не изменены.
- [ ] C1: поддельный POST → `401`; фиктивные авторизованные апдейты проходят mock dispatcher; секрет не в логах.
- [ ] H1: имитация 429/сети не меняет `daily`; 403 отписывает ровно один чат.
- [ ] H2: `/tz +25` отклоняется; «плохая» запись не ломает дайджест; метки отрицательных смещений верны.
- [ ] H4: broadcast не достигает `daily=0`; `weekly_digest` сохраняет фильтрацию подписок; обработка ошибок изменена по H1/H2.
- [ ] M6: `cleanup_inactive` не удаляет ни одной строки `subscribers`.
- [ ] M8: POST+header, `403`/`405`/`429`/`503` по матрице, токена нет в URL.

### 15.2. Готовность production (только владелец после ревью)

- [ ] Выполнен безопасный деплой по §12; `getWebhookInfo` без ошибок.
- [ ] Снимок `subscribers` до/после совпадает по количеству (кроме ожидаемых изменений от тестовых действий).
- [ ] Rollback-план проверен: предыдущий деплой доступен в Render.

---

## 16. Сводные риски этапа

| Риск | Вероятность | Влияние | Митигация |
|---|---|---|---|
| Забыт `WEBHOOK_SECRET` → crash loop | средняя | высокое | добавить env до деплоя; fail-fast с понятным текстом |
| Внешний cron не обновлён → `/refresh` не работает | высокая | низкое | ежедневный `00:05` не зависит; обновить cron сразу после деплоя |
| H1 слишком долго ретраит при массовом сбое | средняя | среднее | circuit breaker на 10 последовательных системных сбоев |
| H2 меняет отображение для «старых» записей | низкая | низкое | fallback UTC + лог; данные не меняются |
| M6: таблица `subscribers` не уменьшается | высокая | низкое | это требование; объём мал; ручная чистка при необходимости |
| M6: рост `_last_activity` | низкая | низкое | жёсткий LRU 50k, pending до 32 |
| M8: `429` для легитимного повтора | низкая | низкое | `Retry-After`, интервал 60 с |
| `ZoneInfo` без tzdata в контейнере | низкая | высокое | проверить в Render Shell; не менять зависимости без решения |
| Откат возвращает C1 | высокая при откате | высокое | минимизировать время отката; после стабилизации снова задеплоить C1 |
| Секрет попал в лог/репозиторий | низкая | высокое | не логировать заголовки; `git grep` перед коммитом |

---

## 17. Чек-лист исполнителя HY4

1. [ ] Прочитать §1.2 (запреты) и §10 (совместимость).
2. [ ] Снять только локальный baseline (§3, пункты 1–2); production counts и backup — владельцу.
3. [ ] Реализовать C1, прогнать C1-тесты.
4. [ ] Реализовать H1, прогнать H1-тесты.
5. [ ] Реализовать H2, прогнать H2-тесты.
6. [ ] Реализовать H4, прогнать H4-тесты.
7. [ ] Реализовать M6, прогнать M6-тесты.
8. [ ] Реализовать M8, прогнать M8-тесты.
9. [ ] `python -m py_compile bot.py` и `python -m unittest discover -s tests -v`.
10. [ ] Проверить `git diff`: нет изменений в `requirements.txt`, `Dockerfile`, `data/`, cron-выражениях, парсере.
11. [ ] Проверить, что секреты не попали в diff: `git grep -nE "WEBHOOK_SECRET|REFRESH_SECRET" -- .` (должны быть только имена переменных, без значений).
12. [ ] Передать результат на ревью; **не деплоить** без отдельного подтверждения.
13. [ ] Остановиться. Передать diff, список файлов, результаты тестов, ограничения и инструкции владельцу. Не выполнять commit, push, deploy, production-запросы.

---

## 18. Явно вне рамок этапа

Перечисленные ниже пункты аудита **не** входят в Stage 1 и не должны «попутно» исправляться:

- H3 (single-flight/шторм запросов), H5 (ICS-длительность), H6 (эвристика года), H7 (однодневный «недельный» дайджест), H8/H9 (общая обработка исключений и ретраи БД).
- M1–M5, M7, M9–M14 (мёртвый код, дедупликация, inline id, feedback, `sent`, graceful shutdown, логирование и т.д.).
- Любые изменения `requirements.txt`, схемы БД, парсера, cron-графика, Dockerfile, README.
- Переход на polling, вынос планировщика в отдельный воркер, добавление индексов.

Если при реализации обнаружится, что исправление из Stage 1 невозможно без изменения запрещённой области — остановиться и вернуть вопрос на согласование, а не расширять scope самостоятельно.
