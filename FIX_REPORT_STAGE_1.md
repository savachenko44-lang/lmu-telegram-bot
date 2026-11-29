# FIX_REPORT_STAGE_1 — LMU Schedule Bot

> Исполнитель: HY4. Этап 1 (`C1`, `H1`, `H2`, `H4`, `M6`, `M8`) по `FIX_PLAN_STAGE_1.md`, редакция 2.
> **Commit, push и deploy не выполнялись.** Основная реализация принята условно; после ревью выполнены точечные доработки. Ожидается повторное ревью.

## 1. Местоположение и исходное состояние

| Параметр | Значение |
|---|---|
| Абсолютный путь проекта | `D:\OpenCode\lmu-bot` |
| Проверка пути | `Resolve-Path` → `D:\OpenCode\lmu-bot` |
| Исходный коммит (HEAD) | `002a342420f7f064faaade1921df133a80565d09` (`002a342`) |
| Дата исходного коммита | `2026-11-25T14:28:24+02:00` |
| Сообщение коммита | `Update schedule: daily 00:05 UTC, remove 6h interval` |
| Ветка | `main` (отслеживает `origin/main`) |
| `git status --short` до правок | `?? FIX_PLAN_STAGE_1.md`, `?? data/rc_schedule.json`, `?? graphify-out/`, `?? qr.png`, `?? test.ics`; изменённых отслеживаемых файлов не было |
| Найденная копия плана | единственная на диске D: `D:\OpenCode\lmu-bot\FIX_PLAN_STAGE_1.md` |

Номера строк в плане сверены с исходным `bot.py` и совпали (например, `all_subscribers` — 222–227, `parse_offset` — 285–293, `cleanup_inactive` — 339–347, `safe_send` — 1209–1213, `refresh_endpoint` — 1261–1266, `main` — 1277–1310). Существенного расхождения, блокирующего реализацию, не обнаружено; описательные расхождения перечислены в §6.

## 2. Выполненные исправления

| ID | Что сделано |
|---|---|
| **C1** | Добавлены `WEBHOOK_SECRET` и `_WEBHOOK_SECRET_RE`; `validate_config()` с fail-fast до `init_db`; проверка `BOT_TOKEN` до создания `Bot`; секрет передан в `SimpleRequestHandler(secret_token=...)` и `bot.set_webhook(..., secret_token=..., drop_pending_updates=False)`. |
| **H1** | `safe_send` переписан с классификацией исключений aiogram и возвратом `SendResult`; `TelegramForbiddenError` и однозначно постоянные `TelegramBadRequest` отписывают, остальные ошибки — нет; добавлены ретраи с backoff и `FLOOD_STOP`; `weekly_digest` обёрнут в `try/except`, считает последовательные системные сбои и прерывает прогон на 10-м. |
| **H2** | Добавлены `MIN/MAX_OFFSET_MINUTES`; `parse_offset` отклоняет минуты ≥ 60 и смещения вне [-12:00, +14:00]; `resolve_timezone` возвращает пару `(tz, label)` с fallback на UTC и логом; `get_tzinfo`/`tz_label` делегируют ему; `get_offset_minutes` нормализует `NULL`; `cmd_tz` и `cb_tz` используют `tz_label` (корректные отрицательные метки). |
| **H4** | `all_subscribers(only_daily=False)` с параметризованным SQL-фильтром `WHERE (NOT $1::boolean) OR daily = 1`; `cmd_broadcast` вызывает его с `only_daily=True`, считает доставки/ошибки/необработанные и прерывается при 429 или 10 системных сбоях; `weekly_digest` оставил вызов без аргументов и двойную фильтрацию `if not row[4]`. |
| **M6** | `cleanup_inactive` удаляет только `users` без записи в `subscribers`, параметризованный интервал, `subscribers` не удаляются никогда; добавлен outer-middleware активности после дедупликации с троттлингом 1 час на чат, LRU 50k, pending 32, таймаутом 250 мс; дублирующий `track_user` удалён из `cmd_start`. |
| **M8** | `/refresh` переведён на `POST`, токен только в заголовке `X-Refresh-Token`, сравнение `hmac.compare_digest` по bytes, `503` при не заданном секрете, `429 + Retry-After` при повторе чаще 60 с и при параллельном вызове, флаг сбрасывается в `finally`. |

Общие предпосылки §2.1 выполнены: добавлены `hmac`, `logging`, `time`, импорты исключений aiogram и единый `logger = logging.getLogger("lmu_bot")`. `logging.basicConfig` не добавлялся.

### Доработки после ревью (основные шесть исправлений не переписывались)

| Пункт ревью | Что изменено |
|---|---|
| Разделение создания записи и активации; атомарная отписка | Добавлена `ensure_subscriber()` (только `INSERT ... ON CONFLICT DO NOTHING`, без явной активации). `subscribe()` теперь в одной транзакции создаёт запись и явно выполняет `UPDATE ... daily=1`. `unsubscribe()` не вызывает `subscribe()`: один атомарный `INSERT INTO subscribers (chat_id, daily) VALUES ($1, 0) ON CONFLICT (chat_id) DO UPDATE SET daily=0`. |
| Настройки не активируют отписавшихся | `set_lang`, `set_tz`, `set_feedback_mode` вызывают `ensure_subscriber()` вместо `subscribe()`. Для существующей записи с `daily=0` (`ON CONFLICT DO NOTHING`) флаг не меняется; для нового пользователя сохраняется исходное поведение — запись создаётся со значением `daily` по умолчанию (=1). |
| HTTP-тесты webhook | Добавлены локальные тесты с **реальным** `SimpleRequestHandler` через `aiohttp TestServer`: отсутствующий/неправильный секрет → `401`, правильный → `200` и один вызов замоканного `feed_raw_update`, GET → `405`. |
| Параллельный refresh >60 с | Добавлен тест, где первый HTTP-запрос незавершён, а `monotonic()` второго сдвинут на 100 с: второй запрос получает `429` с `Retry-After: 60` и телом `refresh in progress`. |

## 3. Изменённые файлы

| Файл | Изменение |
|---|---|
| `bot.py` | Все шесть исправлений + доработки после ревью; `git diff --stat`: `298 insertions(+), 67 deletions(-)`; CRLF сохранён (1544 CRLF, 0 LF). |
| `tests/test_stage1.py` | **Новый файл**, 68 тестов на stdlib `unittest` + `unittest.mock` + `aiohttp.test_utils`. |
| `FIX_REPORT_STAGE_1.md` | **Новый файл**, настоящий отчёт. |

Временное виртуальное окружение для проверки на заpinsованных версиях создано **вне репозитория**: `C:\Users\savac\AppData\Local\Temp\opencode\lmu-stage1-venv`. В репозиторий оно не попало; `requirements.txt` и основное окружение не изменялись.

Не изменены: `requirements.txt`, `Dockerfile`, `README.md`, `data/`, `RC_URL`, `fetch_racecontrol_events`, `parse_rc_html`, формат кэша, cron-выражения (`00:05`, вторник `10:15`, вторник `10:30`, ежедневно `03:00`). Схема БД и зависимости не менялись. `git diff --check` — без ошибок.

## 4. Подробности по пунктам

### C1
- Конфиг additions находятся до `bot = Bot(token=TOKEN)`, поэтому отсутствие `BOT_TOKEN` завершает процесс до валидации токена aiogram.
- `validate_config()` требуется только для запуска HTTP-сервиса: отсутствие `WEBHOOK_URL` или `WEBHOOK_SECRET` → `SystemExit` с понятным текстом, нелоггируемый секрет не печатается.
- Формат секрета проверен по `^[A-Za-z0-9_-]{1,256}$`.
- В `main()` секрет передаётся и в обработчик, и в `set_webhook`; GET на `/webhook` остаётся `405` (aiogram регистрирует только POST).

### H1
- Порядок `except` соблюдён: `TelegramEntityTooLarge` (наследник `TelegramNetworkError`) до `TelegramNetworkError`; `TelegramRetryAfter`/`Forbidden`/`BadRequest`/`Migrate` до `TelegramAPIError`.
- `_is_permanent_send_error` ищет только три однозначно постоянные фразы; `message is too long` и прочие 400-е не отписывают.
- `weekly_digest` фильтрует `active = [row for row in subs if row[4]]`, обрабатывает `FLOOD_STOP` до счётчика системных сбоев; локальные/Ok ошибки сбрасывают серию.
- Отписка по-прежнему возможна только при 403 и постоянных 400 — как и в исходной логике, но без временных ошибок.

### H2
- `parse_offset("+14:01")` → `None`, `parse_offset("-12:01")` → `None`, `parse_offset("+25")` → `None`, `parse_offset("+3:75")` → `None`, `parse_offset("UTC+3")` → `180`.
- `resolve_timezone` при некорректном IANA-поясе или некорректном смещении возвращает `timezone.utc` и `UTC+0`, пишет warning; данные пользователя не перезаписываются.
- Метки отрицательных смещений исправлены: `tz_label("UTC", -330)` → `UTC-5:30` (ранее было `UTC-6:30`), что соответствует реальному `utcoffset()`.

### H4
- Broadcast получает только `daily=1` на уровне SQL, плюс считает `failed` и `unprocessed`; ответ админу: `✅ Отправлено: N; ошибок: M; не обработано: K`.
- `broadcast` не использует `safe_send`: намеренно не отписывает при 403 во время массовой рассылки (соответствует §7.4 плана).

### M6
- SQL очистки: `DELETE FROM users u ... AND NOT EXISTS (SELECT 1 FROM subscribers s WHERE s.chat_id = u.chat_id)` с параметром `$1::int`.
- Middleware стоит сразу после `dedup_middleware`; `chat_id` извлекается из `message`/`edited_message`/`callback_query`; при отсутствии `chat_id` (inline) учёт пропускается.
- Исключения БД и таймаут 250 мс глотаются и логируются, обработка апдейта продолжается; `pending` освобождается в `finally` и при отмене.

### M8
- Секрет в query полностью игнорируется; пустой/неверный заголовок → `403`; не задан `REFRESH_SECRET` → `503`.
- Состояние `_last_refresh_monotonic` и `_refresh_in_progress` меняется только после успешной авторизации; ответы не содержат секрет.

### Доработки после ревью: подписки и настройки
- `ensure_subscriber(chat_id)` — только создание записи (`INSERT INTO subscribers (chat_id) VALUES ($1) ON CONFLICT (chat_id) DO NOTHING`). Для нового чата сохраняется исходный default `daily=1`.
- `subscribe(chat_id)` — создание записи и явная активация: `INSERT ... ON CONFLICT DO NOTHING` + `UPDATE subscribers SET daily=1 WHERE chat_id=$1` внутри одного `conn.transaction()`. Если второй запрос падает, транзакция откатывается (проверено тестом).
- `unsubscribe(chat_id)` — один атомарный upsert с `daily=0` как при вставке, так и при обновлении. Промежуточного `subscribe()` и состояния `daily=1` нет; для нового чата запись создаётся сразу отписанной.
- `set_lang`, `set_tz`, `set_feedback_mode` вызывают `ensure_subscriber()`: отписавшийся пользователь (`daily=0`) остаётся отписанным; новый пользователь получает запись с исходными default-значениями (в том числе `daily=1`).
- `/subscribe` (`cmd_subscribe`) по-прежнему вызывает `subscribe()` — явная активация сохранена.

## 5. Результаты тестирования

Команды выполнялись из `D:\OpenCode\lmu-bot`:

| Проверка | Результат |
|---|---|
| `python -m py_compile bot.py` (основное окружение) | `EXIT=0` |
| `python -m unittest discover -s tests -v` (основное окружение: aiogram 3.32.0 / aiohttp 3.14.5) | **Ran 68 tests … OK**, `EXIT=0`, ~3.1 с |
| `<venv>\Scripts\python.exe -m py_compile bot.py` | `EXIT=0` |
| `<venv>\Scripts\python.exe -m unittest discover -s tests -v` (aiogram 3.13.1 / aiohttp 3.10.5 / asyncpg 0.29.0) | **Ran 68 tests … OK**, `EXIT=0`, ~3.2 с |
| `git diff --check` | `EXIT=0` |
| Блокировка внешней сети в тестах | `socket.socket.connect` перехвачен: разрешены только `127.0.0.1`/`::1`/`localhost` для aiohttp `TestServer`; все тесты прошли в обоих окружениях |

Покрытие по плану: C1-T1…T4 (с корректировкой C1-T2, см. §6), H1-T1…T8 и дополнительные (429/сеть ретраи, ошибка БД при отписке, неизвестная API-ошибка, микс локальных/системных ошибок), H2-T1…T14, H4-T1…T4, M6-T1…T5 и дополнительные (monotonic, конкуренция, LRU, pending, timeout, отмена, `/start` без дублирования), M8-T1…T7 и дополнительные (корректный сброс флага при исключении/отмене, границы 60 с, отсутствие изменения состояния при 403).

Дополнительно после ревью: 6 тестов жизненного цикла подписки (атомарность `subscribe`, откат транзакции, одиночный upsert `unsubscribe` без активации, `ensure_subscriber`, три сценария настроек с `daily=0` и новый пользователь), 4 HTTP-теста реального `SimpleRequestHandler` (отсутствующий/неправильный/правильный секрет, GET → `405`) и 1 тест параллельного HTTP `/refresh` с `_last_refresh_monotonic=0` и `now=100` → `429`/`Retry-After: 60`.

Изоляция: реальные Telegram API, Supabase/PostgreSQL, Render и `racecontrol.gg` не вызывались; лишь создан объект `Bot` с фиктивным токеном корректного формата, все внешние границы замоканы; production `.env` не импортировался; `main` запускался только с моками (включая случай fail-fast до `init_db`). Real `SimpleRequestHandler` работал только на локальном `TestServer` с замоканным `feed_raw_update`.

Тесты, требующие staging/production (C1-T5…T7, H4-T5, M6-T6/T7, M8-T8, чек-лист §14.5), **не выполнялись** — нет отдельного staging-бота/БД и прав на доступ к рабочим сервисам. Это не заявлено как успешная проверка.

Проверка SQL на реальной PostgreSQL **не выполнялась**: в системе нет `psql`/`pg_isready`/`postgres`/`initdb`/`pg_ctl`, нет сервиса и слушающего порта 5432, Docker не установлен. Локальная изолированная БД недоступна; к production Supabase подключений не было. Тесты проверяют только контракт SQL через fake pool.

## 6. Отклонения от плана и причины

1. **`resolve_timezone` в §6.1 показан как «текущая логика», но в коммите `002a342` его нет.** Фактически были `get_tzinfo` и `tz_label`. Добавлена тонкая обёртка `resolve_timezone(tz_name, offset_minutes) -> (tz, label)`; `get_tzinfo` и `tz_label` делегируют ей. Причина: фрагмент `weekly_digest` в §5.2 и требование §6.1 «получать пару одним вызовом» иначе несовместимы с исходником. Функциональность H2 сохранена полностью.
2. **C1-T2 в §4.5 ожидает `SendResult.SYSTEM` от `verify_secret`.** `verify_secret()` возвращает `bool` (проверено по установленному aiogram); в тесте ожидается `False`. Причина: опечатка в плане (подмена enum из H1).
3. **H1-T6 в §5.5 ожидает `SendResult.SYSTEM` для `TelegramEntityTooLarge`, а фрагмент кода §5.2 возвращает `LOCAL`.** Реализовано по фрагменту кода (`LOCAL`): это ошибка сообщения, а не системы; отписки нет. В тесте зафиксировано `LOCAL` с комментарием.
4. **Версии зависимостей в основном локальном окружении отличаются от пинованных:** установлены `aiogram 3.32.0` и `aiohttp 3.14.5`, тогда как `requirements.txt`/план указывают `3.13.1`/`3.10.5`. `requirements.txt` не трогался. Иерархия исключений и сигнатуры (`method, message, ...`) проверены интроспекцией; тесты создают исключения с `method=None`. После ревью создано отдельное временное venv, и весь набор тестов **успешно прогнан на заpinsованных версиях** (`aiogram 3.13.1`, `aiohttp 3.10.5`, `asyncpg 0.29.0`) — см. §5. Основное окружение не изменялось.
5. **`from enum import Enum` и `from collections import OrderedDict` оставлены в позициях, указанных во фрагментах плана** (внутри файла), а не перенесены в блок импортов — ради дословного соответствия фрагментам.
6. **`PERMANENT_SEND_ERRORS`**: удалена пустая строка внутри кортежа из фрагмента §5.2 (только форматирование).
7. **`parse_offset` дополнительно возвращает `None` для не-строк**, а `resolve_timezone` считает пустое имя пояса UTC и отклоняет `bool` как смещение (`bool` — подкласс `int`). Причина: защита от некорректных/types данных из БД; на описанные в плане входы влияния не оказывает.
8. **Ветка `fix/security-stage-1` не создана.** План рекомендовал её «предпочтительно», но пользователь запретил коммит; работа велась в `main` без коммита. Рекомендация владельцу: создать ветку перед коммитом.
9. **SQL-семантика `$1::boolean`, `$1::int * INTERVAL '1 day'`, `NOT EXISTS`, а также upsert-отписка не проверялись на реальной PostgreSQL** — fake pool проверяет только контракт запроса. Локальная изолированная тестовая БД недоступна (нет бинарников PostgreSQL, сервиса, порта 5432 и Docker), поэтому пункт 9 ревью выполнен быть не смог; причина зафиксирована в §5. К production Supabase подключений не было.
10. **Доработки подписок после ревью вышли за исходный текст плана, но не за его границы:** добавлены `ensure_subscriber()` и транзакция в `subscribe()`, `unsubscribe()` переписан на одиночный upsert, три функции настроек переведены с `subscribe()` на `ensure_subscriber()`. Схема БД, зависимости и архитектура не менялись; это ответ на замечания ревью, а не самовольное расширение этапа.

## 7. Оставшиеся риски

- При забытом `WEBHOOK_SECRET` в Render приложение упадёт с `SystemExit` до старта (преднамеренный fail-fast); требуется добавить env **до** деплоя кода.
- Тесты прошли и на aiogram 3.32.0/aiohttp 3.14.5, и на заpinsованных aiogram 3.13.1/aiohttp 3.10.5; риск расхождения версий снят. Транзитивные зависимости в venv подобраны pip по ограничениям `requirements.txt` (например, pydantic 2.9.2), то есть не все версии зафиксированы явно.
- SQL выполнялся только на fake pool. На реальной PostgreSQL не проверены `$1::boolean`, `$1::int * INTERVAL '1 day'`, `NOT EXISTS` и новый upsert `ON CONFLICT ... DO UPDATE SET daily=0` — требуется staging-БД.
- Изменение пути отписки/настроек требует отдельной проверки на staging: убедиться, что `/unsubscribe` и настройки не включают `daily` обратно, а `/subscribe` по-прежнему активирует.
- `ZoneInfo` зависит от системной tzdata в `python:3.11-slim`; наличие в Render не проверено. Зависимость `tzdata` добавлять нельзя без отдельного решения.
- Ретраи H1 могут увеличить длительность дайджеста; breaker на 10 системных сбоях и `FLOOD_STOP` смягчают, но поведение под реальной нагрузкой не проверялось.
- M8: легитимный повтор чаще 60 с получит `429`; внешний cron должен понимать `Retry-After` и заголовок. Старый GET+query перестанет работать.
- M6: таблица `subscribers` больше не уменьшается автоматически; in-memory `_last_activity` ограничен 50k, `_activity_pending` — 32. Inline-запросы не обновляют `last_seen` по замыслу плана.
- Откат кода вернёт уязвимый webhook без секрета и удаление подписчиков — держать откат минимально долго.
- Staging-проверки и наблюдение 24–48 ч не выполнялись; нет подтверждения отсутствия регрессий в реальном окружении.

## 8. Необходимые ручные действия перед деплоем (владелец, после ревью)

1. Создать ветку (рекомендация) и закоммитить изменения — **исполнителем не делалось**.
2. Снять baseline §3: записать `COUNT(*) FROM subscribers`, `COUNT(*) FILTER (WHERE daily=1)`, `COUNT(*) FROM users`; выгрузить `chat_id,daily` в защищённый файл **вне репозитория**.
3. Сгенерировать локально `WEBHOOK_SECRET` (`python -c "import secrets; print(secrets.token_urlsafe(32))"`) и новый `REFRESH_SECRET`; добавить/обновить их в Render Environment **до** деплоя кода. Секреты не публиковать.
4. Проверить в Render Shell: `python -c "from zoneinfo import ZoneInfo; print(ZoneInfo('Europe/Kyiv'))"`.
5. Проверить внешний cron: перевести на `POST https://<app>.onrender.com/refresh` с заголовком `X-Refresh-Token`, таймаут ≥ 300 с; старый GET-вызов отключить на время перехода. Если cron нет — не создавать.
6. На отдельной изолированной PostgreSQL (не Supabase) прогнать SQL-проверки: фильтр `all_subscribers(only_daily=True)`, `unsubscribe` (включая новый чат), `cleanup_inactive(0)` — локальной БД на машине нет.
7. Провести staging-чек-лист §14.5 на отдельном боте и отдельной БД/схеме: `/start`, `/next`, `/schedule`, `/tz ±`, `/subscribe`/`/unsubscribe`, `/broadcast`, `cleanup_inactive(0)`, HTTP-матрицу `/refresh`, поддельный POST `/webhook`, дайджест с «плохой» записью. Дополнительно проверить, что смена языка/пояса/feedback у пользователя с `daily=0` не включает подписку, а у нового пользователя создаёт активную запись, и что `/subscribe` всё ещё активирует.
8. После деплоя: проверить логи (нет `SystemExit`/traceback), `getWebhookInfo`, поддельный POST → `401`, HTML-маршруты; затем наблюдать 24–48 ч за `daily=1` и логами `unsubscribing`.
9. Проверить rollback-план и доступность предыдущего деплоя в Render.

**Запрет соблюдён:** не выполнялись commit, push, deploy, запросы к production Supabase/Telegram API/Render, изменение зависимостей, схемы БД, расписания, парсера и пользовательских данных.

## 9. Итоговый `git status`

```
 M bot.py
?? FIX_PLAN_STAGE_1.md
?? FIX_REPORT_STAGE_1.md
?? data/rc_schedule.json
?? graphify-out/
?? qr.png
?? test.ics
?? tests/
```

Изменения не закоммичены. Посторонние untracked-файлы (`data/rc_schedule.json`, `graphify-out/`, `qr.png`, `test.ics`, `FIX_PLAN_STAGE_1.md`) не удалялись и не изменялись. Ожидается повторное ревью.

## 10. Статус пунктов после ревью ChatGPT

| Пункт | Статус | Комментарий |
|---|---|---|
| 1. Разделить создание записи и активацию; атомарная отписка без промежуточной активации | ✅ | `ensure_subscriber`, транзакция в `subscribe`, одиночный upsert в `unsubscribe`; тесты на транзакцию/откат/отсутствие `daily=1` |
| 2. Настройки не активируют `daily=0`, новые пользователи — как раньше | ✅ | `set_lang`/`set_tz`/`set_feedback_mode` → `ensure_subscriber`; `ON CONFLICT DO NOTHING` сохраняет default `daily=1` для новых |
| 3. Регрессионные тесты сценариев | ✅ | 6 новых тестов в `SubscriptionLifecycleTests` |
| 4. Локальные HTTP-тесты реального `SimpleRequestHandler` | ✅ | 4 теста на `TestServer`: нет/неверный/верный секрет + GET `405`; обработка апдейтов замокан через `feed_raw_update` |
| 5. Параллельный refresh >60 с → `429` | ✅ | `RefreshParallelHttpTests.test_parallel_request_after_60s_returns_429` |
| 6. Отдельное venv Python 3.11 с зависимостями из `requirements.txt` | ✅ | `C:\Users\savac\AppData\Local\Temp\opencode\lmu-stage1-venv`; основное окружение и файл не тронуты |
| 7. Полный прогон на зафиксированных версиях | ✅ | 68 тестов OK в venv с aiogram 3.13.1/aiohttp 3.10.5/asyncpg 0.29.0; `py_compile` OK |
| 8. PostgreSQL-проверки при наличии локальной изолированной БД | ⚠️ Не выполнено | Нет psql/сервиса/порта 5432/Docker; причина в §5; без подключения к Supabase |
| 9. Обновление отчёта | ✅ | Настоящая редакция `FIX_REPORT_STAGE_1.md` |

Итог: доработки внесены точечно, ранее принятая реализация C1/H1/H2/H4/M6/M8 не переписывалась. Commit, push и deploy не выполнялись.
