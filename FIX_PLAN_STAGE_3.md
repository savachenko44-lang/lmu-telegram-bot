# FIX_PLAN_STAGE_3 — LMU Schedule Bot, редакция 3

> **Адресат:** владелец проекта, независимый ревьюер ChatGPT, исполнитель Stage 3.
> **Категория:** планирование. Код, тесты, зависимости, БД, инфраструктура и production в этой задаче **не изменяются**.
> **База:** `D:\OpenCode\lmu-bot`, ветка `fix/stage-1-3`, HEAD `96f7223de2ee33a31b96c609b3556affd3fec3e3`.
> **Редакция 3** исправляет конкретные ошибки редакции 2 и добавляет требование владельца о ручном возобновлении рассылки через админ-панель.

---

## 0. Проверка состояния

| Проверка | Факт |
|---|---|
| Директория | `D:\OpenCode\lmu-bot` |
| Ветка | `fix/stage-1-3` |
| HEAD | `96f7223de2ee33a31b96c609b3556affd3fec3e3` |
| git status | `?? FIX_PLAN_STAGE_3.md` и прежние посторонние файлы |
| Stage 1/2 | закоммичены; 129 тестов зелёные в двух окружениях |
| Commit/push/deploy/reset/checkout | не выполнялись |

---

## 1. Источники и ограничение по аудиту

Исходный аудит недоступен. Из `FIX_PLAN_STAGE_1.md` известны `H9` (ретраи БД) и перечень `M9–M14`. Точные формулировки M9/M10/M12/M14 запрошены у владельца (вопрос №1). В остальном план опирается на решения владельца и остаточные риски Stage 1/2; не выдумываются отсутствующие пункты аудита.

---

## 2. Анализ актуального кода

| Область | Строки | Проблема |
|---|---|---|
| `init_db()` | `498–532` | одно подключение, нет бюджетов/классификации/закрытия частичного пула |
| `main()` | `2169–2209` | нет shutdown; web, Telegram, DB_POOL, `_inflight_task`, `startup_task` не закрываются |
| Control/snapshot | `380–494` | FS-файл и in-memory флаги; нет персистентного снимка |
| `weekly_cycle()` | `1194–1233` | нет персистентной защиты и стабильных id |
| `weekly_digest()` | `2006–2102` | результат отправки не фиксируется; нет receiving-state, lease, send_started_at |
| `safe_send()` | `1962–2004` | внутренние ретраи при таймауте могут дублировать доставку |
| Health | `2105–2166`, `1721–1844` | `/metrics` публичен; нет единого контракта и canary-тестов |

Сохраняются Stage 1/2: добровольная подписка (`535–572`), `all_subscribers(only_daily=True)` (`581–592`), webhook secret, POST `/refresh` + header, тексты сообщений, `/next`/`/schedule`, строгий парсинг, atomic cache, график 00:25/10:25/10:30–16:25.

---

## 3. Схема БД Stage 3

### 3.1. Таблицы

```sql
CREATE TABLE IF NOT EXISTS lmu_schedule_state (
    id                    INTEGER PRIMARY KEY CHECK (id = 1),
    snapshot_id           UUID NOT NULL,
    events                JSONB NOT NULL,
    composition_signature TEXT NOT NULL,
    times_signature       TEXT NOT NULL,
    load_started_at       TIMESTAMPTZ NOT NULL,
    load_finished_at      TIMESTAMPTZ NOT NULL,
    stored_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    source                TEXT NOT NULL DEFAULT 'racecontrol'
);

CREATE TABLE IF NOT EXISTS lmu_week_state (
    week_key               TEXT PRIMARY KEY,
    control_signature      TEXT,
    control_captured_at    TIMESTAMPTZ,
    control_state          TEXT NOT NULL DEFAULT 'missing'
        CHECK (control_state IN ('missing','valid','error')),
    control_error_at       TIMESTAMPTZ,
    snapshot_id            UUID,
    confirmed_snapshot     JSONB,
    snapshot_hash          TEXT,
    composition_signature  TEXT,
    times_signature        TEXT,
    load_started_at        TIMESTAMPTZ,
    load_finished_at       TIMESTAMPTZ,
    schedule_stored_at     TIMESTAMPTZ,
    confirmed_at           TIMESTAMPTZ,
    send_started_at        TIMESTAMPTZ,
    send_completed_at      TIMESTAMPTZ,
    recipients_frozen_at   TIMESTAMPTZ,
    final_alert_sent_at    TIMESTAMPTZ,
    manual_hold            BOOLEAN NOT NULL DEFAULT FALSE,
    service_version        TEXT,
    attempt_count          INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_retry_at          TIMESTAMPTZ,
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS lmu_week_recipient (
    week_key     TEXT NOT NULL REFERENCES lmu_week_state(week_key) ON DELETE CASCADE,
    chat_id      BIGINT NOT NULL,       -- без FK: история сохраняется при удалении подписчика
    status       TEXT NOT NULL CHECK (status IN
                 ('pending','sending','sent','deferred','failed','uncertain','skipped')),
    attempt_id   UUID,
    owner_id     TEXT,
    lease_until  TIMESTAMPTZ,
    attempts     INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    claimed_at   TIMESTAMPTZ,
    finished_at  TIMESTAMPTZ,
    message_hash TEXT,
    error_code   TEXT,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (week_key, chat_id)
);

CREATE TABLE IF NOT EXISTS lmu_job (
    job_id      TEXT PRIMARY KEY,
    week_key    TEXT REFERENCES lmu_week_state(week_key) ON DELETE CASCADE,
    kind        TEXT NOT NULL CHECK (kind IN
                 ('daily_update','weekly_cycle','weekly_digest','weekly_retry','digest_resume','reconcile')),
    run_at      TIMESTAMPTZ NOT NULL,
    state       TEXT NOT NULL DEFAULT 'planned'
        CHECK (state IN ('planned','running','completed','expired','abandoned')),
    attempt_id  UUID,
    owner_id    TEXT,
    lease_until TIMESTAMPTZ,
    payload     JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS lmu_schema_meta (
    version    INTEGER PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS lmu_control_capture (
    week_key    TEXT PRIMARY KEY,
    started_at  TIMESTAMPTZ NOT NULL,
    status      TEXT NOT NULL CHECK (status IN ('in_progress','committed','failed')),
    completed_at TIMESTAMPTZ,
    attempt_id  UUID,
    owner_id    TEXT
);

CREATE TABLE IF NOT EXISTS lmu_admin_notification (
    week_key    TEXT NOT NULL REFERENCES lmu_week_state(week_key) ON DELETE CASCADE,
    kind        TEXT NOT NULL CHECK (kind IN ('cycle_start_failed','partial_digest','final_alert')),
    state       TEXT NOT NULL CHECK (state IN ('pending','reserved','delivered','uncertain')),
    attempt_id  UUID,
    owner_id    TEXT,
    lease_until TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (week_key, kind)
);

CREATE INDEX IF NOT EXISTS idx_lmu_job_due
    ON lmu_job (state, run_at) WHERE state IN ('planned','expired');
CREATE INDEX IF NOT EXISTS idx_lmu_recipient_pending
    ON lmu_week_recipient (week_key, status) WHERE status IN ('pending','sending','deferred');
CREATE INDEX IF NOT EXISTS idx_lmu_week_retry
    ON lmu_week_state (next_retry_at) WHERE send_completed_at IS NULL;
```

- `snapshot_id` связывает все метаданные одного снимка; `confirmed_snapshot` хранит сами данные, `snapshot_hash` — контрольную сумму.
- `load_started_at`/`load_finished_at` сохраняются для повторной проверки weekly gate после перезапуска.
- `manual_hold` и `service_version` нужны для безопасного отката/повторного перехода.
- `expired` — задача с истёкшим lease, подлежит повторному захвату; `abandoned` — окончательно просроченная/закрытая задача.
- `chat_id` в `lmu_week_recipient` не имеет FK к `subscribers`: удаление подписчика не удаляет историю. Перед созданием/schema проверкой подтверждаем фактический тип `subscribers.chat_id` (`BIGINT PRIMARY KEY`) и уникальность.
- History retention 90 дней, но не удаляются активные (`send_completed_at IS NULL`), доступные для ручного восстановления и не `abandoned` циклы; истёкшие циклы переводятся в `abandoned` для прекращения накопления.

### 3.2. RLS и привилегии

- `ALTER TABLE lmu_* ENABLE ROW LEVEL SECURITY`.
- Явно `REVOKE ALL ... FROM PUBLIC, anon, authenticated`; проверить `information_schema.role_table_grants` на унаследованные права.
- Одних GRANT недостаточно: если роль приложения не `BYPASSRLS`/не service_role, нужны политика `FORCE ROW LEVEL SECURITY` и явная политика для роли приложения. Фактическую роль и её RLS-поведение владелец проверяет отдельно (вопрос №3); в SQL и отчётах нет паролей/DSN/токенов.
- Стартовая проверка сверяет версию `lmu_schema_meta`, наличие колонок/типов/CHECK/индексов; при расхождении — fail-fast.

### 3.3. Миграция

Отдельный SQL-файл создаётся на этапе реализации; DDL идемпотентны; пользовательские таблицы не изменяются. Production-миграцию выполняет владелец вручную после ревью и резервного копирования. Приложение не выполняет миграцию принудительно при каждом старте.

---

## 4. H9 — инициализация PostgreSQL с бюджетом

### 4.1. Классификация ошибок (проверено для asyncpg 0.29.0)

Существуют: `asyncpg.exceptions.PostgresConnectionError`, `ConnectionDoesNotExistError`, `TooManyConnectionsError`, `InvalidPasswordError`, `InvalidCatalogNameError`. **Не существует** `ConnectionTimeoutError` — использовать только проверенные классы плюс `asyncio.TimeoutError` и `OSError`.

```python
TRANSIENT_DB_ERRORS = (
    asyncpg.exceptions.PostgresConnectionError,
    asyncpg.exceptions.ConnectionDoesNotExistError,
    asyncpg.exceptions.TooManyConnectionsError,
    asyncio.TimeoutError,
    OSError,
)
DB_INIT_MAX_ATTEMPTS = 5          # верхняя граница, не обязательное число
DB_INIT_TOTAL_BUDGET = 31.0       # общий бюджет на все попытки и задержки
DB_INIT_ATTEMPT_TIMEOUT = 10.0    # потолок одной попытки
DB_INIT_BACKOFF = (1, 2, 4, 8)    # максимум четыре задержки
```

- Каждая попытка и каждый backoff ограничиваются оставшимся бюджетом: `timeout = min(DB_INIT_ATTEMPT_TIMEOUT, budget_left)`, `sleep = min(backoff[i], budget_left)`.
- При пяти попытках по 10 с и четырех задержках 1/2/4/8 максимум 65 с, поэтому объявленный бюджет 31 с обрывает раньше; пять попыток — граница, а не цель.
- Permanent ошибки (`InvalidPasswordError`, `InvalidCatalogNameError`, ошибки DDL) — сразу fail-fast.
- `CancelledError` пробрасывается; shutdown signal handler работает и во время retry.
- Частично созданный пул закрывается с собственным `asyncio.wait_for(..., timeout=min(5, budget_left))`.
- HTTP стартует только после готовности БД; контракт принят владельцем как рекомендуемый (вопрос №4 закрыт). После старта `/healthz` отражает **фактическую** доступность БД через короткий `SELECT 1`, а не только наличие `DB_POOL`.

### 4.2. Тесты и критерии

H9-T1 transient success; T2 permanent без повторов; T3 бюджет 31 с; T4 четыре задержки максимум; T5 CancelledError; T6 partial pool close; T7 health после старта/pri падении DB; T8 нет секретов в логах.

---

## 5. Атомарная публикация расписания и контрольной подписи

### 5.1. Два разных действия

1. **Обычная публикация расписания** — сохраняет последнее корректное расписание в `lmu_schedule_state`, технические signature/load times в `lmu_week_state`, но **не трогает** `confirmed_snapshot`, `snapshot_hash`, `confirmed_at`, `snapshot_id` и любые метаданные подтверждённого недельного снимка.
2. **Подтверждение недельного снимка** — отдельная транзакция, которая связывает `snapshot_id`, `confirmed_snapshot`, `snapshot_hash`, `composition_signature`, `times_signature`, `confirmed_at`, `load_started_at`, `load_finished_at` с одним и тем же снимком.

### 5.2. Исправление INSERT/UPDATE

В редакции 2 ограничение применялось только к `ON CONFLICT DO UPDATE`, поэтому `INSERT` мог создать `valid control` после 10:00. В редакции 3 оба пути используют одно вычисленное условие на **фактическое время публикации**:

```text
published_at = clock_timestamp()  -- после ожидания блокировок, не NOW() tx start
tue          = Tuesday 00:00 UTC недели published_at
prev_tue_1000 = tue - 7 дней + 10 часов
tue_1000      = tue + 10 часов
can_capture   = published_at >= prev_tue_1000 AND published_at < tue_1000
```

- `INSERT ... VALUES (..., CASE WHEN can_capture THEN 'valid' ELSE 'missing' END ...)` — при этом INSERT не создавать valid control.
- `ON CONFLICT DO UPDATE SET control_signature = CASE WHEN can_capture THEN EXCLUDED... ELSE old END`.
- Дополнительно `WHERE EXCLUDED.load_finished_at >= lmu_week_state.load_finished_at` в `DO UPDATE`: более свежая запись не перезаписывается устаревшим параллельным обновлением.
- Все поля снимка обновляются только вместе с одним `snapshot_id`; при несовпадении id запись отвергается.

### 5.3. Несохранённая успешная загрузка до порога

Атомарность гарантирует только отсутствие частичной публикации. Если загрузка до 10:00 прошла успешно, но транзакция не закоммичена (сбой/перезапуск/недоступность БД), в БД остаётся последняя закоммиченная control. После рестарта:
- gate доверяет только строке с `control_state='valid'`, правильным `week_key`, корректным `captured_at` в интервале [prev Tue 10:00, current Tue 10:00) и сохранёнными `load_started_at/load_finished_at`;
- некоммиченные данные не используются ни при каких обстоятельствах;
- если свежая control отсутствует — неделя не подтверждается, рассылка не отправляется, один алерт по завершении окна.
- Остаётся осознанный риск: невозможность отличить «новая composition была, но не зафиксирована» от «новой composition не было»; система ведёт себя консервативно по последнему закоммиченному состоянию.

### 5.4. Контроль после вторника 10:00 и отметка начала обновления

- Для целевого вторника `T` допустимый интервал захвата control: `[T − 7 дней 10:00 UTC; T 10:00 UTC)`. После вторника 10:00 UTC control собирается для следующего вторника `T+7`: `week_key` = дата `T+7`; `captured_at` = фактическое время публикации. Текущий цикл и его control после 10:00 не изменяются.
- Перед сетевой загрузкой control делается персистентная отметка в `lmu_control_capture`: `status='in_progress'`, `started_at=clock_timestamp()`, `attempt_id`, `owner_id`. Если БД недоступна и отметка не записана, авторитетное обновление control **не начинается**.
- Успешный коммит публикации переводит отметку в `committed`; ошибка/отмена — в `failed`. При старте/reconcile запись `in_progress` или `failed` без соответствующего закоммиченного control запрещает автоматически доверять старой подписи: gate возвращает false до повторной успешной публикации в допустимом окне.
- Старая control после перезапуска не считается достоверной автоматически, если незавершённая отметка относится к тому же целевому циклу. Это не устраняется одной атомарностью (вопрос владельцу №5: принять консервативную политику).

---

## 6. Заморозка получателей и резервирование

### 6.1. send_started_at — только первый переход

В редакции 2 `INSERT` получателей выполнялся даже если `UPDATE send_started_at` не изменил строку. Исправление — один атомарный CTE:

```sql
WITH claimed AS (
    UPDATE lmu_week_state
       SET send_started_at = clock_timestamp(),
           recipients_frozen_at = clock_timestamp(),
           service_version = $version,
           updated_at = NOW()
     WHERE week_key = $week_key
       AND confirmed_at IS NOT NULL
       AND send_completed_at IS NULL
       AND send_started_at IS NULL
       AND manual_hold = FALSE
       AND clock_timestamp() >= $allow_at AND clock_timestamp() < $window_end
     RETURNING week_key
)
INSERT INTO lmu_week_recipient(week_key, chat_id, status)
SELECT c.week_key, s.chat_id, 'pending'
  FROM claimed c
  CROSS JOIN subscribers s
 WHERE s.daily = 1
ON CONFLICT (week_key, chat_id) DO NOTHING;
```

- Вставка получателей возможна **только** если `UPDATE` вернул строку (первый переход `NULL → timestamp`).
- Повторный вызов не добавляет новых подписчиков; проверить `RETURNING` и отсутствие строк в `claimed`.
- Гейт, завершённый цикл и окно проверены внутри этой же операции.
- Перед каждой отправкой повторно проверять `daily=1`; между проверкой и сетевым вызовом возможна небольшая гонка — это документируется, а не устраняется обещанием атомарности.

### 6.2. Резервирование получателя

```sql
UPDATE lmu_week_recipient
   SET status='sending', attempt_id=$attempt_id, owner_id=$owner_id,
       lease_until=clock_timestamp() + INTERVAL '2 minutes',
       attempts=attempts+1, claimed_at=clock_timestamp(), updated_at=NOW()
 WHERE week_key=$week_key AND chat_id=$chat_id
   AND status IN ('pending','deferred')
   AND (lease_until IS NULL OR lease_until < clock_timestamp())
 RETURNING chat_id;
```

- Транзакция закрывается до `bot.send_message()`.
- Перед резервированием проверять: действующее владение `lmu_job` по `job_id`/`attempt_id`/`lease_until`, статус цикла, `manual_hold`, разрешённое окно текущего или ручного режима и лимит попыток. Устаревший воркер не может зарезервировать получателя.
- Фиксация результата условна: `WHERE attempt_id=$attempt_id AND status='sending'`; старый воркер не может изменить более свежую попытку.
- Lease получателя продлевается перед ожидаемо долгим вызовом; при истёкшем lease статус → `uncertain`, автоматический повтор запрещён.
- Переходы статусов и safe_send: как в редакции 2 (pending → sending → sent/deferred/failed/uncertain/skipped); для weekly `retries=0`/`strict_once`, остальные гарантии Stage 1 сохраняются.

### 6.3. Задачи и lease

- Lease задания 3 мин может истечь во время длинной рассылки: heartbeat `UPDATE lmu_job SET lease_until=clock_timestamp()+... WHERE job_id=$id AND attempt_id=$attempt_id AND state='running' AND lease_until > clock_timestamp()`. Heartbeat не восстанавливает уже истёкший lease; такой task переводится в `expired` и может быть захвачен заново только с новым `attempt_id`.
- Устаревший воркер не может резервировать получателей, менять `confirmed_snapshot` или создавать повторы: все операции проверяют `owner_id`/`attempt_id` и действующее владение.
- `expired` — задача с истёкшим lease, доступна для повторного захвата; `abandoned` — окончательно закрытая просроченная задача. Не смешивать.
- Максимум 4 попытки на получателя; интервалы 1/5/15 мин с учётом Telegram `RetryAfter` (если больше — планировать на `now + retry_after`, только до 16:25).
- Reconcile не запускает weekly cycle до вторника 10:25 UTC; не создаёт новую цепочку, если `lmu_job` с таким `job_id` уже есть.

---

## 7. Ручное управление недельной рассылки через админ-панель

### 7.1. Два режима

| Режим | Условие | Источник получателей |
|---|---|---|
| `manual_start` | `send_started_at IS NULL` — автоматическая рассылка вообще не начиналась | формируется заново из актуальных `daily=1` в момент подтверждения |
| `manual_resume` | `send_started_at IS NOT NULL AND send_completed_at IS NULL` — рассылка частичная | только ранее замороженный список `lmu_week_recipient` |

Оба режима доступны после окончания автоматического окна **16:25 UTC** и до следующего вторника **10:00 UTC**. Полностью завершённая рассылка (`send_completed_at IS NOT NULL`) повторно не запускается ни в одном режиме. Автоматическое окно 10:30–16:25 UTC остаётся без изменений.

Явно различаются два gate:

- **автоматический** — `weekly_cycle` во вторник 10:25–16:25 UTC, без admin;
- **ручной** — после 16:25 UTC до следующего вторника 10:00 UTC, только по явному admin-подтверждению, с теми же проверками состава, control-подписи, актуальности и будущих стартов.

`week_key` вычисляется для целевого цикла: до следующего вторника 10:00 UTC используется ключ текущей гоночной недели; ровно в 10:00 начинается новый цикл с новым ключом, и старые кнопки становятся недействительными.

### 7.2. Кнопки и callbacks

| callback_data | Назначение |
|---|---|
| `admin:digest_status` | показать состояние недели и агрегированные счётчики |
| `admin:digest_start` | запросить подтверждение ручного первоначального запуска |
| `admin:digest_start_confirm` | выполнить ручной первоначальный запуск |
| `admin:digest_resume` | запросить подтверждение ручного возобновления частичной рассылки |
| `admin:digest_resume_confirm` | выполнить ручное возобновление |

Сообщение содержит `week_key`, режим, счётчики (sent/deferred/pending/uncertain/skipped/failed), время закрытия автоматического окна. Без chat_id и текста личных сообщений.

### 7.3. Fail-closed и общее резервирование

- `ADMIN_CHAT_ID` обязан быть задан и совпадать с `callback.from_user.id`; при отсутствии — молчаливый отказ.
- Требуется явное подтверждение: отдельный confirm callback с тем же `week_key`, режимом и `snapshot_id`, привязанный к одноразовому `confirm_token`. Старые кнопки или кнопки другой недели не запускают новый цикл и не меняют режим.
- Параллельные нажатия защищены `lmu_job` (`kind='digest_resume'`) и условное резервирование `sending`; вторая кнопка получает «Рассылка уже выполняется».
- Отправляются только `pending` и доказуемо безопасные `deferred`; `sent`, `uncertain`, `failed`, `skipped` не повторяются.
- Перед каждой отправкой повторно проверять `daily=1` и актуальность подтверждённого снимка; новых подписчиков в начатый цикл не добавлять.
- Общий механизм `attempt_id`/lease из §6; прогресс показывается администратору агрегированными счётчиками.

### 7.4. `manual_start`: отдельная процедура подтверждения после 16:25

- Использовать уже закоммиченную control-подпись текущей недели с `control_state='valid'` и `captured_at` в интервале [предыдущий вторник 10:00 включительно, текущий вторник 10:00 исключительно). После 10:00 control нельзя создавать или изменять.
- По явному подтверждению администратора выполнить принудительную загрузку, пройти **все** проверки weekly gate Stage 2: время start/finish, различие `composition_signature`, корректную подпись, актуальные будущие старты, корректный `week_key`.
- Обновить `confirmed_snapshot`, `snapshot_hash`, composition/times signature, `confirmed_at`, `load_started_at`, `load_finished_at` и новый `snapshot_id` в одной транзакции; непубликованные данные не использовать.
- Администратор не может обойти gate или подтвердить неделю одним нажатием: кнопка лишь запускает ту же проверку с ручным `reason`.
- После подтверждения сформировать список получателей через атомарную процедуру §6.1 с пометкой ручного режима. Если подтверждения нет — безопасный отказ.
- Ручной gate — отдельная функция/ветка с `reason='manual_confirm'`, но с тем же набором проверок, что и автоматический; админ не может обойти проверки.
- Разрешённое время ручного gate — 16:25 UTC текущего вторника до следующего вторника 10:00 UTC включительно с корректным пересчётом `week_key`.

### 7.5. `manual_resume`: частичная рассылка

- Использовать только замороженный список `lmu_week_recipient` для того же `week_key`; не добавлять новых подписчиков.
- Допустимы только `pending` и доказуемо безопасные `deferred`; terminal statuses исключены.
- Повторно проверить подтверждённый снимок, future starts, `daily=1`, текущее время в ручном окне.
- Если снимок устарел, разрешить принудительное обновление расписания с обязательной проверкой соответствия **ранее подтверждённому недельному составу**; замороженный список получателей и вся история отправок сохраняются. Частичная рассылка не переводится в `manual_start`.
- Безопасные `deferred`-повторы учитывают Telegram `RetryAfter`, лимит попыток и границы именно ручного окна, а не только автоматического 16:25.
- Завершение: `send_completed_at`, один итоговый алерт с агрегированными счётчиками.

### 7.6. Понятные ответы администратора

| Ситуация | Ответ |
|---|---|
| Нет получателей в подходящих статусах | «Нет получателей для возобновления» |
| Активная рассылка | «Рассылка уже выполняется», без запуска второй |
| Рассылка завершена | «Рассылка уже завершена; повторный запуск запрещён» |
| Устаревшее/неподтверждённое расписание | «Снимок не актуален/не подтверждён; новых отправок нет» |
| Отсутствует control текущей недели | «Контрольная подпись недоступна; ручной запуск невозможен» |
| БД недоступна | «База данных недоступна; попробуйте позже», без traceback |
| Не авторизованный пользователь | молчаливый отказ, fail-closed |
| После 16:25 | «Автоматическое окно закрыто; ручное управление доступно до следующего вторника 10:00» |

Интерфейс обычных пользователей не изменяется.

### 7.7. Отложенное уведомление администратора

Если к 16:25 UTC автоматическая рассылка не началась (`send_started_at IS NULL`) или завершилась частично, администратор обязан получить уведомление с кнопкой, соответствующей состоянию:

| Состояние цикла | Кнопки |
|---|---|
| рассылка не начиналась | «Запустить рассылку вручную», «Статус рассылки» |
| рассылка частичная | «Возобновить рассылку», «Статус рассылки» |
| рассылка завершена | только «Статус рассылки» |

Если в момент 16:25 Render, Supabase или Telegram недоступны, startup/reconcile после восстановления обнаруживает незавершённый цикл и создаёт/продолжает ожидающее уведомление из БД.

Состояние уведомления хранится персистентно в `lmu_admin_notification`: `pending` → `reserved` (attempt_id/lease) → `delivered` только после подтверждения Telegram. Неудачная попытка до подтверждения — `pending` с ограниченным повтором; неопределённый результат — `uncertain`, без обещания exactly-once. Не отмечать delivered до ответа Telegram.

Если ручное окно уже закрыто (после следующего вторника 10:00), отправляется информационное уведомление **без** кнопки запуска/возобновления просроченной рассылки.

---
## 8. Shutdown и алерты

1. Установить `shutting_down=True`: новые cron/reconcile/HTTP refresh и отправки запрещены. Signal handlers работают и во время H9 retry.
2. Остановить scheduler и планирование новых задач.
3. Остановить приём HTTP: `site.stop()`, `runner.cleanup()`; aiogram cleanup должен завершить webhook background tasks **до** закрытия `bot.session`.
4. Дождаться активных задач в пределах общего бюджета 25 с (включая все этапы): `_inflight_task`, `startup_task`, webhook tasks, APScheduler jobs. При необходимости контролируемо отменить.
5. Незавершённую `sending` переводить в `deferred` только при доказательстве, что сетевой вызов не начинался; иначе — `uncertain`.
6. Закрыть Telegram session и DB_POOL последними.
7. Итоговый алерт резервируется атомарно через `final_alert_sent_at IS NULL` в транзакции. Если Telegram/БД полностью недоступны, доставка алерта не гарантируется; компромисс между дублем и пропуском описан в §6.2.

---

## 9. Health и безопасность

- `GET /` — простой keep-alive `200 "ok"`, без скрапа и запуска недельного цикла.
- `GET /healthz` — whitelist: `status`, `db_ready` (реальный `SELECT 1` после старта), `scheduler_running`, `shutting_down`, `last_update_at`, `uptime_seconds`.
- `GET /metrics` — только `X-Refresh-Token`, `hmac.compare_digest`, query-токен игнорируется; сохранить старые ключи; подписи убрать; добавить `reason/outcome/count/finished_at/error_code`.
- Admin health/уведомления — агрегированные счётчики, без chat_id и персональных данных.
- Canary-тест на секреты в ответах/логах.

---

## 10. Безопасный откат

- Откат кода **не удаляет** `lmu_*`; previous code не читает персистентную историю и может повторить рассылку в следующий вторник.
- Процедура: откат строго вне вторничного окна; до отката установить `lmu_week_state.manual_hold=TRUE` и отметить задачи `abandoned`, но **не полагаться только на эти таблицы**: предыдущий код не читает `manual_hold` и всё равно создаст свой собственный cron `weekly_digest` во вторник 10:30.
- Реальный способ отключения автоматической рассылки при откате — остановить/exclude инстанс сервиса (не запускать прежний код) до повторного перехода на Stage 3. Если сервис обязан работать, разворачивается минимальный совместимый commit с отключённым weekly job — это не чистый откат и требует отдельного согласования.
- Перед следующим вторником 10:00 либо повторно перейти на Stage 3, либо явно снять hold владельцем после проверки. При повторном переходе Stage 3 **не восстанавливает автоматически** циклы, которые могли обслуживаться прежней версией: проверяются `service_version`, `manual_hold` и `abandoned`, а при сомнении требуется явное подтверждение владельца.
- Ротация `REFRESH_SECRET` перед финальным деплоем обязательна; `WEBHOOK_SECRET` должен быть задан. Старый вторничный `GET /refresh?token=...` отключается владельцем после успешного перехода; `GET /` каждые 10 мин сохраняется.

---

## 11. Локальная PostgreSQL без Docker

- На этапе реализации сначала проверить `psql`, `initdb`, `pg_ctl` в PATH.
- Если PostgreSQL отсутствует: предложить владельцу установку или portable-распаковку в отдельный каталог; системные службы без согласования не ставить.
- Использовать отдельную тестовую БД и учётные данные через `LMU_TEST_DATABASE_URL`.
- Тест перед подключением проверяет, что URL не указывает на production-хост/порт Supabase; при подозрении — skip с явной причиной.
- Реальная PostgreSQL обязательна для финальной приёмки; без неё integration-результат честно «не выполнено».

---

## 12. Тестовый план

### 12.1. Сохранение существующих

129 тестов Stage 1/2 сохраняются. Адаптация допускается только при изменении внутреннего интерфейса и с описанием причины в отчёте; проверки безопасности, добровольной подписки и пользовательских сообщений не удаляются.

### 12.2. Unit (stdlib unittest)

Добавить сценарии:

- INSERT control после 10:00 при отсутствии записи не создаёт `valid`;
- `confirmed_snapshot` и `snapshot_hash` соответствуют одному `snapshot_id`;
- устаревший параллельный update не перезаписывает свежее расписание;
- повторная заморозка получателей не добавляет новых подписчиков;
- подписчик, добавленный после `recipients_frozen_at`, не включается;
- истечение lease задания и получателя; устаревший воркер не меняет состояние;
- общий бюджет H9 31 с, 5 попыток/4 задержки, отсутствующий `ConnectionTimeoutError` не используется;
- ручной первоначальный запуск и возобновление; повторное нажатие кнопки;
- неавторизованный пользователь и отсутствующий `ADMIN_CHAT_ID`;
- ручное управление после 16:25 и попытка прошлой недели;
- отсутствие подтверждённого расписания и устаревший снимок;
- отписка перед отправкой; исключение `sent`/`uncertain`/`failed`/`skipped`;
- одновременный автоматический и ручной запуск;
- безопасный rollback (`manual_hold`, `abandoned`), shutdown при активной рассылке;
- `/healthz`, `/metrics` auth, canary secret, агрегированные алерты.
- захват control для следующей недели после вторника 10:00 и правильный `week_key`;
- ручной запуск после 16:25 и в следующий вторник до 10:00;
- возобновление с принудительно обновлённым, но соответствующим подтверждённому составу снимком;
- недоступность бота/БД/Telegram в 16:25 и последующее обнаружение незавершённого цикла startup/reconcile;
- недоступность Telegram при отправке итогового уведомления и states pending/reserved/delivered/uncertain;
- устаревшие админ-кнопки и одноразовый `confirm_token`;
- перезапуск после незавершённой записи control: старая подпись не доверяется;
- безопасный откат с реальным отключением прежнего weekly job.

### 12.3. Integration (изолированная PostgreSQL)

Обязательна для приёмки; `LMU_TEST_DATABASE_URL`, проверка, что это не production. Сценарии: новая control для следующего вторника, in_progress/failed mark после перезапуска, уведомления admin с состояниями pending/reserved/delivered/uncertain, ручной start/resume и stale confirm_token, реальное отключение прежнего weekly job при rollback; migration twice, RLS/GRANT/PUBLIC/anon/authenticated, CHECK/FK, два воркера одному получателю, crash до/после `sendMessage`, Telegram принял but DB down, потеря локального кэша, контроль+снимок в одной транзакции, ошибка записи control, restart inside/outside окна, retention 90 дней, активные циклы не удаляются, shutdown, rollback history сохраняется.

### 12.4. Команды

```
python -m py_compile bot.py tests/test_stage1.py tests/test_stage2.py tests/test_stage3.py
python -m unittest discover -s tests -v
<venv>\Scripts\python.exe -m unittest discover -s tests -v
git diff --check
```

---

## 13. Критерии приёмки

| ID | Критерий |
|---|---|
| H9 | 31 с бюджет, 5/4 попыток и задержек, только существующие классы asyncpg, partial pool закрыт, health reflects real DB |
| Publication | INSERT и UPDATE control защищены временем; снимок и метаданные в одной транзакции; свежий update не перезаписан устаревшим; несохранённые данные не используются |
| M9 | control freeze после 10:00; lower/upper bound; gate Stage 2 полностью; один алерт; нет competing-цепочек |
| M10 | sending/lease/attempt_id; uncertain без авто-повтора; send_started_at и получатели фиксируются один раз; daily=1 перед отправкой; история сохраняется |
| Manual | два режима с 16:25 до следующего вторника 10:00; ручной start проходит все проверки gate; resume использует замороженный список; terminal статусы не повторяются; полная рассылка не рестартует; admin auth+confirm+антипараллельность |
| Jobs | planned/running/completed/expired/abandoned; lease heartbeat; reconcile не раньше 10:25; нет отправок после 16:25 |
| M12 | shutting_down first; общий бюджет 25 с; порядок aiogram/Telegram/DB; sending→uncertain если вызов начинался |
| M14 | GET / keep-alive; healthz; /metrics auth; алерты без chat_id; без обещания exactly-once |
| Rollback | lmu_* и история не удаляются; прежний weekly job реально отключён остановкой инстанса; manual_hold/service_version/abandoned препятствуют авто-восстановлению; REFRESH_SECRET ротирован |
| Control | после 10:00 control capture для следующего вторника; обычная публикация не трогает confirmed metadata; in_progress/failed mark блокирует доверие старой подписи |
| Manual gate | автоматический и ручной gate разделены; ручной window 16:25 → следующий вторник 10:00; корректный week_key; возобновление сохраняет замороженный список и историю |
| Admin notify | pending/reserved/delivered/uncertain; notify при 16:25 и после восстановления; informational без кнопок после закрытия окна |
| Общее | 129+тесты зелёные в обоих окружениях; реальная PostgreSQL integration пройдена |

---

## 14. Порядок реализации

1. Миграция и проверка схемы/версии (после ручного согласования).
2. H9 + health-контракт.
3. Атомарная публикация расписания и control/snapshot.
4. M9: cycle, advisory lock, стабильные id.
5. M10: статусы, lease, send_started_at, восстановление.
6. Job model, reconcile, антипараллельность.
7. Ручные режимы admin panel.
8. M12 shutdown.
9. M14 health и алерты.
10. Unit + integration + regression, отчёт Stage 3.

---

## 15. Оставшиеся вопросы владельцу

| № | Вопрос | Рекомендация |
|---|---|---|
| 1 | Исходный аудит для ID M9/M10/M12/M14 | Предоставить |
| 2 | Политика `uncertain` | Пропуск + алерт; ручной replay не добавлять |
| 5 | Консервативная реакция на загрузку до 10:00 без коммита | Принять последнюю закоммиченную control |
| 6 | Изолированная PostgreSQL / portable без Docker | Подтвердить способ установки и отдельные креденшелы |
| 7 | Retention 90 дней и active cycles | Принять; истёкшие циклы → `abandoned` |
| 12 | Подтвердить два ручных режима и окно 16:25 → следующий вторник 10:00 | Согласовано владельцем |
| 16 | Ротация REFRESH_SECRET и отключение старого GET /refresh | Обязательно перед/после финального деплоя |

**Конец редакции 3. Реализация не начинается до отдельного разрешения владельца и повторного ревью ChatGPT.**
