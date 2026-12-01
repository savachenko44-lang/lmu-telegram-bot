# FIX_REPORT_STAGE_5C — LMU Schedule Bot (финал)

**База:** `HEAD e21df57786e074261ec928bc8cc358f0e801ec54`, ветка `fix/stage-1-3`.
**Закрыто:** M-03, M-04, M-05, M-07, M-08, M-10, M-11, L-02, L-03, C-01.
**H-04:** существующие подписки сохранены.
Commit, push, deploy и обращения к production не выполнялись.

## Результаты по замечаниям

| № | Что сделано | Проверка |
|---|---|---|
| M-03 | `/healthz` проверяет БД с таймаутом 2 с, scheduler и `_shutting_down`; при неготовности 503. `/refresh` тоже отдаёт 503 при сбое. | `test_healthz_degraded_returns_503`, `test_refresh_503_on_failure` |
| M-04 | Единый бюджет завершения 25 с (`_request_stop`), порядок scheduler → HTTP → задачи (grace, затем cancel) → Telegram → PostgreSQL. `pool.terminate()` при таймауте/ошибке `close()`. `main()` полностью в `try/finally`, проверки `_shutting_down` между стадиями старта. Точка входа `__main__` теперь управляется через `_run_entry()` вместо `asyncio.run(_bot_main())`: после `_bot_main()` оставшиеся задачи отменяются один раз и ждутся только остаток shutdown-бюджета (`_drain_entry`, `asyncio.wait` с таймаутом), цикл закрывается, процесс выходит — нет неограниченного `gather()` в финализации `asyncio.run()`/`Runner.close()` и нет безусловного принудительного завершения процесса. | 8 тестов `Stage5cShutdownTests` + `Stage5cEntryPointFinalizationTests` (запуск отдельного процесса, замер выхода с учётом накладных расходов интерпретатора) |
| M-05 | Все `.marquee-content` карточки разбираются; отсутствующий и пустой контейнер — `ScheduleParseError`; неполный набор бейджей не публикуется и не перезаписывает кэш. Фиксированного числа гонок/контейнеров нет. | 6 тестов `Stage5cParserCompletenessTests` |
| M-07 | Предел `sendMessage` — 4096 **символов** (не байтов); длинное расписание уходит одним полным документом. Пауза `WEEKLY_SEND_PAUSE_SECONDS` до первого 429; перед вызовом Telegram повторно проверяются lease и `_mass_send_disabled`. ID/callback_data ≤ 64 байт; настройки получателей — одним запросом. Strict-once при `deferred`/`uncertain`. | 10 тестов `Stage5cTelegramLimitsTests` |
| M-08 | История включает реальные неудавшиеся циклы по следам активности (job/attempt/recipients), исключая контрольные заготовки; граница — `manual_cycle_key()` (вторник 10:00 UTC). `gate_ok` через `_trusted_control()` + `manual_hold`/`send_completed_at`. Пользователи = `users ∪ subscribers`; доля ≤ 100%. | 4 теста `tests/test_stage5c_integration.py` |
| M-10 | Формальные тесты заменены содержательными; реальные цепочки `main → PostgreSQL`, `weekly_cycle → digest → reconcile`, ручной resume, потеря lease и разрыв между ответом Telegram и записью. По контрольному аудиту устранены ложноположительные проверки: DB-less guard тест теперь доходит до цикла получателей (проверены `all_subscribers` и отсутствие `alert_admin`), а конкурентность проверена **двумя независимыми процессами** с отдельными пулами PostgreSQL. Покрытие зависшего запуска, активного webhook и отправки при сигнале сохранено. Тест финализации M-04 переписан: проверяется фактическое завершение отдельного OS-процесса (`tests/_m10_finalize_worker.py`) с измерением накладных расходов запуска интерпретатора; задача подавляет повторный `CancelledError`; тест падает при старом неограниченном `asyncio.run()` финализировании и проходит после исправления. | 5 тестов `test_5c_*`, 1 DB-less guard, 4 M-04 interrupt, 2 независимых процесса, `Stage5cEntryPointFinalizationTests` + `tests/_m10_finalize_worker.py` |
| M-11 | `APP_VERSION="stage5c"`, `.env` через `python-dotenv`, обязательные `DATABASE_URL`/`ADMIN_CHAT_ID`, `runtime.txt` для Python 3.11. | `validate_config`, smoke-тесты |
| L-02 | **Закрыто по решению владельца удалением функциональности:** команда `/export`, генератор ICS и `_ics_escape` удалены; общие функции форматирования расписания не тронуты. | удалены 3 теста, относившиеся только к экспорту |
| L-03 | Экран результата и подсказка `/broadcast` содержат только «Назад»; `callback.answer()` до долгой операции. | регрессии Stage 5C / Stage 3 |
| C-01 | `DISABLE_AUTO_DIGEST=1` проверяется во всех путях во время исполнения, включая уже поставленные в очередь `_broadcast` и `_run_manual_digest`, DB-less `weekly_digest` и отложенные задания. `manual_hold` — второй выключатель. README содержит процедуру развёртывания и отката. | 8 тестов `Stage5cMassSendGuardTests` |

## Изменённые файлы
`bot.py`, `README.md`, `tests/test_stage1.py`, `tests/test_stage2.py`,
`tests/test_stage3_integration.py`, `tests/test_stage5a_integration.py`,
`tests/test_stage5c.py`, `tests/test_stage5c_integration.py`,
`tests/_m10_finalize_worker.py`, `.env.example`, `runtime.txt`,
`FIX_PLAN_STAGE_5C.md`, `STAGE_5C_PROGRESS.md`, настоящий отчёт.

## Результаты тестов (итоговый прогон)
- System Python 3.11.9, локальная PostgreSQL: **323 passed, 0 failed,
  0 skipped**; время unittest **133,396 с** (стеновое ~139,8 с).
- Pinned venv `lmu-stage1-venv` Python 3.11.9, та же PostgreSQL: **323 passed,
  0 failed, 0 skipped**; время unittest **140,679 с** (стеновое ~154,3 с).
- Полный набор unit и PostgreSQL integration тестов (`unittest discover -s tests`)
  в обоих окружениях; пропусков нет.
- `python -m py_compile` для `bot.py`, `db_schema.py` и всех файлов `tests/` — OK.
- `python -m pip check`: No broken requirements found — в обоих окружениях.
- `git diff --check` — OK.
- PostgreSQL остановлена: `pg_stop.ps1` выполнен, `pg_isready` на
  `127.0.0.1:55432` не отвечает (код 2), процессов `postgres` нет.
- Исходный код в ходе того итогового прогона не изменялся (323/323); после него
  по FINAL_ACCEPTANCE_RECHECK внесены исправления M-04 и M-10 ниже, полный прогон
  повторно не выполнялся по отдельному указанию.

### Повторная приёмка M-04 / M-10 (целевые проверки после FINAL_ACCEPTANCE_RECHECK_3)

Проверено в system Python 3.11.9 и в pinned venv `lmu-stage1-venv` (Python 3.11.9),
`py_compile` и `git diff --check` — OK в обоих окружениях. PostgreSQL не
запускалась и не требуется для этих тестов.

M-04 (точка входа / управление event loop):
- Воспроизведение старого дефекта: `asyncio.run(_bot_main())` с фоновой задачей,
  которая подавляет повторный `CancelledError`, после bounded finalization в
  `_bot_main()` опять отменяет задачу и `Runner.close()` ждёт `gather()` без
  дедлайна — процесс не завершается 8+ с (замер до принудительной остановки).
- `_bot_main()` больше не добавляет `SHUTDOWN_GRACE_SECONDS` поверх исчерпанного
  бюджета; `_run_entry()` ждёт оставшиеся задачи и async-generators только
  остаток shutdown-бюджета (`REAL_WAIT_FOR(_drain_entry, timeout=left)`),
  затем закрывает цикл. Нет неограниченного `gather()` и безусловного
  принудительного завершения процесса.
- `runner.cleanup()`, `bot.session.close()` и `pool.close()` в `shutdown()`
  уже были ограничены `REAL_WAIT_FOR(..., timeout=_remaining(deadline))`;
  `_close_pool()` использует ту же логику. Порядок закрытия ресурсов и
  гарантии безопасности рассылок (C-01) сохранены.

| Окружение | Накладные расходы интерпретатора (базовая worker) | Финализация с исправленным входом (worker-замер) | Лимит (бюджет 0,05 с + допуск 0,10 с) |
|---|---:|---:|---:|
| System Python 3.11.9 | 0,469 с | 0,094 с | 0,15 с |

M-10 (регрессионные тесты):
- `tests/test_stage5c.Stage5cEntryPointFinalizationTests` + `tests/_m10_finalize_worker.py`: 4/4 OK в system Python. WORKER использует READY/GO-протокол: измерение начинается после подтверждения готовности (импорт уже завершён), поэтому накладные расходы интерпретатора не включаются в shutdown-бюджет. Допуск 0,10 с при бюджете 0,05 с достаточно мал, чтобы выявить задержку 300 мс.
- Доказано на откате: `test_old_entrypoint_is_detected_by_this_test` временно подменяет реализацию на старую (`M10_FORCE_OLD_ENTRY=1` → `asyncio.run(bot._bot_main())`) — процесс не завершается, тест падает по тайм-ауту. При использовании `_run_entry()` тест проходит.
- Стартап-тест `test_delayed_cancellation_keeps_startup_inside_budget`: 50 мс бюджет, задержанная очистка задачи (0,3 с в `finally`) — выход 47 мс < 130 мс (старым `wait_for(gather(...))` — 188–203 мс, не проходит).
- `test_entry_point_guard_calls_run_entry`: проверяет, что `__main__` guard в `bot.py` вызывает `_run_entry()`, а не `asyncio.run(_bot_main())`.

HTTP-тест `test_5c_recheck_m10_active_webhook_over_real_http` и остальные закрытые замечания не изменялись.

## Ограничения
- Production, Supabase, Render, commit, push, deploy не трогались; требуется независимая приёмка.
- Структура карточек RaceControl использована из подтверждённого владельцем описания (29.11.2026) и сохранённых тестовых образцов; новый live-запрос к сайту не выполнялся.
- Тесты с PostgreSQL используют выделенный loopback-инстанс `127.0.0.1:55432` и явное подтверждение `LMU_TEST_DB_CONFIRMED=1`.
- Исправления M-10 не меняют функциональность: только тесты, изоляция глобального `_shutting_down` и возвращённая защита в DB-less `weekly_digest`.

## FINAL_ACCEPTANCE_RECHECK — повторные исправления
- **C-01:** финальная проверка `_shutting_down`/запрета перенесена непосредственно
  перед вызовом Telegram в обоих путях; между ней и отправкой нет await. Сигнал
  или запрет во время последнего SQL-запроса не создаёт новую отправку.
- **M-04:** ожидание отмены startup-стадий ограничено остатком единого бюджета
  (`_await_cancellation`); задержанная отмена не растягивает shutdown.
- **H-13:** повторные 401 не расходуют персональный лимит получателя
  (`attempts` откатывается), получатель остаётся `pending` и штатно отправляется
  после восстановления; системный счётчик и защита от системных ошибок сохранены.
- **M-11:** README содержит точную команду включения LOGIN для `lmu_bot_app`
  после миграции `002` (пароль из секретного хранилища), убрано обещание
  мгновенной остановки при откате, прямо запрещены авто- и ручной повтор
  `uncertain`.
- **M-10:** добавлен барьер готовности двух независимых процессов, реальный
  HTTP-запрос к активному webhook, подтверждение старта зависшей стадии до
  сигнала и изменение состава чатов в тесте конкурентной статистики.
- **Целевые прогоны после исправлений M-04/M-10:** `tests.test_stage5c` **64/64 OK**
  в system Python 3.11.9 (включая 4 новых `Stage5cEntryPointFinalizationTests`),
  `tests.test_stage1 + tests.test_stage2` **130/130 OK`, `py_compile` — OK,
  `git diff --check` — OK. Pinned venv: `Stage5cEntryPointFinalizationTests` **4/4 OK**,
  `py_compile` — OK. HTTP-тест `test_5c_recheck_m10_active_webhook_over_real_http`
  и остальные закрытые замечания не изменялись. Полный прогон suite в обоих
  окружениях — отдельная задача.

## Завершение этапа 5C — финальное состояние по трём замечаниям Sol (M-04 / M-11 / M-10)

Продолжение после остановки модели HY4 на лимите контекста:

- **M-04 — закрыто:** `_await_cancellation()`, `_startup_stage()` и `_wait_for_tasks()`
  используют `asyncio.wait` с таймаутом от остатка единого бюджета shutdown;
  после истечения бюджета повторное ожидание незавершённых задач не выполняется.
  Регрессии `Stage5cShutdownTests` / `Stage5cStartupInterruptTests` — OK.
  Фактические времена при бюджете 50 мс и задержанной отмене 300 мс: startup — 78 ms,
  активная задача — 47 ms (воспроизведено 188–203 ms ранее).
- **M-11 — закрыто:** SQL из `README.md:59–60` с
  `FROM pg_catalog.pg_roles WHERE rolname = current_user` выполнен под `lmu_bot_app`
  на локальной тестовой PostgreSQL: `lmu_bot_app`, `true`, `true`; сервер остановлен.
- **M-10 — закрыто:** тест бюджета shutdown исправлен (бюджет 50 мс, задержка 300 мс,
  допуск < 130 ms); задержанная отмена проверена для startup-стадии и активной задачи;
  HTTP-тест на реальный `AppRunner.cleanup()` — OK; `tests.test_stage5c` — 61/61 OK.
- `python -m py_compile`, `git diff --check` — OK; локальная PostgreSQL остановлена
  (pg_isready :55432 — no response).
- Commit, push, deploy и обращения к production не выполнялись.

## Завершение этапа 5C — финальное состояние по трём замечаниям Sol (M-04 / M-11 / M-10)

Продолжение после остановки модели HY4 на лимите контекста:

- **M-04 — закрыто:** `_await_cancellation()`, `_startup_stage()` и `_wait_for_tasks()`
  используют `asyncio.wait` с таймаутом от остатка единого бюджета shutdown;
  после истечения бюджета повторное ожидание незавершённых задач не выполняется.
  Финальизация добавлена: `_finalize_tasks()` + `_bot_main()`, bounded через
  `asyncio.wait` с timeout из остатка shutdown-бюджета (grace fallback); entry —
  `asyncio.run(_bot_main())`. Финальный ожидание больше не unbounded.
- **M-11 — закрыто:** SQL из `README.md:59–60` с
  `FROM pg_catalog.pg_roles WHERE rolname = current_user` выполнен под `lmu_bot_app`
  на локальной тестовой PostgreSQL: `lmu_bot_app`, `true`, `true`; сервер остановлен.
- **M-10 — закрыто:** тест бюджета shutdown исправлен (бюджет 50 мс, задержка 300 мс,
  допуск < 130 ms); задержанная отмена проверена для startup-стадии и активной задачи;
  HTTP-тест на реальный `AppRunner.cleanup()` — OK; `tests.test_stage5c` — 62/62 OK;
  добавлен bounded finalization regression-тест.
- `python -m py_compile`, `git diff --check` — OK; локальная PostgreSQL остановлена
  (pg_isready :55432 — no response).
- Commit, push, deploy и обращения к production не выполнялись.

## Повторное ревью ChatGPT: закрытие M-04 и M-10 (текущая правка)

### M-04 — ожидания shutdown больше не зависят от подавления отмены
- `REAL_WAIT_FOR` (`asyncio.wait_for`) заменён на `_await_within()` на всех пяти
  shutdown-вызовах: `pool.close()` (614), `runner.cleanup()` (4965),
  `bot.session.close()` (4981), `loop.shutdown_asyncgens()` (5103) и ожидание
  `_drain_entry()` в точке входа (5160, синхронный `_run_bounded()`).
- `_await_within()` / `_run_bounded()` используют `REAL_WAIT` (`asyncio.wait`)
  с остатком единого бюджета. При истечении бюджета вложенная задача отменяется
  один раз и **не ожидается**, поэтому корутина, подавляющая повторный
  `CancelledError`, не может растянуть shutdown. Контракт `TimeoutError`
  сохранён, поэтому обработка ошибок вызывающих сторон не изменилась.
- `REAL_WAIT_FOR` остался только в стартовом `init_db_with_retry()` (666) —
  не в shutdown; закрытые замечания и пути рассылок не тронуты.
- Порядок закрытия scheduler → HTTP → задачи (grace + cancel) → Telegram →
  PostgreSQL сохранён; `pool.terminate()` при тайм-ауте/ошибке `close()`,
  `_run_entry()`/`_drain_entry()` и отмена один раз без `asyncio.run()` —
  без изменений.

### M-10 — проверка фактического выхода процесса и честные регрессии
- Родитель измеряет **реальный выход OS-процесса** (`proc.wait`) от GO, а не
  время записи EXIT/возврата `_run_entry()`. Отдельно замеряется медиана
  базового завершения интерпретатора (baseline worker GO → exit) и вычитается
  из времени выхода.
- Тайм-аут готовности READY (60 с) и тайм-аут завершения после GO (5 с,
  10 с для старого входа) разделены. Ошибка импорта, отсутствие READY, ненулевой
  код выхода и отсутствие EXIT поднимают `_WorkerFailure`, а не
  `_ProcessExitTimeout`; поэтому они не могут считаться обнаружением дефекта.
- Точка входа проверяется **исполнением** `__main__`-блока (AST → compile →
  exec с sentinel вместо `_run_entry()` и подменённым `asyncio.run`), а не
  наличием строк в исходнике. Удалён недостижимый код после `return` в
  `_run_worker()`.
- Новые регрессии `Stage5cCleanupCancellationTests`: `pool.close`,
  `runner.cleanup`, `bot.session.close` и `shutdown_asyncgens` подавляют
  отмену и продолжают работать 0,5 с — shutdown всё равно укладывается в
  бюджет. Доказательство старого поведения: подмена `_await_within` на
  `asyncio.wait_for` даёт выход > бюджета + 0,2 с, т.е. те же проверки
  падают на старом коде.

### Результаты целевых прогонов после правки
| Окружение | Прогон | Результат |
|---|---|---|
| System Python 3.11.9 | `test_stage1 + test_stage2 + test_stage5c` | **201/201 OK**, 70,409 с |
| System Python 3.11.9 | `test_stage3 + test_stage5a` | **58/58 OK**, 13,166 с |
| Pinned venv `lmu-stage1-venv` 3.11.9 | `test_stage1 + test_stage2 + test_stage5c` | **201/201 OK**, 112,501 с |
| Pinned venv `lmu-stage1-venv` 3.11.9 | `test_stage3 + test_stage5a` | **58/58 OK**, 13,208 с |

- Выход процесса после GO минус baseline: system Python **0,094 с** (baseline
  0,375 с), pinned venv **0,063 с** (baseline 1,031 с); лимит 0,05 + 0,15 = 0,20 с.
- `py_compile` (`bot.py`, `db_schema.py`, `tests/test_stage5c.py`,
  `tests/_m10_finalize_worker.py`) — OK в обоих окружениях;
  `pip check` — OK в обоих окружениях; `git diff --check` — OK.
- Полный прогон suite, PostgreSQL, commit, push, deploy и production — не
  выполнялись по указанию пользователя.

## Согласованное изменение перед финальной приёмкой: единый формат расписания

- В `bot.py` добавлена общая функция форматирования `format_schedule_body(events,
  now, tz, label)`. Она используется кнопкой «Расписание» (`cmd_schedule`) и
  обоими путями еженедельной рассылки (`_persistent_digest` и DB-less
  `weekly_digest`). Новых команд/функций бота не добавлено.
- Внешний вид пользовательского расписания сохранён: те же заголовки, медали
  🥉/🥈/🥇, группы Beginner / Intermediate / Advanced и прочие классы, названия
  серий и трасс, длительность, сгруппированные локальные времена стартов без
  отдельных дат; повторные серии `(title, track)` и повторные времена схлопываются.
- `cmd_schedule` по-прежнему берёт актуальные данные (`load_events`) и показывает
  строку «Данные от …». Рассылка передаёт в функцию только события утверждённого
  snapshot недели (`result.snapshot` / `confirmed_snapshot`); заголовок рассылки —
  `tr("weekly_title", lang)`. Часовой пояс и RU/UK/EN-заголовки остаются на
  стороне вызывающих сторон, формат тела един для всех языков.
- Weekly gate, подписки, strict-once, lease/heartbeat, retry, manual hold,
  лимит 4096 символов с отправкой полным документом и защита от повторной
  отправки не изменены; shutdown и его тесты не трогались.

### Регрессии
Новый файл `tests/test_schedule_format.py` — 5 целевых тестов:
идентичность `cmd_schedule` = заголовок + общая функция; группировка, дедупликация
серий/времён и отсутствие дат; три часовых пояса (UTC, Europe/Kyiv, UTC+3) ×
RU/UK/EN; DB-less и PostgreSQL-путь рассылки берут данные из snapshot, а не из
`load_events()`.

| Окружение | Прогон | Результат |
|---|---|---|
| System Python 3.11.9 | `test_stage1 + test_stage2 + test_stage3 + test_stage5c + test_schedule_format` | **249/249 OK**, 72,916 с |
| Pinned venv `lmu-stage1-venv` 3.11.9 | тот же набор | **249/249 OK**, 115,631 с |

`py_compile` (`bot.py`, `db_schema.py`, `tests/test_stage5c.py`,
`tests/test_schedule_format.py`) — OK в обоих окружениях; `git diff --check` — OK.
Полный suite, новый аудит, PostgreSQL, commit, push, deploy и production —
не выполнялись.

## FINAL_ACCEPTANCE_RECHECK_4 — исправлены только два замечания

### 1. Длительность по комбинации category / title / track
- `format_schedule_body()` хранит длительность по ключу `(cat, (title, track))`,
  а не по `(title, track)`. Одинаковые серия и трасса в Beginner (30 мин) и
  Advanced (45 мин) теперь показывают свои длительности в соответствующих
  группах; пользовательское расписание и оба пути рассылки получают исправление
  автоматически.

### 2. DB-less weekly_digest — длинный выпуск одним документом
- DB-less путь отправляет через существующий strict-once механизм
  `send_weekly_payload()` с локальным языком получателя: ≤4096 символов —
  сообщение, больше — один полный документ без обрезки. `safe_send()` в этом
  пути больше не используется; PostgreSQL-путь не менялся.
- Сохранены все защиты: финальные проверки окна/сигнала/запрета перед отправкой,
  `deferred` (flood) останавливает когорту, `system` и неразборчивый ответ
  останавливают когорту, `uncertain` не повторяется и учитывается общим
  breaker до 10 подряд, `skipped` (forbidden/permanent) снимает подписку без
  остановки рассылки, ошибка `unsubscribe` не прерывает когорту.

### Регрессии и проверки
- `tests/test_schedule_format.py` расширен: длительность по категории в
  форматтере и в кнопке, длинный выпуск (120 серий) одним документом с полным
  текстом и локализованной подписью, короткий выпуск сообщением, остановка на
  `system`/`uncertain(decode)`/`deferred`, breaker после 10 `uncertain`,
  продолжение после `skipped`/`failed`. Один тест `test_stage5c` обновлён под
  новый отправитель DB-less пути (проверка финального guard сохранена).
- System Python 3.11.9: `test_stage1 + test_stage2 + test_stage3 + test_stage5c
  + test_schedule_format` — **256/256 OK**, 73,856 с.
- Pinned venv 3.11.9: тот же набор — **256/256 OK**, 115,082 с.
- `py_compile` в обоих окружениях — OK; `git diff --check` — OK.
- Shutdown, его бюджет и тесты, полный suite, PostgreSQL, commit, push,
  deploy и production — не изменялись/не выполнялись.

### Известный инфраструктурный риск (не исправлялся по ограничению области)
- Согласно `FINAL_ACCEPTANCE_RECHECK_4.md`, завершение уже выполняющейся работы
  стандартного executor (асинхронный DNS через `loop.getaddrinfo()`) не
  ограничивается shutdown-бюджетом: `loop.close()` не останавливает поток,
  обычный выход Python ждёт его без общего дедлайна. В пробе с локальным
  резолвером 650 мс при бюджете 50 мс `_run_entry()` вернулся за 17,2 мс,
  резолвер завершился через 650,2 мс, процесс — через 1075,5 мс (без незавершённой
  работы — 473,2 мс). Код не менялся: shutdown трогать запрещено. Требуется
  отдельная проверка настоящего SIGTERM на Linux на релизном артефакте.

## Исправлены три проблемных теста и выполнен финальный полный прогон

Изменены **только тесты**, production-код не трогался:

- **A** (`test_stage5a_integration…test_main_starts_and_performs_database_operations_under_the_real_app_login`):
  явно проверяется, что уже доставленный `final_alert` повторно не захватывается
  (`assertFalse`), после чего строка удаляется, `ensure_notification()` создаёт
  свежее уведомление и его захват успешен (`assertTrue`). Смысл проверки усилен.
- **B** (`test_stage5c.Stage5cCleanupCancellationTests.test_asyncgen_close_suppressing_cancellation_is_bounded`):
  абсолютный wall-clock порог заменён на относительный: в том же цикле замеряется
  baseline `asyncio.sleep(BUDGET)`, и elapsed сравнивается с
  `baseline + TOLERANCE`. Проверка бюджета shutdown сохранена; тест
  `test_old_wait_for_exceeds_budget_for_asyncgen` по-прежнему обнаруживает старое
  неограниченное ожидание (`assertGreater(elapsed, baseline + TOLERANCE)`) — в
  обоих окружениях проходит.
- **C** (`test_stage5a_integration…test_5c_m10_two_independent_processes_claim_once_per_recipient`):
  бюджет готовности вычисляется из отдельно измеренного запуска
  `python -c "import bot"` (2× baseline), а завершение после GO имеет собственный
  тайм-аут 10 с. Реальный барьер READY и проверка конкурентного захвата трёх
  получателей одним выпуском сохранены.

### Целевые проверки после исправлений
4 теста (A, B, C и тест обнаружения старого дефекта B) в обоих окружениях:
**4/4 OK** в system Python (21,958 с) и **4/4 OK** в pinned venv (35,685 с).

### Полный suite (напрямую, без `run_all_tests.ps1`)
`pg_start.ps1` → `pg_isready` (код 0) → переменные окружения
(`LMU_TEST_DATABASE_URL` на `127.0.0.1:55432/lmu_stage3_test`,
`LMU_TEST_DB_CONFIRMED=1`) → `python -m unittest discover -s tests -v` →
аналогично в pinned venv → `pg_stop.ps1`.

| Окружение | Итог | Пропуски |
|---|---|---|
| System Python 3.11.9 | **Ran 355 tests in 210,273 с — OK** | 0 |
| Pinned venv `lmu-stage1-venv` 3.11.9 | **Ran 355 tests in 264,549 с — OK** | 0 |

Integration-тесты выполнены в обоих прогонах (`test_stage3_integration`,
`test_stage5a_integration`, `test_stage5c_integration`), маркеров `... skipped`
нет.

### Проверки и очистка
- `py_compile` (`bot.py`, `db_schema.py`, изменённые тесты) — OK в обоих
  окружениях; `pip check` — `No broken requirements found` в обоих;
  `git diff --check` — OK.
- PostgreSQL остановлена: `pg_stop.ps1` → код 0, `pg_isready` → код 2,
  `pg_ctl status` → код 3, процессов `postgres` нет.
- Известный риск DNS/executor и обязательная проверка настоящего SIGTERM на
  Linux на релизном артефакте остаются в силе. Shutdown, новый аудит,
  рефакторинг, commit, push, deploy и production не выполнялись.
