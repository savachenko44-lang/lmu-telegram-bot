# Stage 5C Progress (остановка 2026-11-30)

## Состояние рабочей копии
- Ветка: `fix/stage-1-3`, HEAD: `e21df57786e074261ec928bc8cc358f0e801ec54`.
- Commit / push / deploy **не выполнялись**.
- Изменения сохранены на диске.
- Локальная PostgreSQL остановлена (процессов `postgres` нет; `pg_stop.ps1` вернул
  ошибку только из-за устаревшего `postmaster.pid`).
- `python -m py_compile bot.py` — OK после последних правок.
- Полный набор тестов после последних правок **не запускался**.

## Изменённые файлы
Рабочая копия (включая ранее существовавшие незакоммиченные правки Beam Free):
- `bot.py` — основные исправления Stage 5C.
- `.env.example` — обязательные переменные, `DISABLE_AUTO_DIGEST=1`.
- `README.md` — переменные, HTTP-контракт, базовый порядок развёртывания.
- `tests/test_stage3_integration.py` — правка существующего интеграционного теста.
- `tests/test_stage5c.py` — новые тесты Stage 5C (часть из них формальная, требует замены).
- `runtime.txt`, `FINAL_AUDIT_REPORT.md`, `FIX_PLAN_STAGE_5C.md`,
  `FIX_REPORT_STAGE_5C.md`, `STAGE_5C_PROGRESS.md` — отчёты/конфигурация.

## Что уже реализовано в коде
- **M-03:** `/healthz` проверяет БД с таймаутом 2 с, scheduler и `_shutting_down`;
  при неготовности возвращает 503. `/refresh` возвращает 503 при сбое.
- **M-11:** `APP_VERSION="stage5c"`, `.env` загружается через `python-dotenv`,
  `validate_config` требует `DATABASE_URL` и `ADMIN_CHAT_ID`, добавлен `runtime.txt`.
- **L-02:** закрыто по решению владельца удалением функциональности: команда
  `/export`, генератор ICS и `_ics_escape` удалены; форматирование расписания
  не изменено.
- **L-03:** экран результата и подсказка `/broadcast` получают только «Назад»;
  `callback.answer()` вызывается до долгой операции.
- **C-01 (частично):** fail-closed проверка `DISABLE_AUTO_DIGEST` добавлена в
  `weekly_cycle`, `_persistent_digest`, `_reconcile_week`, `_run_due_job`,
  `reconcile`, `_queue_manual_digest`, `cmd_broadcast`; cron дайджеста не
  регистрируется при запрете.
- **M-04 (реализовано в коде, тесты впереди):** модульный `_request_stop()`
  фиксирует единый deadline `SHUTDOWN_BUDGET_SECONDS` и выставляет глобальный
  `_stop_event`; `_close_pool()` закрывает пул в остатке бюджета и вызывает
  `terminate()` при таймауте/ошибке; `_wait_for_tasks()` даёт tasks-gated grace
  `SHUTDOWN_GRACE_SECONDS`, затем отменяет остаток. `shutdown()` выполняет
  порядок scheduler → HTTP → задачи → Telegram → PostgreSQL в одном бюджете;
  `main()` полностью в `try/finally`, между всеми стадиями startup есть проверки
  `_shutting_down`. `py_compile` и существующие тесты main прошли.
- **M-05 (частично):** бейджи собираются из всех `.marquee-content`, добавлена
  диагностика `containers_found` / `containers_with_badges`; проверка пустых
  контейнеров и тест на несколько контейнеров ещё не добавлены.
- **M-07 (частично):** длинное расписание отправляется одним документом
  (`send_weekly_payload`), убран лимит 40 стартов, inline ID хешируется при
  >64 байт, настройки получателей читаются одним запросом. Нет отдельного
  умеренного темпа в `_persistent_digest` и нет тестов strict-once для документа,
  RetryAfter, потери lease и неоднозначного ответа Telegram.
- **M-08 (частично):** пользователи считаются как уникальное объединение
  `users ∪ subscribers`; `gate_ok` добавлен. История пока исключает только
  текущую заготовку с `snapshot_id IS NULL AND send_started_at IS NULL`, что
  недостаточно: реальные неудавшиеся циклы и заготовки различаются не полностью.

## Что осталось
1. **M-04 — ЗАВЕРШЁН (включая точку входа):** код и регрессии готовы, целевой
   прогон прошёл. Точка входа `__main__` теперь использует `_run_entry()` вместо
   `asyncio.run(_bot_main())`: после `_bot_main()` оставшиеся задачи отменяются
   один раз и ждутся только остаток shutdown-бюджета (`_drain_entry`,
   `asyncio.wait` с таймаутом), затем цикл закрывается и процесс выходит — нет
   неограниченного `gather()` в финализации `asyncio.run()`/`Runner.close()` и
   нет безусловного принудительного завершения процесса. Регрессия:
   `tests/_m10_finalize_worker.py` + `Stage5cEntryPointFinalizationTests`
   проверяют фактический выход отдельного OS-процесса с вычетом накладных
   расходов запуска интерпретатора; задача подавляет повторный `CancelledError`.
   Тест падает при старом неограниченном `asyncio.run()` финализировании и
   проходит после исправления.
2. **C-01 — код, тесты и документация готовы:**
   - добавлен runtime-запрет в `_broadcast` и `_run_manual_digest` (действие
     могло быть поставлено в очередь до включения `DISABLE_AUTO_DIGEST`);
   - запрет добавлен в DB-less ветку `weekly_digest`;
   - 8 регрессий `Stage5cMassSendGuardTests`: все массовые пути, `reconcile`,
     Daily и пользовательские команды — 8/8 OK;
   - README: подробная инструкция подготовка → переключение → smoke → снятие
     запрета → откат (manual_hold, передача недель, запрет уязвимого SHA,
     действия при `sending`/`uncertain`, один активный отправитель);
   - целевой прогон: `tests.test_stage5c` **27/27 OK**; совместный прогон
     `test_stage1 + test_stage2 + test_stage3 + test_stage5a + test_stage5c`
     **212/212 OK**; `py_compile bot.py` — OK. PostgreSQL не запускалась.
3. **M-08 — код и интеграционные тесты готовы:**
   - история включает реальные циклы по любым следам активности
     (job/attempt/next_retry/получатели/confirm/freeze/отправка), даже без
     `snapshot_id` и `send_started_at`, и исключает чистые контрольные
     заготовки; граница истории — `manual_cycle_key()` (вторник 10:00 UTC);
   - `gate_ok` считается через `_trusted_control()` в той же транзакции БД
     плюс `manual_hold`/`send_completed_at`;
   - счётчик подписчиков явно считает `DISTINCT chat_id`;
   - новый `tests/test_stage5c_integration.py`: 4 теста с локальной PostgreSQL
     (заготовка vs неудавшийся цикл, gate при manual_hold/сбое capture и
     `control_state=error`, переход вторник 10:00, users∪subscribers и доля
     75%) — **4/4 OK**.
   - полный прогон с локальной PostgreSQL в system Python: **277/277 OK**
     (98,109 с), пропусков нет. PostgreSQL останавливается после прогона.
4. **M-05 — код и тесты готовы:**
   - парсер собирает бейджи из всех `.marquee-content`, различает отсутствующий
     контейнер (`card without marquee container`) и пустой (`empty marquee
     container`); оба варианта — `ScheduleParseError`, фиксированного числа
     гонок/контейнеров нет;
   - 6 регрессий `Stage5cParserCompletenessTests` на подтверждённой структуре
     карточки (tier span, h4, img[alt], race-header, marquee): несколько
     контейнеров, разное число карточек/контейнеров, пустой и отсутствующий
     контейнер, частичный набор бейджей, сохранение прежнего кэша при ошибке
     парсинга — 6/6 OK;
   - попутно устранена зависимость теста C-01 от глобального `_shutting_down`
     (самоизоляция тестового класса, воспроизводимый сбой в паре stage2+stage5c);
   - полный прогон с локальной PostgreSQL в system Python: **283/283 OK**
     (95,401 с): все 277 прежних сценариев сохранены + 6 новых M-05;
     `py_compile bot.py` и `git diff --check` — OK; PostgreSQL остановлена,
     процессов `postgres` нет.
5. **M-07 — код и тесты готовы:**
   - предел сообщения исправлен на 4096 **символов** (было байтов), длинное
     расписание отправляется одним полным документом без обрезки;
   - добавлен контролируемый темп `WEEKLY_SEND_PAUSE_SECONDS=0.05` до первого 429 и в
     DB, и в DB-less путях; непосредственно перед вызовом Telegram повторно
     проверяются lease, `_shutting_down` и `_mass_send_disabled`;
   - `_digest_rows` по-прежнему читает настройки получателей одним запросом;
   - 10 регрессий `Stage5cTelegramLimitsTests`: граница 4096 символов, один
     полный документ, RetryAfter/uncertain без повтора, 64 байта ID и
     callback_data, один запрос, темп, потеря lease и включение запрета в
     середине рассылки — 10/10 OK.
   - полный прогон с локальной PostgreSQL в system Python: **293/293 OK**
     (98,313 с): все 283 прежних сценария сохранены + 10 новых M-07;
     PostgreSQL остановлена, процессов `postgres` нет; `git diff --check` — OK.
6. **M-10 — код и тесты готовы:**
   - формальные `test_mass_send_blocks_reconcile` и
     `test_admin_digest_metrics_no_crash` заменены содержательными проверками
     (обслуживание БД при запрете без weekly-заданий; метрики, история и gate);
   - защита `_shutting_down` в DB-less `weekly_digest` восстановлена; утечка
     глобала исправлена в тестах `main()` (`test_stage1`, `test_stage2`) через
     `patch.object` — 10 затронутых тестов снова зелёные;
   - 5 новых интеграционных сценариев в `test_stage5a_integration.py` на
     реальной PostgreSQL: `main → PostgreSQL` с сигналом и cleanup, цепочка
     `weekly_cycle → digest → reconcile`, два экземпляра (одна отправка на
     получателя), ручной resume через callback, разрыв между ответом Telegram
     и записью в БД с восстановлением только остатка — **5/5 OK**;
   - тест финализации M-04 заменён на проверку фактического выхода отдельного
     OS-процесса (`tests/_m10_finalize_worker.py` + `Stage5cEntryPointFinalizationTests`):
     базовый замер старта интерпретатора вычитается из лимита выхода, фоновая
     задача подавляет повторный `CancelledError`, старый дефект воспроизводит
     зависание процесса (8+ с) и тест падает по тайм-ауту, после исправления
     — проходит;
   - полные прогоны: system Python **299/299 OK**, pinned venv **299/299 OK**;
     `pip check` в обоих окружениях, `py_compile` и `git diff --check` — OK;
     PostgreSQL остановлена.
7. **Завершено:** `FIX_REPORT_STAGE_5C.md` обновлён результатами по всем десяти
   замечаниям и оставшимся ограничениям.

## Тесты
- Ранее (до последних правок) полный прогон: **257 тестов, OK** в system Python.
- `tests/test_stage5c.py`: добавлен класс `Stage5cShutdownTests` с 8 новыми
  регрессиями M-04 (всего 19 тестов в модуле). Целевой прогон
  `python -m unittest tests.test_stage5c -v`: **19/19 OK** за 0,824 с.
- Дополнительно проверены затронутые тесты `main()`: `test_stage1` (2 теста) и
  `test_stage2.MiscTests.test_main_registers_stage2_schedule` — OK.
- `py_compile bot.py` — OK. PostgreSQL в рамках M-04 не запускалась.
- Изоляция теста исправлена: `test_refresh_503_on_failure` теперь патчит
  `_last_refresh_monotonic=None`, `_refresh_in_progress=False` и `REFRESH_SECRET`,
  сохраняя проверку 503. Прогон `test_stage2 + test_stage5c`: **80/80 OK**.
- Прежний совместный прогон 204 тестов падал только из-за этой утечки состояния;
  после исправления повторно проверено парой модулей.
- C-01: `tests.test_stage5c` — **27/27 OK** (8 новых `Stage5cMassSendGuardTests`);
  совместный прогон `test_stage1 + test_stage2 + test_stage3 + test_stage5a +
  test_stage5c` — **212/212 OK**; `py_compile bot.py` и `git diff --check` — OK;
  PostgreSQL не запускалась, `postgres`-процессов нет.
- M-08: `tests/test_stage5c_integration.py` — **4/4 OK**; полный прогон с
  PostgreSQL — **277/277 OK**. PostgreSQL остановлена `scripts/pg_stop.ps1`,
  процессов `postgres` нет; `git diff --check` — OK.
- M-05: `Stage5cParserCompletenessTests` — **6/6 OK**; полный прогон — **283/283 OK**.
- M-07: `Stage5cTelegramLimitsTests` — **10/10 OK**; полный прогон — **293/293 OK**.
- M-10: интеграционные `test_5c_*` — **5/5 OK** + DB-less guard; полные прогоны
  с PostgreSQL: system Python **299/299 OK** (111,590 с), pinned venv
  **299/299 OK** (112,638 с); `pip check` в обоих окружениях — OK;
  `py_compile`, `git diff --check` — OK; PostgreSQL остановлена.
- Итог: Stage 5C готов к независимому ревью; 293 прежних сценария сохранены.

## Контрольный аудит Sol — C-01 (блокер)
- Добавлен `_weekly_send_admission()`: после claim и паузы, непосредственно
  перед вызовом Telegram перечитывает из PostgreSQL подписку `daily=1`,
  `manual_hold`, `send_completed_at`, окно, lease получателя и владение заданием,
  плюс в-memory `_shutting_down` и `_mass_send_disabled`.
- При отказе допуска получатель сохраняется без отправки: при утере подписки/
  версии — `skipped`, при hold/закрытом окне/сигнале/запрете — `deferred` с
  `next_retry_at` (безопасный resume), при потере lease — работающий процесс
  останавливается, не перезаписывая чужой claim.
- `/broadcast` перед каждым новым вызовом Telegram повторно проверяет сигнал и
  запрет и завершает рассылку; DB-less `weekly_digest` повторно проверяет окно.
- Unit-тесты M-07 адаптированы к новому допуску (11/11 OK).
- 5 регрессий на реальной PostgreSQL для каждого воспроизведённого Sol
  сценария (`test_5c_sol_*`): manual_hold после claim, отписка после claim,
  закрытие окна после claim, `/broadcast` после сигнала и после включения
  запрета — **5/5 OK**.
- Дальше: проверка сохранения всех прежних сценариев.
- Сохранение сценариев: полный прогон с PostgreSQL system Python **304/304 OK**
  (118,924 с) и pinned venv **304/304 OK** (118,202 с); 299 прежних сценариев
  сохранены, добавлено 5. Два старых теста (`test_stage3`, `test_stage5a`)
  адаптированы к двум проверкам подписки/новому допуску — без ослабления
  проверок.
- `py_compile`, `pip check` в обоих окружениях и `git diff --check` — OK.
  PostgreSQL остановлена, процессов `postgres` нет.

## С какого места продолжить
Блокеры C-01, M-04 (включая точку входа), H-13 и M-05 контрольного аудита
исправлены; L-02 закрыта по решению владельца удалением функциональности. Осталось
замечание Sol по процедуре развёртывания. Commit, push, deploy и работа с
production не выполнялись; требуется повторная приёмка исправленного артефакта.

## Контрольный аудит Sol — H-13 (блокер)
- `TelegramUnauthorizedError` в `send_weekly_message`, `send_weekly_document` и
  `safe_send` теперь считается общим отказом сервиса (`status="system"` /
  `SendResult.SERVICE_FAILURE`), а не ошибкой отдельного получателя.
- `ClientDecodeError` (фактический класс aiogram 3.32) считается неопределённой
  доставкой (`uncertain`) — без повторной отправки; в DB-less пути — общий
  отказ с немедленной остановкой.
- Добавлен `record_system_failure()`: счётчик системных ошибок и `next_retry_at`
  сохраняются в PostgreSQL; цикл рассылки прекращается сразу, остаток получателей
  остаётся `pending`/`deferred` для безопасного восстановления, без массового
  `failed`/`uncertain`.
- Регрессии добавлены: 4 unit-теста с фактическими `TelegramUnauthorizedError`
  и `ClientDecodeError` aiogram 3.32 для обеих функций отправки — 4/4 OK;
  2 интеграционных теста на PostgreSQL: общий отказ сохраняет счётчик и оставляет
  когорту `deferred`/`pending`, decode-error помечает только текущего получателя
  `uncertain` и не повторяет его — 2/2 OK.
- Полные прогоны с PostgreSQL: system Python **315/315 OK** (124,144 с),
  pinned venv **315/315 OK** (127,390 с); все 309 прежних сценариев сохранены,
  добавлено 6. `py_compile`, `pip check` в обоих окружениях и
  `git diff --check` — OK. PostgreSQL остановлена, процессов `postgres` нет.

## Контрольный аудит Sol — M-04 (блокер)
- Добавлены `REAL_WAIT`, `REAL_ENSURE_FUTURE`, `REAL_FIRST_COMPLETED` и
  `_startup_stage()`: каждая ожидаемая стадия startup соревнуется с
  `_stop_event`; по сигналу стадия отменяется сразу, `main()` выходит в
  `finally` без ошибки (`_StartupStopped`), бюджет отсчитывается с момента
  сигнала.
- `shutdown()` теперь сначала `scheduler.pause()` (не отменяет активные
  coroutine jobs), даёт tasks grace и только после этого вызывает
  `scheduler.shutdown(wait=False)`; Webhook/отправки успевают завершиться и
  сохранить подтверждённый результат, а прерванные остаются с истёкшим lease
  для безопасного восстановления как uncertain.
- Существующий тест порядка shutdown обновлён под новую последовательность;
  прежние 13 затронутых тестов main/shutdown зелёные.
- Регрессии добавлены и прошли: `Stage5cStartupInterruptTests` (4/4) —
  зависшая проверка схемы прерывается сигналом, активный webhook успевает
  завершиться в grace, `scheduler.shutdown(wait=False)` вызывается после grace,
  дедлайн реально ограничивает HTTP/Telegram/PostgreSQL и вызывает terminate;
  интеграционный тест на PostgreSQL сохраняет подтверждённый результат отправки
  при сигнале посреди сетевого вызова. Все `test_5c_sol_*` — 6/6 OK.
- Полные прогоны с PostgreSQL: system Python **309/309 OK** (119,873 с),
  pinned venv **309/309 OK** (120,674 с); все 304 прежних сценария сохранены,
  добавлено 5. `py_compile`, `pip check` в обоих окружениях и
  `git diff --check` — OK. PostgreSQL остановлена, процессов `postgres` нет.

## Контрольный аудит Sol — M-05 (блокер)
- В `parse_rc_html()` добавлена независимая структурная сверка: блоки с `h4` +
  `div.race-header` + `div.marquee-content` сравниваются с распарсенными
  `.scheduled-race-card` по identity. Расхождение (в том числе смена CSS-класса
  карточки) → `ScheduleParseError("incomplete schedule: race card missing from
  selector")`. Фиксированного количества гонок/карточек нет.
- При `ScheduleParseError`/`ScheduleValidationError` неделя заносится в
  `_blocked_control_weeks`: подтверждение нового недельного состава запрещено,
  последний корректный кэш не перезаписывается.
- Регрессии: смена класса карточки отклоняется, корректный переход 2→3 карточек
  принимается, partial parse сохраняет прежний кэш. Целевые прогоны
  `Stage5cParserCompletenessTests + UpdateTests` — 16/16 OK;
  `test_stage5c + test_stage2` — 117/117 OK; связанный PostgreSQL-прогон
  `test_stage3_integration.py` — 21/21 OK.
- `py_compile` и `git diff --check` — OK; PostgreSQL остановлена, процессов
  `postgres` нет. По указанию пользователя полный прогон в обоих окружениях
  отложен до закрытия всех оставшихся замечаний контрольного аудита.

## L-02 — закрыта по решению владельца (удаление функциональности)
- Удалены команда `/export`, генератор ICS (`cmd_export`), `_ics_escape`,
  `parse_duration_minutes()` (использовался только экспортом) и файл
  `test.ics` — образец экспортированного календаря.
- Общие функции форматирования расписания (`format_duration`, `parse_dt`,
  `load_events`) не изменены; импорт `BufferedInputFile` сохранён — он нужен
  для отправки полного расписания документом.
- Удалены **3 теста**, относившиеся исключительно к экспорту:
  `test_ics_escape_special_chars` (test_stage5c.py),
  `test_duration_minutes` и `test_ics_dtend_for_combined_duration` (test_stage2.py).
- Целевой прогон `test_stage2 + test_stage5c + ConfigTests`: **118/118 OK**;
  `py_compile` — OK. Полный прогон не выполнялся по указанию пользователя.
  PostgreSQL не запускалась.

## Контрольный аудит Sol — M-08
- Admin-панель рассылки теперь отображает вычисленный `gate_ok` («Готовность»)
  вместо сырого `control_state`, а также строку «Удержание» (`manual_hold`).
- `_admin_users_metrics()` выполняет один SQL-запрос: пользователи, подписчики,
  активность и языки берутся из одного snapshot, доля не зависит от конкурентной
  подписки/отписки.
- Регрессии: 2 unit-теста (`_admin_digest_text` по `gate_ok`/`manual_hold` и
  один SQL-snapshot для users/subscribers) + 1 интеграционный тест на PostgreSQL
  с параллельной сменой `daily`. Целевые прогоны: `AdminPanelStage4Tests` —
  14/14 OK, `test_stage3_integration.py` — 22/22 OK,
  `test_stage5c_integration.py` — 4/4 OK.
- `py_compile`, `git diff --check` — OK; PostgreSQL останавливается после прогона.

## Контрольный аудит Sol — M-11
- Версия Python для Render закреплена поддерживаемым способом: добавлен
  `.python-version` (`3.11.9`), файл `runtime.txt` удалён; README указывает
  также переменную `PYTHON_VERSION=3.11.9`.
- `validate_config()` теперь требует непустой `REFRESH_SECRET` и строгий
  `ADMIN_CHAT_ID` (`^[1-9][0-9]{0,15}$`).
- README уточняет создание роли `lmu_bot_app` (LOGIN, только DML, без DDL,
  RLS, подключение не от владельца), использует `/healthz` как readiness и `/`
  как liveness, запрещает параллельную работу старого и нового отправителей
  (Zero-downtime), описывает перезапуск для применения env и прямое запрещение
  отката на `002a342`.
- Регрессии: 3 новых теста конфигурации и закрепления Python; целевой прогон
  `test_stage1.ConfigTests + test_stage5a.SenderIdTests` — **10/10 OK**;
  `py_compile`, `git diff --check` — OK; PostgreSQL не запускалась.

## Контрольный аудит Sol — M-10
- Устранён ложноположительный DB-less тест: подменённый `datetime` теперь
  наследует `fromisoformat`, поток доходит до цикла получателей и последней
  проверки `_shutting_down`; дополнительно проверены `all_subscribers` и
  отсутствие `alert_admin`.
- Тест «два экземпляра» усилен: вместо двух корутин одного процесса запускаются
  **два независимых OS-процесса** (`tests/_m10_worker.py`), каждый со своим
  пулом PostgreSQL; проверено, что каждый получатель отправлен ровно один раз.
- Существующее покрытие зависшего startup, активного webhook, scheduler,
  отправки при сигнале и C-01/H-13/M-05/M-08 не дублировано — только проверено
  целевыми прогонами.
- Целевые прогоны: DB-less guard + M-04 interrupt **5/5 OK**, два процесса
  **1/1 OK**, сигнал при отправке **1/1 OK**. `py_compile`, `git diff --check`
  — OK; PostgreSQL остановлена. Полный прогон отложен отдельной задачей.

## Итоговое тестирование
- System Python: полный набор `unittest discover -s tests` с PostgreSQL —
  **323 passed, 0 failed, 0 skipped**, 133,396 с (стеновое ~139,8 с) — последний
  полный прогон до правок M-04 (точка входа) / M-10 (регрессии).
- Pinned venv: тот же набор — **323 passed, 0 failed, 0 skipped**, 140,679 с
  (стеновое ~154,3 с).
- Целевые проверки после правок M-04 / M-10 (без PostgreSQL):
  - system Python 3.11.9: `tests.test_stage5c` **64/64 OK**, `test_stage1 +
    test_stage2` **130/130 OK**, `py_compile` — OK, `git diff --check` — OK;
  - pinned venv 3.11.9: `Stage5cEntryPointFinalizationTests` **4/4 OK**,
    `py_compile` — OK.
  - M-04 замер (system Python 3.11.9): накладные расходы интерпретатора
    (базовая worker) 0,469 с; финализация с исправленным входом 0,094 с
    (worker-замер READY→GO→выход, без импорта и без завершения интерпретатора);
    лимит — бюджет 0,05 с + допуск 0,10 с = 0,15 с. Старый вход
    `asyncio.run(_bot_main())` с задачей, подавляющей `CancelledError`, не
    завершает процесс 8+ с (неограниченное `gather()` в финализации
    `Runner.close()`).
- `py_compile` (`bot.py`, `db_schema.py`, все `tests/*.py`) — OK;
  `git diff --check` — OK.
- PostgreSQL не запускалась в рамках M-04 / M-10; процессов `postgres` нет.
- `FIX_REPORT_STAGE_5C.md` обновлён результатами повторной приёмки M-04 / M-10.
  Исходный код не коммитился; commit, push, deploy и production не трогались.

## FINAL_ACCEPTANCE_RECHECK — C-01
- `/broadcast`: финальная проверка `_shutting_down`/глобального запрета перенесена
  непосредственно перед `bot.send_message`, после последнего await
  (`is_subscribed`) — между проверкой и отправкой других await нет.
- Weekly digest: после `_weekly_send_admission()` (последний SQL-await) и до
  `send_weekly_payload()` повторно проверяются `_shutting_down` и запрет;
  получатель сохраняется как `deferred` с `next_retry_at`, новый вызов Telegram
  не начинается.
- Регрессии: 4 unit-теста и 2 PostgreSQL-теста (`test_5c_recheck_c01_*`)
  подтверждают, что сигнал/запрет во время последнего SQL-запроса не порождает
  новый вызов Telegram в обоих путях; целевые прогоны **15/15** и **2/2 OK**.

## FINAL_ACCEPTANCE_RECHECK — M-04
- Добавлен `_await_cancellation()`: ожидание отмены startup-стадий и задач
  ограничено остатком общего бюджета от момента сигнала; при истечении бюджет
  прекращает ожидание, не растягивая shutdown.
- Точка входа `__main__` теперь использует `_run_entry()` вместо
  `asyncio.run(_bot_main())`: `_bot_main()` не добавляет `SHUTDOWN_GRACE_SECONDS`
  поверх исчерпанного бюджета; оставшиеся задачи и async-generators ждутся
  через `_drain_entry` только остаток shutdown-бюджета (`REAL_WAIT_FOR` с
  `timeout=left`), затем цикл закрывается и процесс выходит. Нет неограниченного
  `gather()` в финализации `asyncio.run()`/`Runner.close()` и безусловного
  принудительного завершения процесса. `runner.cleanup()`,
  `bot.session.close()` и `pool.close()` в `shutdown()` остаются ограниченными
  `REAL_WAIT_FOR(..., timeout=_remaining(deadline))`.
- Новая регрессия подтверждает начало зависшей стадии до сигнала и замеряет
  выход при намеренно задержанной отмене (0,3 с) с бюджетом 50 мс — **5/5 OK**
  для `Stage5cStartupInterruptTests`.
- Новые отправки после остановки блокируются финальными проверками C-01;
  подтверждённые/неоднозначные результаты сохраняются существующими тестами.

## FINAL_ACCEPTANCE_RECHECK — H-13
- При общей ошибке 401 (`status="system"`) счётчик системных ошибок увеличивается,
  но персональный лимит попыток получателя **`attempts` не расходуется**:
  `release_recipient_after_service_failure()` возвращает получателя в `pending`
  и очищает error/lease, сохраняя штатный resume после восстановления Telegram.
- `record_system_failure()` теперь использует тот же логический `now`, что и
  рассылка, поэтому задержка недели согласована с окном отправки.
- PostgreSQL-тест с 5 последовательными 401 подтверждает `pending`/attempts=0
  и успешную отправку после восстановления; прежние H-13 тесты и 4 unit-теста
  реальных исключений aiogram — **3/3** и **4/4 OK**.

## FINAL_ACCEPTANCE_RECHECK — M-11
- README: после миграции `002` роль `lmu_bot_app` остаётся NOLOGIN — добавлена
  точная команда `ALTER ROLE ... LOGIN PASSWORD '<password-from-secret-manager>'`
  без реального пароля; проверка `rolcanlogin`.
- Убрано обещание мгновенной глобальной остановки при откате: прямо указано,
  что начатый сетевой вызов не отзывается и нужно дождаться завершения.
- Явно запрещены автоматический и ручной повтор `uncertain`; resume — только
  для заведомо недоставленных `pending`/`deferred`.
- Документационные правки не требуют новых тестов; конфигурационные тесты
  M-11 остаются в силе.

## FINAL_ACCEPTANCE_RECHECK — M-10
- Два независимых процесса теперь стартуют через барьер готовности: родитель
  дожидается отметок готовности обоих и только затем разрешает старт.
- Активный webhook проверяется настоящим локальным HTTP-запросом с заблокированным
  обработчиком; ответ 200 после снятия блокировки.
- Тест зависшей startup-стадии подтверждает её начало до сигнала.
- Тест конкурентной статистики изменяет состав пользователей и подписчиков, а не
  только флаг `daily`.
- Целевые прогоны: HTTP webhook 1/1, два процесса 1/1, startup 5/5,
  статистика 1/1, весь `test_stage5c` 64/64; `py_compile` и `git diff --check`
  — OK; PostgreSQL остановлена после прогонов.
- Тест финализации M-04: `tests/_m10_finalize_worker.py` +
  `Stage5cEntryPointFinalizationTests` — READY/GO-протокол, измерение начинается
  после готовности worker (импорт не включается в shutdown-бюджет); задача
  подавляет повторный `CancelledError`; тест падает при старой неограниченной
  финализации `asyncio.run()` и проходит после исправления (system Python:
  финализация 0,09 с < лимита 0,15 с; pinned venv: 4/4 OK).

## FINAL_ACCEPTANCE_RECHECK — продолжение этапа 5C: завершающее состояние M-04 / M-11 / M-10

- **M-04 (Sol, блокер) — закрыто в этой продолжении:** shutdown переведён на единый
  бюджет (`_request_stop` → `_shutdown_deadline`, `SHUTDOWN_BUDGET_SECONDS`);
  ожидание отмены стартовых стадий и фоновой задачи выполняется через
  `asyncio.wait` с таймаутом от остатка бюджета (`_await_cancellation`), повторное
  ожидание незавершённых задач после истечения бюджета не выполняется; порядок
  scheduler → HTTP → задачи (grace + cancel) → Telegram → PostgreSQL сохранён,
  `pool.terminate()` при таймауте/ошибке.
- **M-11 (Sol, блокер документации) — закрыто в этой продолжении:** SQL из
  `README.md` (строка 59–60) с `FROM pg_catalog.pg_roles WHERE rolname = current_user`
  выполнен под `lmu_bot_app` на локальной тестовой PostgreSQL: результат —
  `lmu_bot_app`, `true`, `true`; проверка выполнена, роль снята, сервер остановлен.
- **M-10 (Sol, регрессии) — закрыто в этой продолжении:** тест бюджета shutdown
  исправлен (бюджет 50 мс, задержка отмены 300 мс, допуск < 130 ms); задержанная
  отмена проверена для startup-стадии и активной задачи; HTTP-тест проверяет
  реальный `AppRunner.cleanup()`; прогон `tests.test_stage5c` — 61/61 OK.
- Фактические времена shutdown при бюджете 50 мс и задержанной отмене 300 мс:
  startup-стадия — 78 ms, активная задача — 47 ms (старый код: 188–203 ms).
- `python -m py_compile` (bot.py, db_schema.py, tests) — OK; `git diff --check` — OK;
  локальная PostgreSQL остановлена (pg_isready :55432 — no response).

## Итог по трём замечаниям Sol (M-04 / M-11 / M-10)

- M-04: закрыто реализацией единого бюджета и bounded ожиданием отмен.
- M-11: закрыто выполнением и подтверждением SQL-ролевой проверки.
- M-10: закрыто корректными регрессиями бюджета и HTTP-cleanup.

Оставшиеся ограничения: полный прогон тестов в обоих окружениях после этих правок
не выполнялся повторно (выполнялся только целевой модуль `tests.test_stage5c`);
реальное SIGTERM на Linux на релизном артефакте не проверялся.

## FINAL_ACCEPTANCE_RECHECK_2 — продолжение этапа 5C: закрытие M-04 / M-10

Sol, independent re-check: **NO-GO** — M-11 closed; **M-04 блокер** (finalization
asyncio.run unbounded); **M-10 частично**.

- **M-04 — закрыто в этой продолжении:** добавлены `_finalize_tasks(tasks, timeout)`
  и `_bot_main()`; finalization of leftover tasks выполняется через `asyncio.wait`
  с bounded timeout из остатка shutdown-бюджета (grace fallback), вместо неограниченного
  gather из `asyncio.run()` finalization; entry переведён на `asyncio.run(_bot_main())`.
- **M-10 — закрыто в этой продолжении:** HTTP-тест исправлен — `AppRunner.cleanup`
  патчился через атрибут экземпляра (недопустимо в aiohttp 3.14.5); заменён на
  патч метода класса (`patch.object(web.AppRunner, "cleanup", new=tracked_cleanup)`),
  реальный HTTP-запрос + реальный cleanup сохранены; добавлен regression-тест
  `test_finalization_after_main_is_bounded` (bounded finalization, детект дефекта).
- Целевые прогоны: `tests.test_stage5c` — **62/62 OK** в system Python (2.727 s) и
  pinned venv (2.579 s); HTTP `test_5c_recheck_m10_active_webhook_over_real_http` —
  **1/1 OK**.
- Фактическое время выхода процесса: замерены сценарии с бюджетом 50 ms и задержанной
  отменой 300 ms — startup-стадия 78 ms, активная задача 47 ms.
- `py_compile`, `git diff --check` — OK; PostgreSQL остановлена (no response :55432).

## Повторное ревью ChatGPT — M-04 / M-10 (текущая правка)

### M-04
- Пять shutdown-ожиданий (`pool.close`, `runner.cleanup`, `bot.session.close`,
  `loop.shutdown_asyncgens`, `_drain_entry` в точке входа) переведены с
  `REAL_WAIT_FOR` на `_await_within` / `_run_bounded`, использующие
  `REAL_WAIT` (`asyncio.wait`) с остатком единого бюджета.
  При истечении бюджета вложенная задача отменяется один раз и не ожидается:
  подавление повторной отмены больше не растягивает shutdown.
- Порядок scheduler → HTTP → задачи → Telegram → PostgreSQL, `pool.terminate()`
  при тайм-ауте и гарантии рассылок сохранены. `asyncio.run()` в точку входа
  не возвращался; `REAL_WAIT_FOR` остался только в стартовом
  `init_db_with_retry()`.
- Регрессии `Stage5cCleanupCancellationTests` (4 теста) проверяют упрямые
  cleanup-корутины для всех четырёх путей и доказывают старое поведение подменой
  `_await_within` на `asyncio.wait_for` (выход > бюджета + 0,2 с).

### M-10
- Регрессия финализации измеряет реальный выход OS-процесса (`proc.wait`),
  а не возврат `_run_entry()`; вычитается отдельно измеренная медиана
  завершения интерпретатора (baseline worker).
- READY-тайм-аут (60 с) отделён от тайм-аута выхода после GO (5 с / 10 с для
  старого входа). Импорт/отсутствие READY/ненулевой код/отсутствие EXIT —
  `_WorkerFailure`, а не `_ProcessExitTimeout`, поэтому не считаются детектом.
- Точка входа проверяется исполнением `__main__`-блока через AST + sentinel,
  а не строками исходника. Удалён недостижимый код после `return` в `_run_worker`.
- Старый вход детектируется: `test_old_entrypoint_is_detected_by_this_test`
  получает `_ProcessExitTimeout` только по тайм-ауту выхода после GO.

### Проверки
- System Python 3.11.9: `test_stage1 + test_stage2 + test_stage5c` — **201/201 OK**
  (70,409 с); `test_stage3 + test_stage5a` — **58/58 OK** (13,166 с).
- Pinned venv `lmu-stage1-venv` 3.11.9: те же прогоны — **201/201 OK** (112,501 с)
  и **58/58 OK** (13,208 с).
- Процесс после GO минус baseline: **0,094 с** (system) и **0,063 с** (venv)
  при лимите 0,20 с. Baseline: 0,375 с / 1,031 с.
- `py_compile` и `pip check` — OK в обоих окружениях; `git diff --check` — OK.
- Полный suite, PostgreSQL, commit, push, deploy и production не выполнялись.

## Согласованное изменение перед финальной приёмкой — единый формат расписания

- Добавлена общая функция `format_schedule_body(events, now, tz, label)`;
  она используется `cmd_schedule()` и обоими путями еженедельной рассылки
  (`_persistent_digest`, DB-less `weekly_digest`). shutdown и его тесты не
  изменялись, новых команд бота нет.
- Внешний вид пользовательского расписания сохранён (медали 🥉/🥈/🥇, группы
  Beginner / Intermediate / Advanced, серии, трассы, длительность, сгруппированные
  времена без дат, дедупликация). Пользовательское расписание читает актуальный
  кэш, рассылка — только утверждённый snapshot недели.
- Weekly gate, подписки, strict-once, lease, retry, manual hold, лимиты Telegram
  и защита от повторной отправки не тронуты.
- Новые регрессии `tests/test_schedule_format.py` (5 тестов): идентичность
  форматирования, группировка/дедупликация/отсутствие дат, часовые пояса и
  RU/UK/EN, использование snapshot в обоих путях рассылки.
- Целевые прогоны `test_stage1 + test_stage2 + test_stage3 + test_stage5c +
  test_schedule_format`: system Python **249/249 OK** (72,916 с), pinned venv
  **249/249 OK** (115,631 с). `py_compile` в обоих окружениях и
  `git diff --check` — OK.
- Полный suite, новый аудит, PostgreSQL, commit, push, deploy и production
  не выполнялись.

## FINAL_ACCEPTANCE_RECHECK_4 — два замечания исправлены

- **Длительность:** ключ в `format_schedule_body()` — `(category, (title, track))`;
  одинаковые серии в Beginner/Advanced сохраняют свои 30/45 мин. Исправление
  действует для кнопки и обоих путей рассылки.
- **DB-less доставка:** отправка переведена на `send_weekly_payload()` — длинный
  выпуск уходит одним полным документом, короткий сообщением. Проверки окна,
  сигнала и запрета перед вызовом Telegram, flood-остановка, отказ сервиса,
  запрет повтора `uncertain`, breaker, снятие подписки и устойчивость к ошибке
  `unsubscribe` сохранены. PostgreSQL-путь не менялся.
- **Регрессии:** `tests/test_schedule_format.py` — 12 тестов (длительность по
  категории, документ для >4096 символов с полным текстом, сообщение для
  короткого выпуска, остановка на system/decode/deferred, breaker после 10
  uncertain, продолжение после skipped/failed). Один тест `test_stage5c`
  обновлён под новый DB-less отправитель.
- Целевой прогон `test_stage1 + test_stage2 + test_stage3 + test_stage5c +
  test_schedule_format`: system Python **256/256 OK** (73,856 с), pinned venv
  **256/256 OK** (115,082 с); `py_compile` в обоих окружениях и
  `git diff --check` — OK. Shutdown не изменялся; полный suite, PostgreSQL,
  commit, push, deploy и production не выполнялись.

### Известный инфраструктурный риск (зафиксирован, не исправлялся)
- По `FINAL_ACCEPTANCE_RECHECK_4.md`: работа стандартного executor
  (асинхронный DNS через `loop.getaddrinfo()`) может пережить `loop.close()`;
  обычный выход Python ждёт поток без единого дедлайна. В пробе с локальным
  резолвером 650 мс и бюджетом 50 мс entry вернулся за 17,2 мс, процесс вышел
  через 1075,5 мс (без незавершённой работы — 473,2 мс). Код shutdown не
  трогался по ограничению области; требуется проверка настоящего SIGTERM на
  Linux на релизном артефакте.

## Минимальные исправления трёх тестов и финальный полный прогон

Production-код не менялся; исправлены только тесты:

- **A**: доставленное уведомление явно проверяется как повторно не захватываемое,
  затем создаётся свежее и успешно захватывается.
- **B**: абсолютный порог заменён на сравнение с baseline таймера того же event
  loop (`asyncio.sleep(BUDGET)`); проверка бюджета shutdown и тест обнаружения
  старого `wait_for`-дефекта сохранены.
- **C**: бюджет готовности worker'ов выводится из замеренного `import bot`
  (2× baseline), тайм-аут после GO выделен отдельно; барьер READY и конкурентный
  захват получателей не ослаблены.

- Целевые тесты A/B/C + обнаружение старого дефекта: **4/4 OK** в system Python
  (21,958 с) и **4/4 OK** в pinned venv (35,685 с).
- Полный suite напрямую (`python -m unittest discover -s tests -v`, без
  `run_all_tests.ps1`) с изолированной PostgreSQL:
  **System Python — Ran 355 tests in 210,273 с, OK**;
  **pinned venv — Ran 355 tests in 264,549 с, OK**. Пропусков нет, интеграционные
  модули выполнены в обоих прогонах.
- `py_compile`, `pip check` в обоих окружениях и `git diff --check` — OK.
- PostgreSQL остановлена: `pg_stop.ps1` — код 0, `pg_isready` — код 2,
  `pg_ctl status` — код 3, процессов `postgres` нет.
- Известный риск DNS/executor и обязательная проверка SIGTERM на Linux на
  релизном артефакте остаются в силе. Shutdown, новый аудит, рефакторинг,
  commit, push, deploy и production не выполнялись.
