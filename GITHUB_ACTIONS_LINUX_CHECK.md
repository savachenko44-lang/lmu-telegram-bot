# Linux-проверка Stage 5C через GitHub Actions

Подготовлено на ветке `fix/stage-1-3`, HEAD `e39de6275162f53d63d11f5be6a7c36bf43c9b1e`.
Production-код, существующие тесты Stage 5C и зависимости не изменялись.

## Запуск и границы

- Файл: `.github/workflows/linux-check.yml`.
- Триггеры: `workflow_dispatch` и `push` **только** на ветку `fix/stage-1-3`. `pull_request`, `schedule` и deployment-задач нет.
- `permissions: contents: read`; workflow не использует `secrets.*` и не обращается к Render, Supabase, Telegram или racecontrol.gg. Push-триггер нужен только для прогона на тестовой ветке и не запускает деплой.
- Проверка существующих workflows: в HEAD и во всей истории `.github/` отсутствует (`git log --all -- .github` пуст), автоматического деплоя в репозитории не было. Настройка Auto-Deploy на стороне Render — внешнее состояние сервиса, в этом изменении не трогалась.

## Окружение

- `ubuntu-24.04` (на `ubuntu-latest` = 26.04 нет сборки Python 3.11.9), `actions/setup-python@v5` с точной версией `3.11.9`.
- Сервис `postgres:16`, порт `55432:5432`, база `lmu_stage3_test`; это адрес, который ожидают integration-тесты (`LMU_TEST_DATABASE_URL`, `LMU_TEST_DB_CONFIRMED=1`).
- Все учётные данные фиктивные и зафиксированы в `EXPECTED_ENV`: `BOT_TOKEN=123456:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA`, `WEBHOOK_SECRET=test_secret_value`, `WEBHOOK_URL=https://example.invalid/webhook`, `REFRESH_SECRET=fake_refresh_secret`, `ADMIN_CHAT_ID=1`, `DATABASE_URL=postgresql://fake:fake@localhost:1/fake`.
- Шаг `preflight` требует **точного** совпадения всех этих значений; тестовый DSN обязан быть `postgresql://postgres:lmu_ci_test_password@127.0.0.1:55432/lmu_stage3_test` (хост только `127.0.0.1`, порт только `55432`), а `DATABASE_URL` — мёртвый `localhost:1`. Любые `supabase`/`render`/`telegram` в DSN или URL отклоняются.
- Шаг `imports` проверяет, что при запуске скрипта из `scripts/` корректно импортируются `bot.py`, `db_schema.py`, `aiogram`, `aiohttp` и `asyncpg` (корень репозитория добавляется в `sys.path` явно).

## Шаги проверки

1. `py_compile` для `bot.py`, `db_schema.py` и нового скрипта.
2. `preflight` (точные тестовые значения), `imports`, ожидание PostgreSQL.
3. `suite` — полный `unittest discover` (355 тестов). Любой `skipped` считается провалом.
4. `targeted` — именные Stage 5C-проверки состояния рассылки и `uncertain`:
   - `test_5c_h13_decode_error_is_uncertain_without_resend`;
   - `test_5c_sol_m04_signal_during_send_persists_confirmed_result`;
   - `test_5c_telegram_success_db_failure_keeps_uncertain_and_resumes_remainder`;
   - `test_5c_recheck_m10_active_webhook_over_real_http`;
   - `test_5c_recheck_c01_signal_during_final_sql_blocks_weekly`;
   - `test_5c_recheck_c01_signal_during_last_broadcast_sql`.
5. `prepare-db` — отдельная база `lmu_sigterm_test`, миграции `001`/`002`/`003`, ограниченный логин `lmu_bot_app`. Соединения открываются через `await asyncpg.connect()` и закрываются в `finally`. В той же базе создаются строки с общими `week_key=2026-11-24` и `kind=final_alert` (равенство проверяется сразу после INSERT).
6. `sigterm` — три сценария в отдельных процессах.
7. `dns` — отдельный замер известного риска.
8. Загрузка логов и замеров артефактом (`if: always()`).

## Протокол SIGTERM

`scripts/ci_linux_checks.py` запускает дочерний процесс с `LMU_CI_MODE=<сценарий>`, дожидается файла-маркера фазы, затем посылает **реальный `SIGTERM`** через `proc.send_signal(signal.SIGTERM)` и измеряет время до `proc.wait()` — до фактического выхода OS-процесса. Дочерний процесс импортирует `bot.py` и вызывает тот же `_run_entry()`, который вызывается в `__main__` (сам guards проверен тестом `Stage5cEntryPointFinalizationTests`); Telegram, RaceControl и planner заглушены, PostgreSQL — только изолированная база `lmu_sigterm_test`.

| Сценарий | Что проверяется | Дополнительно |
|---|---|---|
| `startup` | сигнал во время зависшей стадии запуска (`restore_schedule_from_db`) | процесс вышел с кодом 0, время ≤ 12 с |
| `webhook` | маркер `webhook_ready` плюс реальное принятие TCP-соединения на loopback перед POST; обработчик активен в момент сигнала | ответ 200, слушатель закрыт после выхода |
| `notify` | подготовка, отправка и проверка — одна база `lmu_sigterm_test`, один `week_key`/`kind`; воркер проверяет `current_database()` | ровно одна попытка отправки; конечное состояние строго `delivered`, `lease_until`/`error_code` пусты |

Дополнительно записывается внутреннее время worker'а (от обработчика сигнала до возврата `_run_entry()`), чтобы отделить бюджет shutdown от накладных расходов интерпретатора. Замеры попадают в `GITHUB_STEP_SUMMARY` и `sigterm_results.json` в артефактах.

## Известный риск DNS/executor

Отдельный шаг `dns` запускает задачу `loop.getaddrinfo()` с локальным медленным резолвером (650 мс) через стандартный executor. Родитель дожидается маркера `resolver_entered` (записывается **внутри** резолвера в потоке executor'а) и только после этого посылает `SIGTERM`. Затем сравниваются время возврата `_run_entry()` и время выхода процесса. Шаг остаётся **измерительным/информационным**: провал возможен только при инфраструктурном сбое (процесс не вышел за 20 с, нет маркера, ненулевой код, выход > 15 с). Отсутствие измеренной задержки фиксируется как «не воспроизведено в этом прогоне» и **не считается провалом**. Код shutdown не менялся, риск не устранён — как и зафиксировано в `FINAL_ACCEPTANCE_RECHECK_4.md`.

## Что проверено локально

Полный suite, новый аудит, запуск PostgreSQL, commit, push, merge, deploy и обращения к production — не выполнялись. Локально выполнены целевые проверки нового CI-инструмента: `py_compile`, разбор YAML, `preflight` и `imports` с точными тестовыми переменными (в том числе запуск из каталога `scripts/`), `%help`, статическое обнаружение 355 тестов. Реальный SIGTERM и замеры должны быть подтверждены прогоном workflow на Linux (вручную или push'ом в `fix/stage-1-3`).
