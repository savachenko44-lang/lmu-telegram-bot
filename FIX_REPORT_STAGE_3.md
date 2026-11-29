# FIX_REPORT_STAGE_3 — LMU Schedule Bot, редакция после ревью

> Исполнитель: HY4. Stage 3 по `FIX_PLAN_STAGE_3.md`, редакция 3 + обязательные уточнения владельца.
>
> **Commit, push, deploy, reset, checkout и production-миграция не выполнялись.** Код передан на повторное независимое ревью ChatGPT.

## 1. Состояние

| Параметр | Значение |
|---|---|
| Директория | `D:\OpenCode\lmu-bot` |
| Ветка | `fix/stage-1-3` |
| HEAD | `96f7223de2ee33a31b96c609b3556affd3fec3e3` |
| Stage 1/2 | зафиксированы локальными коммитами, 129 тестов сохранены |
| Production | не изменялся |

## 2. Выявленные дефекты и выполненные исправления

| № | Дефект ревью | Исправление |
|---|---|---|
| 1 | Ручные режимы не пересчитывали `now` после await и не передавали `manual=True` в persistent digest | В `cb_admin_digest_start`/`cb_admin_digest_resume` время пересчитывается после загрузки/БД; `_persistent_digest(..., manual=True)` и `db_week_confirmed(..., manual=True)` |
| 2 | Автоматическое окно применялось к ручному режиму | `verify_week_confirmation(manual=True)` использует `[16:25; следующий вторник 10:00)`, автоматический gate остался `[10:25; 16:25)` |
| 3 | Вecondary Tuesday 00:00–10:00 использовал неверный `week_key` | Добавлен `manual_cycle_key(now)`: до вторника 10:00 ручное окно относится к предыдущей неделе |
| 4 | Confirm_token не был привязан к snapshot и состоянию недели | `_make_confirm` хранит `(mode, week_key, snapshot_id, TTL)`; `_consume_confirm` однократно потребляет токен с TTL 5 мин; handler проверяет `manual_hold`, `snapshot_id`, режим и `send_started_at` |
| 5 | Администратору сообщалось об успехе при частичной рассылке | После `_persistent_digest` читается `send_completed_at`; текст «завершена» или «выполнена частично» |
| 6 | `finish_job(completed)` в `finally` при ошибке/отмене | В `weekly_cycle` и `_persistent_digest` итог вычисляется: completed только при `send_completed_at`, иначе planned/expired |
| 7 | Retry-задачи не сохранялись в PostgreSQL до планирования | Добавлен `reschedule_job()`; все повторы создают/обновляют `lmu_job` со статусом planned до `scheduler.add_job` |
| 8 | Повторный захват задачи блокировался completed | `claim_job()` использует один SQL c CTE `active` и `NOT EXISTS`; `reschedule_job()` переводит completed в planned |
| 9 | Reconcile не восстанавливал пропущенные/незавершённые циклы | Reconcile проверяет absence week row, partial digest, due retries, использует `result_from_db()`, планирует восстановление в автоматическом окне; уведомления — через `lmu_admin_notification` |
| 10 | Ложные уведомления за периоды до Stage 3 | Проверка `lmu_schema_meta.applied_at`: неделя старше даты внедрения пропускается |
| 11 | Safe_send внутренние ретраи давали неизвестный результат | Добавлен `send_weekly_message()` с одной попыткой: OK→sent, RetryAfter→deferred+next_retry_at, network/server/timeout→uncertain, permanent→failed/skipped |
| 12 | При circuit breaker текущий получатель не фиксировался | Статус фиксируется до break; `uncertain` не повторяется автоматически |
| 13 | claim_recipient не проверял владение job, lease, manual_hold, окно и подписку atomically | SQL UPDATE с EXISTS на `lmu_job`, `lmu_week_state`, `subscribers`, условиями attempt/lease/window/attempts |
| 14 | Heartbeat мог воскресить истёкший lease | `heartbeat_job()` теперь возвращает `ok`/`lost`, SQL требует `lease_until > now()`; при `lost` отправка прекращается |
| 15 | Обычная публикация меняла confirmed-метаданные | `publish_schedule()` обновляет только расписание/технические signature/load times; `confirm_week_snapshot()` — отдельная транзакция |
| 16 | При ошибке PostgreSQL возвращался SUCCESS и менялся last_success | `publish_schedule()` вызывается до фиксации успеха; при ошибке — `FAILED_WRITE`, `last_success` не изменяется |
| 17 | После рестарта расписание бралось из локального файла | Добавлен `restore_schedule_from_db()`: PostgreSQL — источник истины, локальный файл — производный кэш |
| 18 | Административная статистика была переработана | Восстановлен формат Stage 1 «Последнее обновление / Last update», новая статистика добавлена отдельными строками |
| 19 | Сигналы устанавливались после H9 retry | Обработчики SIGTERM/SIGINT устанавливаются до `init_db_with_retry()`; shutdown прерывает retry |
| 20 | Тест `test_two_workers_one_recipient` был бессмысленным | Заменён на проверку единственного успешного резервирования; добавлен реальный интеграционный тест с двумя независимыми соединениями PostgreSQL |

Уже принятые ранее исправления сохранены: очистка `lease_until` в `finish_recipient()` и условный REVOKE для отсутствующих ролей `anon`/`authenticated`.

## 2.1 Дополнительные исправления после независимого ревью

| № | Замечание | Результат |
|---|---|---|
| 1 | `publish_schedule` перезаписывал метаданные подтверждённого снимка | Обычная публикация обновляет только `lmu_schedule_state`; `lmu_week_state` подтверждённые метаданные не меняются |
| 2 | `claim_job` не сериализовал разные `job_id` одной недели | Добавлены транзакция и `pg_advisory_xact_lock(hashtext(week_key))` |
| 3 | Интеграционный тест резервирования использовал упрощённый SQL | Тест переведён на реальный `bot.claim_recipient` через пул/независимые соединения |
| 4 | Широкий пример GRANT в миграции | Удалён пример `GRANT ... ON ALL TABLES`; RLS/REVOKE сохранены |
| 5 | `reconcile` не восстанавливал не начатую рассылку | Добавлено восстановление при `send_started_at IS NULL` |
| 6 | Telegram `RetryAfter` | Массовая отправка прекращается, получатель фиксируется как `deferred`, создаётся partial-уведомление |
| 7 | `confirm_week_snapshot` не принимал явный `week_key` | Добавлен параметр `week_key`; ручной запуск передаёт целевой ключ |
| 8 | Fencing/условные UPDATE/committed capture | Добавлены проверки результата условных UPDATE, защита от устаревшего воркера и отсутствия committed capture |

Не подтверждённые как дефекты: отдельная роль приложения без RLS-политики корректно видит 0 строк; широкий GRANT удалён.

## 2.4 Финальное точечное замечание

| № | Замечание | Результат |
|---|---|---|
| 1 | `finish_recipient` не объединял обновление получателя и глобальный `next_retry_at` в одну транзакцию | Добавлены `conn.transaction()`, проверка rowcount условного UPDATE и rollback при неуспешной записи; добавлен PG-тест атомарности |

## 2.3 Уточнения третьего независимого ревью

| № | Замечание | Результат |
|---|---|---|
| 1 | `set_recipient_status` имел неверную нумерацию SQL-параметров | Исправлено на `$3`/`$4`; добавлен регрессионный тест |
| 2 | Глобальная задержка `RetryAfter` для всей недельной рассылки | Добавлено поле `lmu_week_state.next_retry_at`; учитывается в `_digest_rows`, `claim_recipient`, `finish_recipient`, reconcile |
| 3 | Восстановление зависшего `in_progress` control capture | `begin_control_capture` теперь может перезаписать зависший capture; добавлен PG-тест |
| 4 | Повтор административных уведомлений при неизвестном результате Telegram | `deliver_admin_notifications` фиксирует `uncertain` вместо повторного `pending` |

## 2.2 Уточнения второго независимого ревью

| № | Замечание | Результат |
|---|---|---|
| 1 | `return False` внутри транзакции `publish_schedule` не откатывал изменения | Условные неуспешные записи теперь `raise RuntimeError`, транзакция откатывается; добавлен PG-тест отсутствия частичных изменений |
| 2 | `db_week_confirmed` принимал отсутствующий capture | Теперь `capture is None` отклоняется |
| 3 | Глобальная задержка `RetryAfter` | Сохраняется в `next_retry_at` и учитывается `claim_recipient`; покрыто существующими тестами |
| 4 | Преждевременные уведомления до 16:25 UTC | Вне ручного окна уведомление остаётся `pending`, а не `delivered` |
| 5 | RLS отдельной роли | Добавлен тест разрешённых операций с минимальными правами и политикой |

## 3. Изменённые файлы

| Файл | Изменение |
|---|---|
| `bot.py` | H9, persistent state, jobs/lease/reconcile, manual admin, notifications, shutdown, health/metrics, admin stats |
| `migrations/001_stage3.sql` | CHECK/FK/индексы/RLS/REVOKE/версия; условное отсутствие Supabase-ролей сохранено |
| `tests/test_stage1.py` | не изменялся при исправлениях Stage 3 |
| `tests/test_stage2.py` | не изменялся при исправлениях Stage 3 |
| `tests/test_stage3.py` | 24 теста, добавлены сценарии ревью |
| `tests/test_stage3_integration.py` | 12 тестов на реальной изолированной PostgreSQL |
| `scripts/pg_start.ps1`, `pg_stop.ps1`, `run_integration_tests.ps1`, `run_all_tests.ps1` | управление локальным тестовым кластером |
| `FIX_PLAN_STAGE_3.md` | план (без изменений в этой итерации) |
| `FIX_REPORT_STAGE_3.md` | настоящий отчёт |

## 4. Технические решения

- PostgreSQL — единственный источник состояния недели, расписания, получателей, задач и уведомлений; локальный `rc_schedule.json` — производный кэш.
- Advisory lock используется только для коротких транзакций; сетевые вызовы вне транзакций.
- Защита от гонок: `claim_job` (один SQL с CTE), `claim_recipient` (conditional UPDATE с EXISTS), `confirm_token` (однократное потребление), `_weekly_dispatch_lock`.
- Telegram→status: sent / deferred / uncertain / failed / skipped; uncertain и sent не повторяются.
- Окна UTC: автоматическая подготовка 10:25, отправка `[10:30; 16:25)`, ручное управление `[16:25; следующий вторник 10:00)`.
- Control capture: `[T−7 дней 10:00; T 10:00)`, после 10:00 — для `T+7`; in_progress до загрузки; публикация atomically.
- Shutdown: shutting_down → scheduler → HTTP → tasks → Telegram → DB, общий бюджет 25 с.

## 5. Локальное PostgreSQL окружение

| Параметр | Значение |
|---|---|
| Тип | Portable PostgreSQL 16.4 без регистрации службы и автозапуска |
| Каталог | `C:\Users\savac\.local\share\opencode\lmu-pg` |
| Бинaries | `...\lmu-pg\pg16\pgsql\bin` |
| Данные | `...\lmu-pg\pg16-data` |
| Адрес | `127.0.0.1:55432`, только loopback |
| База | `lmu_stage3_test`, отдельные тестовые учётные данные |
| Переменные | `LMU_TEST_DATABASE_URL`, `LMU_TEST_DB_CONFIRMED=1` |
| Скрипты | `scripts/pg_start.ps1`, `pg_stop.ps1`, `run_integration_tests.ps1`, `run_all_tests.ps1` |

Пароль, DSN и данные кластера не хранятся в Git. Тесты дополнительно проверяют loopback host, порт 55432, имя базы `lmu_stage3_test`, явное подтверждение и отличие от рабочей `DATABASE_URL`. После тестов PostgreSQL остановлена.

## 6. Результаты тестирования

| Проверка | Результат |
|---|---|
| `python -m py_compile bot.py tests/test_stage1.py tests/test_stage2.py tests/test_stage3.py tests/test_stage3_integration.py` | exit 0 |
| Системный Python 3.11.9, полный набор | **Ran 176 tests — OK**: прошли 176, упали 0, пропущены 0 |
| Venv: aiogram 3.13.1 / aiohttp 3.10.5 / asyncpg 0.29.0, полный набор | **Ran 176 tests — OK**: прошли 176, упали 0, пропущены 0 |
| Из них Stage 1/2 | 129 тестов |
| Из них Stage 3 unit | 29 тестов |
| Из них Stage 3 integration (реальная PostgreSQL) | 18 тестов |
| `git diff --check` | exit 0 |
| Проверка diff на секреты | совпадений нет |

Версии: Python 3.11.9, PostgreSQL 16.4, aiogram 3.32.0 (системное) / 3.13.1 (venv), aiohttp 3.14.5 / 3.10.5, asyncpg 0.29.0 (venv).

Интеграционно проверено: повторная миграция, CHECK/FK/индексы, RLS и отдельная роль приложения, 90-day retention с защитой активных циклов, manual_hold, два воркера на один получатель с двух соединений, lease/fencing, RetryAfter после перезапуска, control capture для следующего вторника, восстановление уведомлений, отсутствие доступа у PUBLIC.

Production Telegram API, Supabase, Render и RaceControl в тестах не использовались.

## 7. Сохранение административных функций

Проверено сохранение формата `/health` и Admin health Stage 1: пользователи, подписчики, расписание, «Последнее обновление / Last update», Telegram/БД статусы. Команды `/refresh`, `/admin`, `/broadcast`, feedback, проверка прав администратора и кнопки сохранены. Новая статистика недели добавлена отдельными строками. Полная переработка админ-панели не начиналась (Stage 4).

## 8. Оставшиеся риски и ограничения

1. Telegram не имеет idempotency key: uncertain-отправки пропускаются во избежание дублей; exactly-once не обещается.
2. Startup/reconcile восстанавливает состояние только из PostgreSQL; при недоступности БД уведомление и рассылка откладываются до восстановления.
3. Admin confirm_token живёт в памяти процесса; после перезапуска старые кнопки недействительны.
4. Production-миграция не применялась; владелец должен выполнить её вручную после ревью и backup.
5. Старый вторничный cron `GET /refresh?token=...` несовместим с POST + header; отключается владельцем после успешного перехода. `GET /` каждые 10 минут сохраняется.
6. Перед финальным деплоем обязательны ротация `REFRESH_SECRET` и наличие `WEBHOOK_SECRET`.
7. Полная проверка RLS с реальной production-ролью Supabase не выполнялась; в интеграции использована отдельная тестовая роль.

## 9. Действия владельца перед деплоем

1. Сделать backup пользовательских таблиц и текущих `lmu_*`.
2. Подтвердить роль приложения, права и RLS; при необходимости заменить шаблон GRANT в миграции.
3. Вручную применить `migrations/001_stage3.sql`; повторное применение безопасно.
4. Задать `WEBHOOK_SECRET`, ротировать `REFRESH_SECRET`, обновить защищённый вызов `/refresh`.
5. Отключить старый cron `GET /refresh`; сохранить `GET /`.
6. Провести staging-наблюдение вне вторничного окна, затем в ближайший вторник.
7. При откате — остановить инстанс до повторного перехода на Stage 3; таблицы и историю не удалять.

## 10. Git status

```
## fix/stage-1-3
 M bot.py
?? FIX_PLAN_STAGE_3.md
?? FIX_REPORT_STAGE_3.md
?? data/rc_schedule.json
?? graphify-out/
?? migrations/
?? qr.png
?? scripts/
?? test.ics
?? tests/test_stage3.py
?? tests/test_stage3_integration.py
```

`git diff --stat` (только отслеживаемые файлы):

```
 bot.py | 1386 ++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++----
 1 file changed, 1317 insertions(+), 69 deletions(-)
```

Commit, push, deploy, reset и checkout не выполнялись. Остановка для повторного независимого ревью ChatGPT.
