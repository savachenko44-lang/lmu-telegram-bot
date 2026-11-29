# FIX_PLAN_STAGE_4 — LMU Schedule Bot, новая административная панель

> **Статус:** только план. Код, БД, тесты и production не изменяются до отдельного разрешения владельца.
>
> **База:** `D:\OpenCode\lmu-bot`, ветка `fix/stage-1-3`, HEAD `7e23f8b66c017886157ec90eaefd9ffc55b7a3df`.
>
> **Сохраняются:** Stage 1–3, 176 тестов, пользовательский интерфейс, логика рассылки, ручной запуск/возобновление, административные команды.

## 1. Цель Stage 4

Переделать административную панель Telegram в единую панель с четырьмя подразделами и главной сводкой. Панель должна использовать уже существующие данные и не дублировать бизнес-логику Stage 3.

Главная панель:

```text
👥 Пользователи | 📨 Рассылка
🏁 Расписание | ⚙️ Система
🔄 Обновить расписание | 📢 Объявление
```

Подразделы имеют кнопки `Обновить` и `Назад`.

## 2. Источники данных и ограничения

| Показатель | Источник | Примечание |
|---|---|---|
| Всего пользователей | `users` | `COUNT(*)` |
| Подписчики | `subscribers WHERE daily=1` | Добровольная подписка сохраняется |
| Процент подписанных | вычисление | `subscribers_daily / users * 100`, при 0 пользователей показывать `0%` |
| Активные 24ч/7д/30д | `users.last_seen` | Достоверно при наличии `last_seen` |
| Новые 7/30д | `users.first_seen` | Достоверно при наличии `first_seen` |
| Языки | `subscribers.lang` | Группировка, пустые значения как `ru` |
| Получатели недели | `lmu_week_recipient` | Количество строк по `week_key` |
| Отправлено/ошибки/deferred/uncertain/skipped | `lmu_week_recipient.status` | Терминальные статусы не повторяются |
| Успешность | вычисление | `sent / recipients * 100` |
| История 10 недель | `lmu_week_state` + агрегаты получателей | Сортировка по `week_key DESC` или `updated_at DESC` |
| RaceControl состояние | `_last_rc_attempt`, `_last_rc_success`, `_last_rc_update`, `load_events()` | В памяти процесса; после рестарта часть данных отсутствует |
| Следующее обновление | `scheduler.get_jobs()` | Минимальный `next_run_time` среди рабочих задач |
| Подтверждение недели | `lmu_week_state` | `control_state`, `confirmed_at`, `snapshot_id`, `control_captured_at` |
| PostgreSQL | `SELECT 1`, пул | Фактическая доступность, а не только `DB_POOL` |
| Планировщик | `scheduler.running`, jobs | Без раскрытия внутренних деталей |
| Uptime | `_boot_monotonic` | С момента старта процесса |
| Версия | `APP_VERSION`/`STAGE3_VERSION` | Версия приложения |
| Последняя ошибка | `_last_rc_attempt.error` или `_last_error` | Если ошибок нет — `нет` |

## 3. Новые и изменяемые элементы

### 3.1. Команды и callback_data

Сохранить `/admin`, `/health`, `/refresh`, `/broadcast`, `/admin` digest-команды.

Новые callback_data:

- `admin:panel` — главная панель
- `admin:users` — пользователи
- `admin:digest` — недельная рассылка
- `admin:schedule` — расписание
- `admin:system` — система
- `admin:refresh` — существующий
- `admin:broadcast` — существующий
- `admin:back` — возврат на главную панель

Существующие `adm:st`, `adm:st:<token>`, `adm:rs:<token>` остаются.

### 3.2. Клавиатура

Главная панель — два столбца:

```python
[
  [users_btn, digest_btn],
  [schedule_btn, system_btn],
  [refresh_btn, broadcast_btn],
]
```

Подразделы:

```python
[
  [refresh_btn],
  [back_btn],
]
```

Для digest-подраздела дополнительно показывать кнопки ручного запуска/возобновления, если состояние позволяет.

### 3.3. Обработчики

- `cmd_admin` выводит главную панель.
- `cb_admin_panel` — главная сводка.
- `cb_admin_users`, `cb_admin_digest`, `cb_admin_schedule`, `cb_admin_system` — подразделы.
- `cb_admin_back` — возврат.
- `cb_admin_refresh`, `cb_admin_broadcast`, `cb_admin_health` остаются для совместимости; `cb_admin_health` может вызывать ту же функцию, что `cb_admin_system`.

Все обработчики проверяют `ADMIN_CHAT_ID` и `callback.from_user.id`. Неавторизованный пользователь получает молчаливый отказ.

## 4. Форматы данных

### 4.1. Пользователи

```sql
SELECT COUNT(*) FROM users;
SELECT COUNT(*) FROM subscribers WHERE daily = 1;
SELECT COUNT(*) FROM users WHERE last_seen >= NOW() - INTERVAL '1 day';
SELECT COUNT(*) FROM users WHERE last_seen >= NOW() - INTERVAL '7 days';
SELECT COUNT(*) FROM users WHERE last_seen >= NOW() - INTERVAL '30 days';
SELECT COUNT(*) FROM users WHERE first_seen >= NOW() - INTERVAL '7 days';
SELECT COUNT(*) FROM users WHERE first_seen >= NOW() - INTERVAL '30 days';
SELECT COALESCE(lang, 'ru'), COUNT(*) FROM subscribers GROUP BY 1;
```

### 4.2. Недельная рассылка

Для текущей недели:

```sql
SELECT status, COUNT(*) FROM lmu_week_recipient WHERE week_key = $1 GROUP BY status;
```

История 10 недель:

```sql
SELECT week_key, send_started_at, send_completed_at, recipients_frozen_at
FROM lmu_week_state
ORDER BY week_key DESC
LIMIT 10;
```

Агрегаты получателей для каждой недели можно получить отдельными запросами или одним `GROUP BY week_key`. Чтобы не усложнять, использовать один запрос:

```sql
SELECT week_key, status, COUNT(*) FROM lmu_week_recipient GROUP BY week_key, status;
```

Затем собрать в памяти 10 недель.

### 4.3. Расписание

Использовать `_last_rc_attempt`, `_last_rc_success`, `_last_rc_update`, `load_events()`, `get_week_row(manual_cycle_key(now))` или `racing_week_start(now)`.

Показывать:

- состояние RaceControl: `OK`/`ошибка`
- последняя попытка
- последнее успешное обновление
- следующее запланированное обновление
- количество событий
- состояние недели: `control_state`, `confirmed_at`, `snapshot_id`

### 4.4. Система

Использовать:

- `SELECT 1`
- `DB_POOL.get_size()` / `get_idle_size()`, если доступно
- `scheduler.running`
- `len(scheduler.get_jobs())`
- минимальный `next_run_time`
- `_boot_monotonic`
- `APP_VERSION`
- `_last_rc_attempt.error` или `_last_error`

## 5. Изменения схемы БД

На Stage 4 отдельная миграция не требуется. Все показатели получаются из существующих таблиц `users`, `subscribers`, `lmu_week_state`, `lmu_week_recipient`, `lmu_schedule_state`.

Если позже потребуется хранить историю ошибок приложения или агрегаты, это должно быть отдельно обосновано и вынесено в отдельную миграцию. В рамках Stage 4 изменение схемы не рекомендуется.

## 6. Сохранение функциональности

- `/health` сохраняется.
- `/refresh` сохраняется.
- `/broadcast` сохраняется.
- `/admin` сохраняется, но выводит новую панель.
- Digest status/start/resume сохраняются.
- Пользовательский интерфейс не меняется.
- Логика Stage 3 не меняется.

## 7. Обработка недоступности БД и Telegram

- Если БД недоступна, показывать `БД недоступна`, а не traceback.
- Если `DB_POOL is None`, панель всё равно открывается, но DB-метрики показываются как недоступные.
- Если Telegram API недоступен, показывать статус, но не прерывать панель.
- Если scheduler не запущен, показывать `остановлен`.

## 8. Тесты

Сохранить существующие 176 тестов. Добавить:

### Unit

- авторизация администратора для новых callback;
- неавторизованный пользователь получает молчаливый отказ;
- главная панель содержит две кнопки в каждом ряду;
- подразделы содержат `Обновить` и `Назад`;
- форматирование процентов при нуле;
- недоступная БД не вызывает исключение;
- scheduler без задач возвращает `нет данных`;
- история 10 недель ограничивается 10 строками.

### Integration

- агрегаты пользователей на изолированной PostgreSQL;
- агрегаты недельной рассылки на изолированной PostgreSQL;
- отсутствие доступа у `PUBLIC` сохраняется.

## 9. Риски

1. RaceControl-метрики хранятся в памяти процесса и теряются при рестарте.
2. `users.last_seen` зависит от activity middleware, поэтому активность приблизительная.
3. История 10 недель зависит от сохранённых `lmu_week_state`.
4. При недоступности БД часть метрик недоступна.
5. Новая панель не должна менять команды и callback_data Stage 3.

## 10. Порядок реализации

1. Добавить функции сбора метрик.
2. Добавить форматирование панели.
3. Добавить callback-обработчики.
4. Обновить `/admin`.
5. Добавить тесты.
6. Прогнать полный набор тестов.
7. Обновить отчёт Stage 4.

## 11. Критерии приёмки

- Все 176 существующих тестов проходят.
- Новые тесты проходят.
- Доступ только по `ADMIN_CHAT_ID`.
- Пользовательский интерфейс не изменён.
- Логика рассылки Stage 3 не изменена.
- Нет утечки секретов в ответах и логах.
- Нет изменения production.
## 12. Уточнения реализации

1. Следующее обновление расписания вычислять только по задачам обновления RaceControl (`daily_update_job`), исключая `reconcile`, `cleanup_inactive` и другие служебные задачи.
2. История последних 10 рассылок не включает будущие контрольные недели; сортировка и фильтрация по `week_key`.
3. Кнопка `Обновить` в подразделах обновляет только статистику. Принудительный парсинг остаётся отдельной кнопкой главной панели.
4. Неизвестные показатели отображаются как `Нет данных`. Последнее успешное обновление берётся из PostgreSQL (`lmu_schedule_state`), если in-memory данные недоступны.
5. Все административные функции запрещают доступ при отсутствующем или некорректном `ADMIN_CHAT_ID`. Старые callback сохраняются для совместимости.
6. Статусы получателей отображаются раздельно: `pending`, `sending`, `sent`, `deferred`, `failed`, `uncertain`, `skipped`. `sent` не трактуется как подтверждение прочтения.
