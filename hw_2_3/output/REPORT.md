# Отчёт по ДЗ 2.3 — SCD2 и исторический JOIN по расписанию
## 1. Набор данных и окружение

- Набор: `data/demo` — 6 000 событий, 100 пользователей, seed=42, `event_time` от 2026-01-01 00:10:55
  до 2026-02-01 08:29:58 UTC; рассылки: `data/demo/campaigns.csv` (25 рассылок).
- Стенд комплекта: Airflow 2.10.5 (LocalExecutor, PostgreSQL 16.6), PySpark 3.5.4 `local[2]`, Hadoop 3.3.4,
  Java 17, RustFS 1.0.4. Запуск: `cp .env.example .env && docker compose up -d --build` (подробно в `SOLUTION.md`).
- Результаты: `s3a://hw23/results/demo/user_scd2/snapshot_date=D/`,
  `s3a://hw23/results/demo/campaign_recipients/calculation_date=D/` (Parquet), выгрузка в `output/results/`.

## 2. DAG

`dags/hw23_scd2_campaign_recipients.py`: `build_user_scd2 → build_campaign_recipients`,
`CronDataIntervalTimetable("0 0 * * *", UTC)`, `start_date=2026-01-23`, `end_date=2026-01-25`, `catchup=True`,
`max_active_runs=1`, `retries=1`. Контекст (`dag_id`, `run_id`, `task_id`, `data_interval_start/end`) передаётся
в Spark-расчёты аргументами командной строки; между задачами через XCom передаётся только путь к снимку.

| run_id | run_type | интервал | build_user_scd2 | build_campaign_recipients |
|---|---|---|---|---|
| scheduled__2026-01-23T00:00:00+00:00 | scheduled | [01-23 00:00, 01-24 00:00) | success | success |
| scheduled__2026-01-24T00:00:00+00:00 | scheduled | [01-24 00:00, 01-25 00:00) | success | success |
| scheduled__2026-01-25T00:00:00+00:00 | scheduled | [01-25 00:00, 01-26 00:00) | success | success |

**[ВСТАВИТЬ]** скриншоты Grid и Browse → DAG Runs; `output/airflow_runs_before_rerun.txt`.

## 3. Проверка 1 — снимки SCD2

| snapshot_date | строк | пользователей | текущих версий | дубли ключа | пересечения | лишние версии | будущие события |
|---|---|---|---|---|---|---|---|
| 2026-01-23 | 961 | 100 | 100 | 0 | 0 | 0 | 0 |
| 2026-01-24 | 995 | 100 | 100 | 0 | 0 | 0 | 0 |
| 2026-01-25 | 1036 | 100 | 100 | 0 | 0 | 0 | 0 |

Также проверено, что `valid_to` равно `valid_from` следующей версии, `is_current ⇔ valid_to IS NULL`, NULL нет
нигде, кроме `valid_to`, а число строк совпадает с числом смен состояния, независимо посчитанным SQL по исходным
событиям. Код проверок: `jobs/hw23_checks.py::scd2_checks`.

## 4. Проверка 2 — витрина получателей

| calculation_date | campaign_id | email_domain | send_at | получателей |
|---|---|---|---|---|
| 2026-01-23 | 11 | mail.example | 2026-01-23 07:18:34 | 10 |
| 2026-01-23 | 16 | post.example | 2026-01-23 03:02:59 | 23 |
| 2026-01-23 | 23 | example.com | 2026-01-23 11:37:34 | 20 |
| 2026-01-24 | 21 | inbox.example | 2026-01-24 05:07:48 | 25 |
| 2026-01-25 | 19 | webmail.example | 2026-01-25 05:32:10 | 22 |

Для каждой даты: дублей `(campaign_id, user_id)` — 0; домен совпадает; `send_at ∈ [user_valid_from, user_valid_to)`;
каждая строка соответствует версии из снимка SCD2 за ту же D. Полнота подтверждена независимым эталоном
(версия с максимальным `valid_from ≤ send_at`, `exceptAll` в обе стороны — 0/0).

### Контрольные примеры (data/fixtures)

| Рассылка | Случай | Ожидание | Результат |
|---|---|---|---|
| 101 example.com 01-23 09:00 | до смены почты | 1001 (старая версия) | совпало |
| 102 example.com 01-23 12:00 | ровно в `valid_to` старой версии 1001 | 1001 не попадает, 1002 (`valid_from`=12:00) попадает | совпало |
| 103 mail.example 01-23 12:00 | ровно в `valid_from` новой версии | 1001 | совпало |
| 104 mail.example 01-23 11:59:59 | на секунду раньше смены | 0 получателей | совпало |
| 105 mail.example 01-24 00:00 | смена в полночь | 1001, 1002 | совпало |
| 106 / 107 inbox.example 18:00 / 17:59:59 | первое событие профиля / до него | 1003 (домен `Inbox.Example`) / 0 | совпало |
| 109 mail.example 01-25 09:00 | повтор события не создаёт версию | 1001, версия с 01-24 09:00 | совпало |
| 110 example.com 01-25 23:59:59 | последняя секунда суток | 1004 | совпало |
| 115 `MAIL.EXAMPLE` 01-25 13:00 | регистр домена, смена логина | 1001 с логином `alice_new` | совпало |
| 116 mail.example 01-25 19:00 | возврат A→B→A | 1001, новая (5-я) версия | совпало |
| 113 absent.example | нет домена | 0 | совпало |
| D=2026-01-21 | нет событий и рассылок | пустые `user_scd2` и `campaign_recipients` — Parquet с полной схемой | совпало |
| D=2026-01-27 | только рассылка 114 absent.example | пустая витрина — Parquet со схемой | совпало |

Событие 1001/1005 от 2026-01-26 00:00 не попадает в снимок за 25.01 (строгая граница `< data_interval_end`).
Подробно: `output/fixtures_checks.txt`.

### План JOIN и стратегия

`BroadcastHashJoin Inner BuildRight`: справа — рассылки за сутки (1–3 строки) в `BroadcastExchange`;
ключ — `lower(substring_index(user_email,'@',-1)) = lower(email_domain)`; дополнительное условие JOIN —
`valid_from <= send_at AND (valid_to IS NULL OR send_at < valid_to)`. Снимок SCD2 читается одной стадией без
shuffle. Выбор основан на ДЗ 2.2 (задача 1): auto и broadcast показали лучшие медианы (1,90 с и 1,99 с против
2,94 с у shuffle_hash и 3,11 с у merge), shuffle был нулевым. Справочник рассылок за сутки на порядки меньше
порога broadcast, поэтому broadcast задан явно, чтобы стратегия не зависела от статистики.
Полный план — в конце `output/checks_report_after_rerun.txt` (`isFinalPlan=true`).

## 5. Проверка 3 — метаполя

**[ВСТАВИТЬ]** таблицу «3. Метаполя» из `output/checks_report_after_rerun.txt`: в каждой партиции один
набор `_dag_id/_run_id/_task_id/_data_interval_*` и один `_loaded_at` (min = max).
Проверено: NULL в метаполях нет; интервал равен суткам с 00:00 UTC, дата партиции = дата начала интервала;
`_task_id` соответствует таблице; у обеих задач одной даты одинаковые `_run_id` и интервал;
`_loaded_at` второй задачи не раньше первой.

## 6. Проверка 4 — повторный расчёт

Сделана копия `results/demo/_backup/before_rerun/` (6 Parquet-файлов), затем Clear обеих задач запуска
`scheduled__2026-01-23T00:00:00+00:00` (попытка 2 у обеих задач).

| Таблица | Дата | Что сравнивалось | before−after / after−before | Строк до/после |
|---|---|---|---|---|
| user_scd2 | 2026-01-23 | бизнес-поля + snapshot_date | 0 / 0 | 961 / 961 |
| user_scd2 | 2026-01-24, 01-25 | все поля, включая метаполя | 0 / 0 | 995 / 995; 1036 / 1036 |
| campaign_recipients | 2026-01-23 | бизнес-поля + calculation_date | 0 / 0 | 53 / 53 |
| campaign_recipients | 2026-01-24, 01-25 | все поля, включая метаполя | 0 / 0 | 25 / 25; 22 / 22 |

За 23.01 `_run_id` не изменился (Clear внутри того же DAG run), а `_loaded_at` обновился — значит, данные
действительно перезаписаны. Полных дублей строк нет. **[ВСТАВИТЬ]** `output/checks_compare_after_rerun.txt`,
скриншот попытки 2.
