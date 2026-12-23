# Отчёт по ДЗ 2.3

Все файлы, на которые ссылается отчёт, лежат в `output/reports/`. Выгрузка партиций — в `output/results/demo/`.
Инструкция запуска — в [README.md](README.md).

Код проверок — `jobs/hw23_checks.py`:

| Проверка | Функция | Запуск |
|---|---|---|
| 1 | `scd2_checks` | `hw23_checks.py report` |
| 2 | `recipients_checks` | `hw23_checks.py report` |
| 3 | `meta_checks` | `hw23_checks.py report` |
| 4 | `cmd_compare` | `hw23_checks.py compare` |
| контрольные примеры | `cmd_fixtures` | `hw23_checks.py fixtures` |

## 1. Набор данных

- **Исходные данные:** `data/demo` из комплекта. Это 6 000 событий профилей в 6 CSV-файлах, 100 пользователей, seed=42.
  `event_time` — с 2026-01-01 00:10:55 по 2026-02-01 08:29:58 UTC.
  Рассылки — `data/demo/campaigns.csv`, 25 штук.
- **Результаты:**
  - `s3a://hw23/results/demo/user_scd2/snapshot_date=D/`;
  - `s3a://hw23/results/demo/campaign_recipients/calculation_date=D/`.

## 2. DAG и три запуска по расписанию

Источники:

- состояния запусков и обеих задач — `output/reports/airflow_runs_before_rerun.txt`
  (`airflow dags list-runs` и `airflow tasks states-for-dag-run`);
- тип `scheduled` — скриншот Browse → DAG Runs (`run1_dag_list.png`, колонка Run Type, External Trigger = False).

| run_id | run_type | интервал данных, UTC | build_user_scd2 | build_campaign_recipients | DAG run |
|---|---|---|---|---|---|
| scheduled__2026-01-23T00:00:00+00:00 | scheduled | [2026-01-23 00:00, 2026-01-24 00:00) | success | success | success, 22:28:01–22:28:25 |
| scheduled__2026-01-24T00:00:00+00:00 | scheduled | [2026-01-24 00:00, 2026-01-25 00:00) | success | success | success, 22:28:26–22:28:43 |
| scheduled__2026-01-25T00:00:00+00:00 | scheduled | [2026-01-25 00:00, 2026-01-26 00:00) | success | success | success, 22:28:43–22:28:59 |

![Список DAG: 3 успешных запуска](output/reports/run1.png)

![Browse → DAG Runs: 3 запуска scheduled, success](output/reports/run1_dag_list.png)

## 3. Проверка 1 — снимки SCD2

Результат —
`output/reports/checks_report_after_rerun.txt`

| snapshot_date | строк | пользователей | текущих версий | дубли (user_id, valid_from) | пересечения интервалов | лишние версии | valid_from ≥ конца интервала |
|---|---|---|---|---|---|---|---|
| 2026-01-23 | 961 | 100 | 100 | 0 | 0 | 0 | 0 |
| 2026-01-24 | 995 | 100 | 100 | 0 | 0 | 0 | 0 |
| 2026-01-25 | 1036 | 100 | 100 | 0 | 0 | 0 | 0 |

В каждом снимке также 0 нарушений по пунктам:

- `valid_to` равно `valid_from` следующей версии, у последней версии — NULL;
- ровно одна текущая версия на пользователя;
- `is_current ⇔ valid_to IS NULL`;
- NULL только в `valid_to`.

## 4. Проверка 2 — витрина получателей

| calculation_date | campaign_id | campaign_name | email_domain | send_at, UTC | получателей |
|---|---|---|---|---|---|
| 2026-01-23 | 11 | Campaign_0011 | mail.example | 2026-01-23 07:18:34 | 10 |
| 2026-01-23 | 16 | Campaign_0016 | post.example | 2026-01-23 03:02:59 | 23 |
| 2026-01-23 | 23 | Campaign_0023 | example.com | 2026-01-23 11:37:34 | 20 |
| 2026-01-24 | 21 | Campaign_0021 | inbox.example | 2026-01-24 05:07:48 | 25 |
| 2026-01-25 | 19 | Campaign_0019 | webmail.example | 2026-01-25 05:32:10 | 22 |

Итого строк: 53, 25 и 22. Число различных `user_id` в каждой партиции совпадает с числом строк.

Для каждой даты 0 нарушений по пунктам:

- дубли `(campaign_id, user_id)`;
- домен почты совпадает с `email_domain` без учёта регистра;
- `send_at ∈ [user_valid_from, user_valid_to)`;
- `send_at` внутри интервала запуска;
- каждая строка совпадает с версией из снимка SCD2 за ту же D;
- NULL только в `user_valid_to`.

### JOIN (data/fixtures)

Результат — `output/reports/fixtures_checks.txt`

Для каждой даты получатели сравнены с ожидаемым списком через `exceptAll` в обе стороны.

| Рассылка | Случай | Ожидание | Результат |
|---|---|---|---|
| 112 example.com 01-22 09:00 | профиль 1001 создан в 08:00 | 1001 | совпало |
| 101 example.com 01-23 09:00 | до смены почты 1001 | 1001, старая версия (`alice@example.com`) | совпало |
| 102 example.com 01-23 12:00 | ровно в `valid_to` старой версии 1001 | 1001 не попадает; 1002 (`valid_from`=12:00) попадает | совпало |
| 103 mail.example 01-23 12:00 | ровно в `valid_from` новой версии 1001 | 1001, новая версия | совпало |
| 104 mail.example 01-23 11:59:59 | за секунду до смены домена | 0 получателей | совпало |
| 105 mail.example 01-24 00:00 | смена почты 1002 ровно в полночь | 1001 и 1002 | совпало |
| 106 inbox.example 01-24 18:00 | первое событие профиля 1003, домен `Inbox.Example` | 1003 | совпало |
| 107 inbox.example 01-24 17:59:59 | дата до первого события пользователя | 0 получателей | совпало |
| 108 post.example 01-25 00:00 | смена почты 1002 в следующую полночь | 1002 | совпало |
| 109 mail.example 01-25 09:00 | повтор события с тем же состоянием | 1001, версия с 01-24 09:00 (новая не создана) | совпало |
| 110 example.com 01-25 23:59:59 | последняя секунда суток | 1004 | совпало |
| 113 absent.example 01-25 | нет пользователей с таким доменом | 0 получателей | совпало |
| 115 `MAIL.EXAMPLE` 01-25 13:00 | регистр домена, смена логина | 1001 с логином `alice_new` | совпало |
| 116 mail.example 01-25 19:00 | возврат к прежнему состоянию (логин `alice`) | 1001, новая версия с 18:00 | совпало |
| D=2026-01-21 | нет событий и рассылок | пустые `user_scd2` и `campaign_recipients`; Parquet читается, схема полная (14 и 17 полей) | совпало |
| D=2026-01-27 | только рассылка 114 absent.example | пустая витрина; Parquet читается, 17 полей | совпало |

### План JOIN

```text
AdaptiveSparkPlan
+- Project
   +- BroadcastHashJoin Inner BuildRight
      :- Project            -- lower(substring_index(user_email, '@', -1)) AS _domain_lc
      :  +- Filter
      :     +- Scan parquet s3a://hw23/results/demo/user_scd2/snapshot_date=2026-01-25
      +- BroadcastExchange
         +- Project         -- lower(email_domain) AS _domain_lc
            +- Filter       -- send_at >= 2026-01-25 00:00:00 AND send_at < 2026-01-26 00:00:00
               +- Scan csv s3a://hw23/raw/demo/campaigns.csv
```

Полный план — в конце `output/reports/checks_report_after_rerun.txt`.

Broadcast задан явно через `F.broadcast`, чтобы стратегия не зависела от
статистики. Выбор опирается на ДЗ 2.2 (задача 1): медианы auto и broadcast — 1,90 и 1,99 с при нулевом
shuffle, у shuffle_hash и merge — 2,94 и 3,11 с и около 50 МБ shuffle.

## 5. Проверка 3 — метаполя

Результат—`output/reports/checks_report_after_rerun.txt`

| Таблица | D | _run_id | _task_id | _data_interval_start | _data_interval_end | строк | min = max(_loaded_at) |
|---|---|---|---|---|---|---|---|
| user_scd2 | 2026-01-23 | scheduled__2026-01-23T00:00:00+00:00 | build_user_scd2 | 2026-01-23 00:00:00 | 2026-01-24 00:00:00 | 961 | 2026-11-17 22:49:35.818455 |
| campaign_recipients | 2026-01-23 | scheduled__2026-01-23T00:00:00+00:00 | build_campaign_recipients | 2026-01-23 00:00:00 | 2026-01-24 00:00:00 | 53 | 2026-11-17 22:49:48.450499 |
| user_scd2 | 2026-01-24 | scheduled__2026-01-24T00:00:00+00:00 | build_user_scd2 | 2026-01-24 00:00:00 | 2026-01-25 00:00:00 | 995 | 2026-11-17 22:28:26.929759 |
| campaign_recipients | 2026-01-24 | scheduled__2026-01-24T00:00:00+00:00 | build_campaign_recipients | 2026-01-24 00:00:00 | 2026-01-25 00:00:00 | 25 | 2026-11-17 22:28:36.115809 |
| user_scd2 | 2026-01-25 | scheduled__2026-01-25T00:00:00+00:00 | build_user_scd2 | 2026-01-25 00:00:00 | 2026-01-26 00:00:00 | 1036 | 2026-11-17 22:28:43.749736 |
| campaign_recipients | 2026-01-25 | scheduled__2026-01-25T00:00:00+00:00 | build_campaign_recipients | 2026-01-25 00:00:00 | 2026-01-26 00:00:00 | 22 | 2026-11-17 22:28:52.194307 |

`_dag_id` у всех строк — `hw23_scd2_campaign_recipients`. Сводка снята после повтора 23.01.

Проверки, все с результатом `OK`:

- NULL и пустых значений в метаполях нет;
- в каждой партиции один набор метаполей;
- интервал длится ровно сутки с 00:00 UTC, дата партиции равна началу интервала;
- `_task_id` совпадает с задачей, которая пишет таблицу;
- у обеих таблиц одной даты одинаковые `_dag_id`, `_run_id` и интервал.

## 6. Проверка 4 — повторный расчёт

Обе задачи выполнились повторно с Try Number = 2 (`output/reports/airflow_runs_after_rerun.txt`).

![Audit Log: повтор обеих задач за 23.01, Try Number = 2](output/reports/run2_try_number.png)

Результат —`output/reports/checks_compare_after_rerun.txt`. Использован `exceptAll` в обе стороны с одинаковым порядком столбцов.

| Таблица | D | Что сравнивалось | before−after / after−before | Строк до / после |
|---|---|---|---|---|
| user_scd2 | 2026-01-23 | все бизнес-поля и `snapshot_date` (без 6 метаполей) | 0 / 0 | 961 / 961 |
| user_scd2 | 2026-01-24 | все поля, включая метаполя | 0 / 0 | 995 / 995 |
| user_scd2 | 2026-01-25 | все поля, включая метаполя | 0 / 0 | 1036 / 1036 |
| campaign_recipients | 2026-01-23 | все бизнес-поля и `calculation_date` (без 6 метаполей) | 0 / 0 | 53 / 53 |
| campaign_recipients | 2026-01-24 | все поля, включая метаполя | 0 / 0 | 25 / 25 |
| campaign_recipients | 2026-01-25 | все поля, включая метаполя | 0 / 0 | 22 / 22 |

Метаполя партиций за 23.01 до и после повтора:

| Таблица | _run_id до → после | _loaded_at до → после |
|---|---|---|
| user_scd2 | scheduled__2026-01-23T00:00:00+00:00 → тот же | 22:28:02.870264 → 22:49:35.818455 |
| campaign_recipients | scheduled__2026-01-23T00:00:00+00:00 → тот же | 22:28:18.076217 → 22:49:48.450499 |

Итог:

- бизнес-результат за 23.01 не изменился, дублей нет;
- `_run_id` сохранился, потому что Clear выполнялся внутри того же DAG run;
- `_loaded_at` обновился, значит партиция действительно перезаписана;
- партиции за 24.01 и 25.01 совпадают с копией по всем полям, включая метаполя.
