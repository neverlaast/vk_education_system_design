# ДЗ 2.2 — Оптимизация вычислений в Spark

Три задания: сравнение стратегий JOIN, исследование перекоса данных (broadcast и Salt Join), расчёт пользовательских признаков.

- Spark **3.5.3** (DataFrame API), Python 3.11
- Локальный стенд: контейнер Jupyter + S3-совместимое хранилище RustFS
- Выводы оформлены в Markdown-ячейках ноутбуков

## 1. Окружение и запуск

### 1.1. Поднять стенд

```bash
docker compose up -d
```

Состав (см. `docker-compose.yaml`):

| Сервис | Образ | Ресурсы |
|---|---|---|
| jupyter | `quay.io/jupyter/pyspark-notebook:spark-3.5.3` | `local[2]`, driver-memory 2g, CPU 2, RAM 4g |
| rustfs | `rustfs/rustfs:latest` | CPU 1, RAM 1g, порт 9000 (S3 API) |

Параметры Spark-сессии задаются через `PYSPARK_SUBMIT_ARGS`:
`local[2]`, driver 2g, `hadoop-aws:3.3.4`, `spark.sql.shuffle.partitions=4`,
`spark.sql.session.timeZone=UTC`, S3A endpoint `http://rustfs:9000`.

### 1.2. Открыть ноутбуки

- Jupyter: `http://localhost:8888` (токен в `docker-compose.yaml`)
- Spark UI: `http://localhost:4040` (пока идёт сессия)

### 1.3. Порядок выполнения

Ноутбуки независимы, рекомендуемый порядок: `hw2_1` → `hw2_2` → `hw2_3`.
Внутри каждого — запускать ячейки **сверху вниз**; перезапуск ядра требует
выполнить всё заново (переменные и настройки не сохраняются).

## 2. Входные данные и результаты

Все данные лежат в бакете `hw22` хранилища RustFS (доступ по ключам из
`docker-compose.yaml`).

### Задание 1 — сравнение стратегий JOIN (`hw2_1.ipynb`)

Формируется аудитория 25 кампаний: домен email пользователя на момент
`send_at` совпадает с `email_domain` кампании, `send_at` попадает в
полуоткрытый интервал версии профиля
(`valid_from <= send_at AND (valid_to IS NULL OR send_at < valid_to)`).

| Что | Путь |
|---|---|
| SCD2 пользователей (вход) | `s3a://hw22/result` |
| Справочник кампаний, CSV (вход) | `s3a://hw22/source/campaigns.csv` |
| Результаты эксперимента | `s3a://hw22/task1/<experiment_id>/<phase>/<strategy>/run_N` |
| Отчёты | `reports/<experiment_id>/` |

Четыре варианта одного запроса: `auto` (исходные настройки, AQE включён),
`merge`, `broadcast`, `shuffle_hash` (AQE выключен, автобroadcast запрещён,
16 shuffle-партиций). Прогрев + 5 измеряемых раундов с чередованием порядка;
в таймере — полная запись Parquet в S3. Кеширование не меняется,
`coalesce(1)` не используется.

### Задание 2 — перекос данных (`hw2_2.ipynb`)

INNER JOIN просмотров с каталогом по `element_uid`; диагностика перекоса,
решение через broadcast, Salt Join (соль только для горячих ключей).

| Что | Путь |
|---|---|
| Каталог фильмов, JSON (вход) | `s3a://hw22/source/catalogue.json` |
| Просмотры, CSV ~500 МБ (вход) | `s3a://hw22/source/skew_transactions.csv` |
| Результаты эксперимента | `s3a://hw22/task2/<experiment_id>/<variant>/run_N` |
| Отчёты | `reports_task2/<experiment_id>/` |

Три варианта: `baseline` (AQE включён), `broadcast`, `salt` (AQE выключен,
16 партиций). Каталог читается через boto3 (JSON-объект «ключ → атрибуты»
разворачивается в таблицу), просмотры — с явной схемой (один проход по CSV).

### Задание 3 — пользовательские признаки (`hw2_3.ipynb`)

Для каждого пользователя выборки — минимальная и максимальная длительность
просмотра для фильмов с оценками 8, 9 и 10 (6 признаков). Все пользователи
выборки сохраняются; отсутствующие данные остаются NULL, нулями не заменяются.

| Что | Путь |
|---|---|
| Выборка пользователей, CSV (вход) | `s3a://hw22/source/ids.csv` |
| Длительности просмотров, CSV (вход) | `s3a://hw22/source/cut_transactions.csv` |
| Оценки, CSV (вход) | `s3a://hw22/source/cut_ratings.csv` |
| Таблица признаков (результат) | `s3a://hw22/task3/features` |

## 3. Состав архива

```text
hw2/
├── README.md                  ← этот файл
├── docker-compose.yaml        ← окружение
├── hw2_1.ipynb                 ← задание 1 (+ выводы ячеек)
├── hw2_2.ipynb                 ← задание 2 (+ выводы ячеек)
├── hw2_3.ipynb                 ← задание 3 (+ выводы ячеек)
├── reports/<id>/                ← задание 1: отчёты
│   ├── timings.csv              ← все замеры
│   ├── summary.csv              ← медиана/min/max по стратегиям
│   ├── metrics_and_validation.csv ← shuffle/spill, файлы, проверки равенства
│   ├── environment.json        ← версия Spark, настройки, ресурсы
│   ├── auto_run_4_final_plan.txt
│   ├── merge_run_4_final_plan.txt
│   ├── broadcast_run_2_final_plan.txt
│   └── shuffle_hash_run_4_final_plan.txt
├── reports_task2/<id>/          ← задание 2: отчёты
│   ├── timings.csv, summary.csv  ← замеры трёх вариантов
│   ├── equality.csv            ← проверка равенства (exceptAll, обе стороны)
│   ├── metrics.csv             ← shuffle/spill, выходные файлы
│   ├── task_skew.csv           ← min/median/max по задачам (перекос)
│   ├── baseline_plan.txt
│   ├── broadcast_plan.txt
│   └── salt_plan.txt
└── task3_result/                ← задание 3: результат
    ├── features.parquet        ← таблица признаков
    └── features_sample.csv      ← пример строк + выводы проверок
```

## 4. Замечания по воспроизведению

- Эксперименты заданий 1 и 2 пишут результаты в уникальные пути
  (`<experiment_id>` генерируется при запуске) — повторный прогон не
  перезаписывает предыдущие результаты (режим записи `errorifexists`).
- Метрики shuffle/spill и физические планы собираются через REST API Spark UI
  (`http://localhost:4040/api/v1/...`) по метке `jobGroup` каждого запуска —
  это чтение уже выполненных заданий, вычисления не повторяются.
- Физические планы заданий 1 и 2 приложены в txt-файлах; для `auto`/`baseline`
  сохранён конечный адаптивный план (`isFinalPlan=true`).
- Планы и метрики доступны только пока жива Spark-сессия: у стенда нет
  History Server, после остановки контейнера данные UI пропадают.
