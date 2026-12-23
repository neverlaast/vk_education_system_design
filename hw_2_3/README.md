# ДЗ 2.3

Отчёт с результатами проверок и планом JOIN: **[REPORT.md](REPORT.md)**.

Один DAG Apache Airflow `hw23_scd2_campaign_recipients` с двумя зависимыми задачами:

```text
build_user_scd2  →  build_campaign_recipients
```

## Состав архива

```text
hw2_3/
├── README.md
├── REPORT.md                           # отчет
├── docker-compose.yaml
├── .env.example
├── .dockerignore
├── docker/
│   ├── Dockerfile
│   └── constraints-3.11.txt
├── dags/
│   └── hw23_scd2_campaign_recipients.py   # DAG
├── jobs/
│   ├── hw23_common.py                  # Spark-сессия, схемы, пути S3, метаполя, запись партиции
│   ├── build_user_scd2.py              # задача 1: SCD2 за D
│   ├── build_campaign_recipients.py    # задача 2: JOIN за D
│   └── hw23_checks.py                  # проверки
├── scripts/
├── data/
│   ├── demo/
│   └── fixtures/
└── output/
    ├── reports/                        # результаты проверок, скриншоты
    └── results/demo/                   # выгрузка партиций обеих таблиц за 3 даты (Parquet)
```

## Версии компонентов

| Компонент | Версия |
|---|---|
| Apache Airflow | 2.10.5, LocalExecutor  |
| Python | 3.11  |
| PySpark | 3.5.4, `local[2]`, часовой пояс сессии UTC  |
| Hadoop S3A | hadoop-aws 3.3.4 + aws-java-sdk-bundle 1.12.262 |
| Java | OpenJDK 17 (JRE headless) |
| boto3 | 1.36.3 |
| PostgreSQL (метаданные Airflow) | 16.6  |
| RustFS (S3-совместимое хранилище) | 1.0.4 |

## Пути в S3 (бакет `hw23`)

| Назначение | Путь |
|---|---|
| События профилей (вход) | `s3a://hw23/raw/demo/events/*.csv` |
| Рассылки (вход) | `s3a://hw23/raw/demo/campaigns.csv` |
| Снимки SCD2 | `s3a://hw23/results/demo/user_scd2/snapshot_date=YYYY-MM-DD/` |
| Витрина получателей | `s3a://hw23/results/demo/campaign_recipients/calculation_date=YYYY-MM-DD/` |
| Копия перед повтором | `s3a://hw23/results/demo/_backup/before_rerun/{user_scd2,campaign_recipients}/` |
| Контрольные примеры | вход `s3a://hw23/raw/fixtures/`, результаты `s3a://hw23/results/fixtures/` |

## Инструкция по запуску

Все команды выполняются из папки с этим README.

**1. Поднять docker**

```bash
cd "/путь/до/hw2_3"
cp .env.example .env
docker compose up -d --build
```

Адреса:

- Airflow — http://localhost:8080, вход `student` / `student`;
- консоль RustFS — http://localhost:9001, вход `hw23student` / `hw23student-secret`.

**2. Включить DAG**

Переключатель в UI или команда:

```bash
docker compose exec airflow-scheduler airflow dags unpause hw23_scd2_campaign_recipients
```

**3. Проверки 1–3 и план JOIN**

```bash
mkdir -p output/check
docker compose run --rm --no-deps tools python /opt/airflow/jobs/hw23_checks.py report \
  > output/check/checks_report.txt
tail -1 output/check/checks_report.txt                                    # ожидается ALL CHECKS PASSED
```

**4. Проверка 4: копия, повтор первого запуска, сравнение**

```bash
docker compose run --rm --no-deps tools python /opt/airflow/jobs/hw23_checks.py backup
docker compose exec airflow-scheduler airflow tasks clear hw23_scd2_campaign_recipients \
  -s 2026-01-23 -e 2026-01-23 -y
```

`clear` можно через UI 

Номер попытки (Try Number = 2) виден в UI. Затем сравнение:

```bash
docker compose run --rm --no-deps tools python /opt/airflow/jobs/hw23_checks.py compare \
  > output/check/checks_compare.txt
tail -1 output/check/checks_compare.txt                                   # ожидается ALL CHECKS PASSED
```

**5. Контрольные примеры на данных из fixtures**

```bash
docker compose run --rm --no-deps tools python /opt/airflow/jobs/hw23_checks.py fixtures \
  > output/check/fixtures_checks.txt
tail -1 output/check/fixtures_checks.txt                                  # ожидается ALL CHECKS PASSED
```

**6. Остановить docker**

```bash
docker compose down -v
```
