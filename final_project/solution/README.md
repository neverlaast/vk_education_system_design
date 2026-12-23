# Итоговый проект: DWH онлайн-кинотеатра

Проект показывает, как из потока просмотров и поисковых запросов получить оперативный отчет и исторические витрины. Kafka принимает события и изменения профилей. ClickHouse показывает свежие просмотры, а Spark пересчитывает закрытые периоды из архива в s3. Airflow запускает расчет, проверяет результаты и публикует их в ClickHouse.

В общем поминутном отчете данные до границы `T` берутся из пакетной витрины, а данные с `T` из оперативной. Поэтому первая публикация меняет источник данных, но не удваивает просмотры. Если позднее событие относится к закрытому дню, оно появляется в общем отчете после пересчета.

Схема реализации: [architecture.png](architecture.png). Обоснование выбранных движков, ключей, формата архива, дедупликации, SCD2 и идемпотентности: [design_decisions.md](design_decisions.md).

## Состав проекта

| Путь| Назначение |
| --- | ---|
| `docker-compose.yaml`, `Dockerfile`, `defaults.env` | Запуск Kafka, MinIO, ClickHouse, архиватора и Airflow. Spark работает внутри образа Airflow|
| `cinema/archive.py`, `cinema/storage.py` | Читает Kafka и сохраняет исходные сообщения в MinIO|
| `cinema/control.py` | Загружает каталог контента в MinIO и показывает, сколько Kafka-offset сохранено в архиве|
| `dags/cinema_dwh.py`, `cinema/batch.py` | DAG: фиксация входного среза → подготовка → история профилей → витрины → проверки → публикация|
| `cinema/warehouse.py` | Дедупликация, SCD2, исторический JOIN, расчёт витрин и сверка топ-5 и частот слов между RDD и DataFrame|
| `sql/01_schema.sql` | Kafka Engine, materialized view, таблицы, витрины и представление общего отчета|
| `demo.sh`, `tests/test_fixture.py` | Скрипт для проверки на `fixture` и тесты преобразований Spark|
| `architecture.png`, `build_diagram.py` | Схема реализации с реальными сервисами, таблицами и префиксами S3 и скрипт, который её строит |
| `design_decisions.md` | Обоснование проектных решений|
| `../data/`, `../scripts/` | Исходные данные, описание полей и отправщик сообщений в Kafka|

## Запуск

### Поднять docker

Из `final_project/solution`, где лежат `docker-compose.yaml` и `defaults.env`:

```bash
docker compose up -d --build
```

Kafka, `s3` (MinIO), ClickHouse, `archive` и Airflow должны работать.

### Открыть сервисы

| Сервис | Как открыть |
| --- | --- |
| Airflow | [localhost:18080](http://localhost:18080). Логин `admin`; команда для просмотра пароля ниже |
| MinIO | [localhost:19001](http://localhost:19001). Логин и пароль: `MINIO_ROOT_USER` и `MINIO_ROOT_PASSWORD` из `defaults.env`|
| ClickHouse | Для терминала команда ниже; [ClickHouse Play](http://localhost:18123/play) для браузера. Логин и пароль: `CLICKHOUSE_USER` и `CLICKHOUSE_PASSWORD` из `defaults.env`|

Чтобы посмотреть сгенерированный пароль Airflow:
```bash
docker compose exec -T airflow cat /opt/airflow/standalone_admin_password.txt
```

Клиент ClickHouse для терминала:
```bash
docker compose exec clickhouse sh -c \
  'exec clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD"'
```

SQL-запросы для ClickHouse:
```sql
SELECT t FROM cinema.watermark;
SELECT sum(view_count) AS views, sum(watch_seconds) AS seconds FROM cinema.report_minute;
SELECT day, country, subscription_tier, view_count, watch_seconds
FROM cinema.report_country_tier ORDER BY day, country, subscription_tier;
SELECT day, rank, content_id, view_count FROM cinema.report_top_content ORDER BY day, rank;
SELECT day, word, word_count FROM cinema.report_search_words ORDER BY day, word_count DESC, word;
```

Скриншоты работы сервисов:
![MinIO](minio.png)
![Airflow](airflow.png)
![ClickHouse](clickhouse.png)

### Выбрать набор данных

| Набор | Объем |
| --- | --- |
| `fixture` | 3 пользователя, 26 уникальных событий|
| `demo` | 100 пользователей, 6 000 уникальных событий за три дня|

**`fixture`.** На пустом стенде с `DATASET=fixture` запустить `bash demo.sh`. Скрипт сам загрузит каталог, отправит данные и выполнит три запуска DAG. При успешном завершении выведет `PASS`. Повторный вызов всего скрипта требует свежего Compose-проекта: старые Kafka-offset и витрины не удаляются.

**`demo`.** Не смешивать наборы на одном стенде. Сначала остановить текущий проект через `docker compose stop`, затем в `defaults.env` поменять `DATASET=fixture` на `DATASET=demo`. Запустить отдельный проект, загрузить каталог, отправить события и дождаться Airflow:

```bash
docker compose -p dwh_demo up -d --build
docker compose -p dwh_demo exec -T airflow python -m cinema.control catalogue
docker compose -p dwh_demo exec -T airflow python /starter/replay_kafka.py \
  --dataset /inputs/demo --bootstrap-servers kafka:9092 --rate 100
docker compose -p dwh_demo exec -T airflow python -m cinema.control status
```

Повторять только `status`, пока не появится **6 138 сообщений о событиях и 203 сообщения об изменениях профилей**. Затем запустить расчёт за 1–3 января 2026 года (можно через Airflow UI):

```bash
docker compose -p dwh_demo exec -T airflow airflow dags test \
  cinema_dwh '2026-01-04T00:00:00+00:00' \
  --conf '{"start":"2026-01-01T00:00:00Z","end":"2026-01-04T00:00:00Z"}'
```

Для SQL-клиента использовать ту же команду, что выше, но с `docker compose -p dwh_demo`. Контрольный итог пакетной витрины `cinema.history_minute`: **4 503 просмотра и 11 378 116 секунд** после дедупликации.

Чтобы вернуться к `fixture`, выполнить `docker compose -p dwh_demo stop`, вернуть `DATASET=fixture` в `defaults.env` и запустить исходный проект через `docker compose up -d`. Старые результаты этого проекта сохранятся.

## Проверки

Пакетный расчёт проходит несколько проверок. Если любая из них не выполнена, задача падает, а витрины в ClickHouse остаются прежними. Публикация выполняется только после успешной задачи `validate`.

| Этап | Что проверяется |
| --- | --- |
| Оперативная загрузка | Материализованное представление пропускает только просмотры с непустым `event_id`, корректным временем и неотрицательными `user_id`, `content_id` и `watch_time_seconds`. Сообщения с ошибкой разбора отбрасываются |
| `snapshot` | Время в UTC, `start >= 2026-01-01`, `start < end`, обе границы на полуночи. В архиве есть оба топика. Для повтора с `snapshot_id` снимок уже существует |
| `prepare`: события | Файлы читаются в режиме `FAILFAST`. `event_id` не пустой, время разбирается, `user_id >= 0`. Просмотр содержит `content_id` и `watch_time_seconds` и не содержит `query`, поиск содержит `query` и не содержит просмотровых полей. Один `event_id` не имеет двух разных вариантов содержимого |
| `prepare`: профили | `change_id` не пустой, `effective_at` разбирается, страна из `RU`, `KZ`, `BY`, `AM`, тариф из `basic`, `standard`, `premium`. Один `change_id` не имеет двух разных вариантов содержимого |
| `prepare`: каталог | `content_id >= 0`, непустая категория, `duration_seconds > 0`, нет дублей `content_id` |
| `scd2` | Нет двух разных состояний пользователя в один момент. `(user_id, valid_from)` уникален. Нет пересечений и разрывов: `valid_to` версии равен `valid_from` следующей и больше своего `valid_from` |
| `marts` | Каждый просмотр получает ровно одну версию профиля и одну запись каталога. Нет просмотров без совпадения |
| `validate` | После JOIN нет потерянных или дублированных просмотров. Ключи каждой из четырёх витрин уникальны. Суммы просмотров и секунд в витринах «минута» и «страна и тариф» совпадают с итогом JOIN. Топ-5 и частоты слов, посчитанные через RDD, совпадают с DataFrame в обе стороны |
| `publish` | Проверка `validate` пройдена. Интервал валиден. Нет разрыва: `start` не больше текущей границы `T`. После загрузки в `stage_*` число строк каждой витрины совпадает с ожидаемым. Запись в `commits`, которая делает версию активной и двигает `T`, выполняется последней |

В каждую пакетную таблицу добавляются метаполя: `generation` (версия публикации), `run_id` (запуск Airflow), `interval_start` и `interval_end` (интервал расчёта), `processed_at` (время обработки).

## Отчёт о прогоне `fixture`

 Скрипт `demo.sh` в конце выполнения напечатал:

```text
PASS: live, first publication, repeat, late data, watermark and historical join
```

| Проверка| Результат |
| --- | --- |
| Оперативная загрузка | До первой публикации: 19 уникальных просмотров, 3 021 секунда. |
| Первая публикация | `T = 2026-01-03 00:00:00 UTC`. Пакетный слой дал 17 просмотров, оперативный 2. Общий итог остался 19 / 3 021. |
| Повтор по тому же снимку | Общий итог остался 19 / 3 021. Дубли ключей «минута + контент» отсутствуют. |
| Поздняя доставка | В архиве 28 сообщений о событиях и 9 сообщений об изменениях профилей. Оперативный слой увидел 20 просмотров, но общий отчёт до пересчёта остался на 19. |
| Пересчёт истории | Общий итог: 20 просмотров, 3 141 секунда. В витрине за 1 января для `KZ / basic`: 4 просмотра, 597 секунд. Граница `T` не изменилась. |

В логе первого запуска также зафиксировано `RDD and DataFrame match`. Проверены четыре пакетные витрины: 17 поминутных строк, 2 строки по стране и тарифу, 10 строк дневного топа и 11 строк частот слов.
