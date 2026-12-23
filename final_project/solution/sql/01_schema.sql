CREATE DATABASE IF NOT EXISTS cinema;

CREATE TABLE IF NOT EXISTS cinema.kafka_events
(
    event_id String,
    event_time String,
    user_id Int64,
    event_type String,
    content_id Nullable(Int64),
    watch_time_seconds Nullable(Int64),
    query Nullable(String),
    available_at String
)
ENGINE = Kafka SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list = 'cinema.events',
    kafka_group_name = 'cinema_clickhouse_v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 1,
    kafka_handle_error_mode = 'stream';

CREATE TABLE IF NOT EXISTS cinema.live_events
(
    event_id String,
    event_time DateTime('UTC'),
    content_id Int64,
    watch_time_seconds UInt64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (toStartOfMinute(event_time), content_id, event_id);

CREATE MATERIALIZED VIEW IF NOT EXISTS cinema.ingest_views TO cinema.live_events AS
SELECT e.event_id, assumeNotNull(parseDateTimeBestEffortOrNull(e.event_time, 'UTC')) AS event_time,
       assumeNotNull(e.content_id) AS content_id,
       toUInt64(assumeNotNull(e.watch_time_seconds)) AS watch_time_seconds
FROM cinema.kafka_events AS e
WHERE empty(e._error) AND e.event_type = 'view' AND notEmpty(e.event_id) AND e.user_id >= 0
  AND parseDateTimeBestEffortOrNull(e.event_time, 'UTC') IS NOT NULL
  AND e.content_id IS NOT NULL AND e.content_id >= 0
  AND e.watch_time_seconds IS NOT NULL AND e.watch_time_seconds >= 0;

CREATE VIEW IF NOT EXISTS cinema.live_minute AS
SELECT minute, content_id, count() AS view_count, sum(watch_time_seconds) AS watch_seconds
FROM
(
    SELECT toStartOfMinute(event_time) AS minute, content_id, event_id,
           any(watch_time_seconds) AS watch_time_seconds
    FROM cinema.live_events
    GROUP BY minute, content_id, event_id
)
GROUP BY minute, content_id;

CREATE TABLE IF NOT EXISTS cinema.commits
(
    generation String,
    days Array(Date),
    new_t DateTime('UTC'),
    committed_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE MergeTree ORDER BY (committed_at, generation);

CREATE VIEW IF NOT EXISTS cinema.watermark AS
SELECT greatest(toDateTime('2026-01-01 00:00:00', 'UTC'), max(new_t)) AS t
FROM cinema.commits;

CREATE VIEW IF NOT EXISTS cinema.active_generation AS
SELECT day, argMax(generation, (committed_at, generation)) AS active_id
FROM cinema.commits ARRAY JOIN days AS day
GROUP BY day;

CREATE TABLE IF NOT EXISTS cinema.stage_minute
(
    day Date, minute DateTime('UTC'), content_id Int64,
    view_count UInt64, watch_seconds UInt64,
    generation String, run_id String, interval_start DateTime('UTC'),
    interval_end DateTime('UTC'), processed_at DateTime('UTC')
)
ENGINE MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, generation, minute, content_id);

CREATE TABLE IF NOT EXISTS cinema.stage_country_tier
(
    day Date, country LowCardinality(String), subscription_tier LowCardinality(String),
    view_count UInt64, watch_seconds UInt64,
    generation String, run_id String, interval_start DateTime('UTC'),
    interval_end DateTime('UTC'), processed_at DateTime('UTC')
)
ENGINE MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, generation, country, subscription_tier);

CREATE TABLE IF NOT EXISTS cinema.stage_top_content
(
    day Date, rank UInt8, content_id Int64, view_count UInt64,
    generation String, run_id String, interval_start DateTime('UTC'),
    interval_end DateTime('UTC'), processed_at DateTime('UTC')
)
ENGINE MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, generation, rank);

CREATE TABLE IF NOT EXISTS cinema.stage_search_words
(
    day Date, word String, word_count UInt64,
    generation String, run_id String, interval_start DateTime('UTC'),
    interval_end DateTime('UTC'), processed_at DateTime('UTC')
)
ENGINE MergeTree PARTITION BY toYYYYMM(day) ORDER BY (day, generation, word);

CREATE VIEW IF NOT EXISTS cinema.history_minute AS
SELECT b.* FROM cinema.stage_minute AS b
INNER JOIN cinema.active_generation AS a ON b.day = a.day AND b.generation = a.active_id;

CREATE VIEW IF NOT EXISTS cinema.report_country_tier AS
SELECT b.* FROM cinema.stage_country_tier AS b
INNER JOIN cinema.active_generation AS a ON b.day = a.day AND b.generation = a.active_id;

CREATE VIEW IF NOT EXISTS cinema.report_top_content AS
SELECT b.* FROM cinema.stage_top_content AS b
INNER JOIN cinema.active_generation AS a ON b.day = a.day AND b.generation = a.active_id;

CREATE VIEW IF NOT EXISTS cinema.report_search_words AS
SELECT b.* FROM cinema.stage_search_words AS b
INNER JOIN cinema.active_generation AS a ON b.day = a.day AND b.generation = a.active_id;

CREATE VIEW IF NOT EXISTS cinema.report_minute AS
WITH (SELECT t FROM cinema.watermark) AS boundary
SELECT minute, content_id, view_count, watch_seconds FROM cinema.history_minute WHERE minute < boundary
UNION ALL
SELECT minute, content_id, view_count, watch_seconds FROM cinema.live_minute WHERE minute >= boundary;
