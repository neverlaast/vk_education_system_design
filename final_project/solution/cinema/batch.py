import argparse
import json
import os
import re
import uuid
from datetime import date, datetime, time, timedelta, timezone
from itertools import islice

import requests
from pyspark.sql import SparkSession, functions as F

from cinema import warehouse as w
from cinema.storage import (
    BASELINE, DATASET, TOPICS, archive_prefix, keys, now, read_json, run_prefix, s3,
    spark_path, write_json,
)


def clickhouse(sql, body=None):
    response = requests.post(
        os.getenv("CLICKHOUSE_ENDPOINT", "http://clickhouse:8123"),
        auth=(os.getenv("CLICKHOUSE_USER", "cinema"),
              os.getenv("CLICKHOUSE_PASSWORD", "cinema-local-clickhouse")),
        params={"query": sql, "session_timezone": "UTC"}, data=body, timeout=(5, 120),
    )
    if not response.ok:
        raise RuntimeError(f"ClickHouse {response.status_code}: {response.text}")
    return response.text.strip()


def parse_utc(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None or result.utcoffset() != timedelta(0):
        raise ValueError(f"Expected UTC timestamp: {value}")
    return result.astimezone(timezone.utc)


def validate_interval(start, end):
    if not BASELINE <= start < end:
        raise ValueError(f"Expected {BASELINE.isoformat()} <= start < end")
    if start.time() != time() or end.time() != time():
        raise ValueError("The interval must consist of complete UTC days")


def spark_session():
    builder = (SparkSession.builder.appName("cinema-dwh").master("local[2]")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.default.parallelism", "2")
               .config("spark.sql.warehouse.dir", "/tmp/cinema-spark-warehouse")
               .config("spark.hadoop.fs.s3a.endpoint", os.getenv("S3_ENDPOINT", "http://s3:9000"))
               .config("spark.hadoop.fs.s3a.path.style.access", "true")
               .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
               .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                       "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
               .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "cinemalocal"))
               .config("spark.hadoop.fs.s3a.secret.key",
                       os.getenv("MINIO_ROOT_PASSWORD", "cinema-local-demo-password"))
               .config("spark.driver.memory", "768m"))
    jar_path = os.getenv("S3_JAR_DIR", "/home/airflow/s3-jars")
    jars = ",".join(f"{jar_path}/{name}" for name in ("hadoop-aws.jar", "aws-java-sdk-bundle.jar"))
    spark = (builder.config("spark.jars", jars)
             .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def snapshot(client, prefix, args):
    start, end = parse_utc(args.start), parse_utc(args.end)
    validate_interval(start, end)
    ref = args.snapshot_id or args.run_id
    ref_path = f"{run_prefix(ref)}/snapshot.json"
    if args.snapshot_id and args.snapshot_id != args.run_id:
        frozen = read_json(client, ref_path)
    elif ref_path in keys(client, ref_path):
        frozen = read_json(client, ref_path)
    else:
        catalogue = read_json(client, f"reference/{DATASET}/current.json")
        fragments = {topic: keys(client, archive_prefix(topic)) for topic in TOPICS}
        if not all(fragments.values()):
            raise ValueError("Archive has no events or profile changes; ingest and verify first")
        frozen = {"catalogue": catalogue["key"], "objects": fragments,
                  "snapshot_id": ref, "frozen_at": now().isoformat()}
        write_json(client, ref_path, frozen)
    write_json(client, f"{prefix}/run.json",
               {"run_id": args.run_id, "start": start.isoformat(), "end": end.isoformat(), **frozen})
    print(f"Snapshot {ref}: {[len(frozen['objects'][topic]) for topic in TOPICS]} objects")


def read_archive(spark, paths, fields):
    objects = spark.read.schema("payload string").json([spark_path(key) for key in paths])
    return (objects.select(F.from_json("payload", w.schema(fields),
                                      {"mode": "FAILFAST"}).alias("message")).select("message.*"))


def prepare(spark, prefix, info):
    events = w.clean_events(read_archive(spark, info["objects"][TOPICS[0]], w.EVENTS))
    changes = w.clean_changes(read_archive(spark, info["objects"][TOPICS[1]], w.CHANGES))
    catalogue = spark.read.schema(w.schema(w.CATALOGUE)).option("mode", "FAILFAST").json(
        spark_path(info["catalogue"]))
    w.check_catalogue(catalogue)
    start, end = [parse_utc(info[key]) for key in ("start", "end")]
    events = events.filter((F.col("event_time") >= F.lit(start)) & (F.col("event_time") < F.lit(end)))
    for name, frame in [("events", events), ("changes", changes), ("catalogue", catalogue)]:
        frame.write.mode("overwrite").parquet(spark_path(f"{prefix}/{name}"))


def step_scd2(spark, prefix):
    versions = w.scd2(load(spark, prefix, "changes"))
    w.check_scd2(versions)
    versions.write.mode("overwrite").parquet(spark_path(f"{prefix}/scd2"))


def load(spark, prefix, name):
    return spark.read.parquet(spark_path(f"{prefix}/{name}"))


def step_marts(spark, prefix):
    events = load(spark, prefix, "events")
    joined = w.join_views(events, load(spark, prefix, "scd2"), load(spark, prefix, "catalogue"))
    joined.write.mode("overwrite").parquet(spark_path(f"{prefix}/joined"))
    for name, frame in w.marts(events, joined).items():
        frame.write.mode("overwrite").parquet(spark_path(f"{prefix}/marts/{name}"))


def validate(spark, client, prefix):
    events, joined = (load(spark, prefix, name) for name in ("events", "joined"))
    w.check_scd2(load(spark, prefix, "scd2"))
    w.assert_unique(joined, ["event_id"], "Duplicate joined view")
    w.require_empty(events.filter("event_type = 'view'").select("event_id")
                    .exceptAll(joined.select("event_id")), "View missing after JOIN")
    w.require_empty(joined.filter("valid_from IS NULL OR catalogue_match IS NULL"), "Missing JOIN")
    marts = {name: load(spark, prefix, f"marts/{name}") for name in w.KEYS}
    counts = {}
    totals = joined.agg(F.count("*"), F.coalesce(F.sum("watch_time_seconds"), F.lit(0))).first()
    for name, frame in marts.items():
        w.assert_unique(frame, w.KEYS[name], f"Duplicate mart key in {name}")
        counts[name] = frame.count()
        if name in ("minute", "country_tier"):
            result = frame.agg(*(F.coalesce(F.sum(col), F.lit(0))
                                 for col in ("view_count", "watch_seconds"))).first()
            if tuple(result) != tuple(totals):
                raise ValueError(f"{name}: totals do not match views")
    w.verify_rdd(spark, events, joined, marts)
    write_json(client, f"{prefix}/validated.json", {"counts": counts, "rdd_matches": True})
    print(f"RDD and DataFrame match; validated counts: {counts}")


def row_values(row):
    # Spark returns naive driver timestamps on collect; container TZ is UTC.
    return {key: value.isoformat(sep=" ") if isinstance(value, datetime)
            else value.isoformat() if isinstance(value, date) else value
            for key, value in row.asDict().items()}


def insert(table, rows):
    clickhouse(f"INSERT INTO cinema.{table} FORMAT JSONEachRow",
               "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows).encode())


def publish(spark, client, prefix, info):
    check = read_json(client, f"{prefix}/validated.json")
    if not check["rdd_matches"]:
        raise ValueError("RDD validation required")
    start, end = [parse_utc(info[key]) for key in ("start", "end")]
    validate_interval(start, end)
    current = parse_utc(clickhouse("SELECT formatDateTime(t, '%Y-%m-%dT%H:%i:%SZ', 'UTC') "
                                   "FROM cinema.watermark"))
    if start > current:
        raise ValueError(f"Gap before publication: T={current.isoformat()}, start={start.isoformat()}")
    generation = uuid.uuid4().hex
    meta = {
        "generation": generation, "run_id": info["run_id"],
        "interval_start": start.strftime("%Y-%m-%d %H:%M:%S"),
        "interval_end": end.strftime("%Y-%m-%d %H:%M:%S"),
        "processed_at": now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    for name, expected in check["counts"].items():
        records = load(spark, prefix, f"marts/{name}").toLocalIterator()
        while chunk := list(islice(records, 1000)):
            insert(f"stage_{name}", [{**row_values(row), **meta} for row in chunk])
        count = int(clickhouse(f"SELECT count() FROM cinema.stage_{name} WHERE generation = '{generation}'"))
        if count != expected:
            raise ValueError(f"{name}: staged {count} rows, expected {expected}")
    days = [(start.date() + timedelta(days=i)).isoformat() for i in range((end - start).days)]
    insert("commits", [{"generation": generation, "days": days,
                        "new_t": max(current, end).strftime("%Y-%m-%d %H:%M:%S")}])
    print(f"Published {generation}, T={max(current, end).isoformat()}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=["snapshot", "prepare", "scd2", "marts", "validate", "publish"])
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--snapshot-id")
    args = parser.parse_args()
    client, prefix = s3(), run_prefix(args.run_id)
    if args.step == "snapshot":
        snapshot(client, prefix, args)
        return
    info = read_json(client, f"{prefix}/run.json")
    spark = spark_session()
    try:
        if args.step == "prepare":
            prepare(spark, prefix, info)
        elif args.step == "scd2":
            step_scd2(spark, prefix)
        elif args.step == "marts":
            step_marts(spark, prefix)
        elif args.step == "validate":
            validate(spark, client, prefix)
        elif args.step == "publish":
            publish(spark, client, prefix, info)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
