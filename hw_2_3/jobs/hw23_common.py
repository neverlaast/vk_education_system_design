# схемы и вспомогательные функции

import argparse
import os
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DateType, LongType, StringType,
                               StructField, StructType, TimestampType)

BUCKET = os.environ.get("S3_BUCKET", "hw23")
S3_JARS = os.environ.get("HW23_S3_JARS", "/opt/airflow/s3-jars/")

# схемы
EVENTS_SCHEMA = StructType([
    StructField("event_time", TimestampType()),
    StructField("user_id", LongType()),
    StructField("user_fio", StringType()),
    StructField("user_email", StringType()),
    StructField("user_login", StringType()),
])

CAMPAIGNS_SCHEMA = StructType([
    StructField("campaign_id", LongType()),
    StructField("email_domain", StringType()),
    StructField("send_at", TimestampType()),
    StructField("campaign_name", StringType()),
])

META_FIELDS = [
    StructField("_dag_id", StringType()),
    StructField("_run_id", StringType()),
    StructField("_task_id", StringType()),
    StructField("_data_interval_start", TimestampType()),
    StructField("_data_interval_end", TimestampType()),
    StructField("_loaded_at", TimestampType()),
]
META_COLUMNS = [f.name for f in META_FIELDS]

SCD2_BUSINESS_COLUMNS = ["user_id", "user_fio", "user_email", "user_login",
                         "valid_from", "valid_to", "is_current", "snapshot_date"]
SCD2_SCHEMA = StructType([
    StructField("user_id", LongType()),
    StructField("user_fio", StringType()),
    StructField("user_email", StringType()),
    StructField("user_login", StringType()),
    StructField("valid_from", TimestampType()),
    StructField("valid_to", TimestampType()),
    StructField("is_current", BooleanType()),
    StructField("snapshot_date", DateType()),
    *META_FIELDS,
])

RECIPIENTS_BUSINESS_COLUMNS = ["campaign_id", "campaign_name", "send_at", "email_domain",
                               "user_id", "user_fio", "user_email", "user_login",
                               "user_valid_from", "user_valid_to", "calculation_date"]
RECIPIENTS_SCHEMA = StructType([
    StructField("campaign_id", LongType()),
    StructField("campaign_name", StringType()),
    StructField("send_at", TimestampType()),
    StructField("email_domain", StringType()),
    StructField("user_id", LongType()),
    StructField("user_fio", StringType()),
    StructField("user_email", StringType()),
    StructField("user_login", StringType()),
    StructField("user_valid_from", TimestampType()),
    StructField("user_valid_to", TimestampType()),
    StructField("calculation_date", DateType()),
    *META_FIELDS,
])

# формат времени
CSV_TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ssX"


# пути
def raw_events_path(dataset: str) -> str:
    return f"s3a://{BUCKET}/raw/{dataset}/events/*.csv"


def raw_campaigns_path(dataset: str) -> str:
    return f"s3a://{BUCKET}/raw/{dataset}/campaigns.csv"


def results_root(dataset: str) -> str:
    return f"s3a://{BUCKET}/results/{dataset}"


def scd2_table_path(dataset: str) -> str:
    return f"{results_root(dataset)}/user_scd2"


def recipients_table_path(dataset: str) -> str:
    return f"{results_root(dataset)}/campaign_recipients"


def scd2_partition_path(dataset: str, d: date) -> str:
    return f"{scd2_table_path(dataset)}/snapshot_date={d.isoformat()}"


def recipients_partition_path(dataset: str, d: date) -> str:
    return f"{recipients_table_path(dataset)}/calculation_date={d.isoformat()}"


# Spark-сессия
def create_spark(app_name: str) -> SparkSession:
    endpoint = os.environ["S3_ENDPOINT"]
    spark = (SparkSession.builder.appName(app_name)
             .master(os.environ.get("SPARK_MASTER", "local[2]"))
             .config("spark.driver.memory", "1g")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false")
             .config("spark.jars", S3_JARS + "hadoop-aws-3.3.4.jar," + S3_JARS + "aws-java-sdk-bundle-1.12.262.jar")
             .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
             .config("spark.hadoop.fs.s3a.endpoint", endpoint)
             .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
             .config("spark.hadoop.fs.s3a.path.style.access", "true")
             .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.startswith("https://")).lower())
             .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                     "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
             .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


# чтение
def read_events(spark: SparkSession, dataset: str) -> DataFrame:
    return (spark.read.schema(EVENTS_SCHEMA)
            .option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "FAILFAST")
            .option("timestampFormat", CSV_TS_FORMAT)
            .csv(raw_events_path(dataset)))


def read_campaigns(spark: SparkSession, dataset: str) -> DataFrame:
    return (spark.read.schema(CAMPAIGNS_SCHEMA)
            .option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "FAILFAST")
            .option("timestampFormat", CSV_TS_FORMAT)
            .csv(raw_campaigns_path(dataset)))


def read_partition(spark: SparkSession, table_path: str, partition_path: str,
                   schema: StructType) -> DataFrame:
    return (spark.read.schema(schema)
            .option("basePath", table_path)
            .parquet(partition_path))


# метаполя
def parse_utc(value: str) -> datetime:
    """aware datetime в UTC."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def ts_literal(dt: datetime):
    """timestamp из UTC datetime"""
    return F.to_timestamp(F.lit(dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")))


def add_meta(df: DataFrame, ctx: "RunContext") -> DataFrame:
    return (df
            .withColumn("_dag_id", F.lit(ctx.dag_id).cast("string"))
            .withColumn("_run_id", F.lit(ctx.run_id).cast("string"))
            .withColumn("_task_id", F.lit(ctx.task_id).cast("string"))
            .withColumn("_data_interval_start", ts_literal(ctx.interval_start))
            .withColumn("_data_interval_end", ts_literal(ctx.interval_end))
            .withColumn("_loaded_at", ts_literal(ctx.loaded_at)))


class RunContext:
    """Параметры запуска Airflow (через аргументы CLI)"""
    def __init__(self, dag_id, run_id, task_id, interval_start, interval_end, dataset):
        self.dag_id = dag_id
        self.run_id = run_id
        self.task_id = task_id
        self.interval_start = parse_utc(interval_start)
        self.interval_end = parse_utc(interval_end)
        self.dataset = dataset
        self.loaded_at = datetime.now(timezone.utc)
        if not all([dag_id, run_id, task_id]):
            raise ValueError("dag_id, run_id и task_id обязательны")
        if self.interval_end - self.interval_start != timedelta(days=1):
            raise ValueError(f"Ожидался суточный интервал, получено "
                             f"[{self.interval_start}, {self.interval_end})")
        if (self.interval_start.hour, self.interval_start.minute, self.interval_start.second) != (0, 0, 0):
            raise ValueError(f"Интервал должен начинаться в 00:00 UTC: {self.interval_start}")

    @property
    def calc_date(self) -> date:
        return self.interval_start.date()

    def describe(self) -> str:
        return (f"dag_id={self.dag_id} run_id={self.run_id} task_id={self.task_id} "
                f"interval=[{self.interval_start.isoformat()}, {self.interval_end.isoformat()}) "
                f"D={self.calc_date} dataset={self.dataset} loaded_at={self.loaded_at.isoformat()}")


def base_arg_parser(description: str) -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--dag-id", required=True)
    p.add_argument("--run-id", required=True)
    p.add_argument("--task-id", required=True)
    p.add_argument("--data-interval-start", required=True, help="ISO, UTC")
    p.add_argument("--data-interval-end", required=True, help="ISO, UTC")
    p.add_argument("--dataset", default="demo", choices=["demo", "fixtures", "full"])
    return p


def context_from_args(args) -> RunContext:
    return RunContext(args.dag_id, args.run_id, args.task_id,
                      args.data_interval_start, args.data_interval_end, args.dataset)


def conform(df: DataFrame, schema: StructType) -> DataFrame:
    return df.select(*[F.col(f.name).cast(f.dataType).alias(f.name) for f in schema.fields])


def overwrite_partition(df: DataFrame, path: str) -> None:
    df.coalesce(1).write.mode("overwrite").parquet(path)
