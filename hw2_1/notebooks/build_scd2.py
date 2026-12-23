from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


SOURCE_PATH = "s3a://hw21/source/events_*.csv"
TARGET_PATH = "s3a://hw21/result/"

SOURCE_SCHEMA = """
    event_time TIMESTAMP,
    user_id BIGINT,
    user_fio STRING,
    user_email STRING,
    user_login STRING
"""


def build_scd2(source_df: DataFrame) -> DataFrame:

    user_window = (
        Window
        .partitionBy("user_id")
        .orderBy("event_time")
    )

    profile = F.struct(
        "user_fio",
        "user_email",
        "user_login",
    )

    compared = (
        source_df
        .withColumn("_profile", profile)
        .withColumn(
            "_previous_profile",
            F.lag("_profile").over(user_window),
        )
        .withColumn(
            "_event_number",
            F.row_number().over(user_window),
        )
    )

    version_starts = (
        compared
        .filter(
            (F.col("_event_number") == 1)
            | (
                ~F.col("_profile").eqNullSafe(
                    F.col("_previous_profile")
                )
            )
        )
        .select(
            "user_id",
            "user_fio",
            "user_email",
            "user_login",
            F.col("event_time").alias("valid_from"),
        )
    )

    version_window = (
        Window
        .partitionBy("user_id")
        .orderBy("valid_from")
    )

    return (
        version_starts
        .withColumn(
            "valid_to",
            F.lead("valid_from").over(version_window),
        )
        .withColumn(
            "is_current",
            F.col("valid_to").isNull(),
        )
        .select(
            "user_id",
            "user_fio",
            "user_email",
            "user_login",
            "valid_from",
            "valid_to",
            "is_current",
        )
    )


def main():
    spark = (
        SparkSession.builder
        .appName("hw2_1")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        events = (
            spark.read
            .schema(SOURCE_SCHEMA)
            .option("header", "true")
            .option("enforceSchema", "false")
            .option("mode", "FAILFAST")
            .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssX")
            .csv(SOURCE_PATH)
        )

        events_clean = events.dropDuplicates()

        scd2 = build_scd2(events_clean)
        scd2.write.mode("overwrite").parquet(TARGET_PATH)

        print("Результат сохранён:", TARGET_PATH)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()