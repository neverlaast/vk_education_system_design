import sys

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

import hw23_common as c

TRACKED = ["user_fio", "user_email", "user_login"]  # отслеживаемые поля пользователя


def build_scd2(events: DataFrame) -> DataFrame:
    user_window = Window.partitionBy("user_id").orderBy("event_time")
    profile = F.struct(*TRACKED)

    version_starts = (
        events
        .withColumn("_profile", profile)
        .withColumn("_prev_profile", F.lag("_profile").over(user_window))
        .filter(F.col("_prev_profile").isNull() | ~F.col("_profile").eqNullSafe(F.col("_prev_profile")))
        .select("user_id", *TRACKED, F.col("event_time").alias("valid_from"))
    )

    version_window = Window.partitionBy("user_id").orderBy("valid_from")
    return (
        version_starts
        .withColumn("valid_to", F.lead("valid_from").over(version_window))
        .withColumn("is_current", F.col("valid_to").isNull())
        .select("user_id", *TRACKED, "valid_from", "valid_to", "is_current")
    )


def run(ctx: c.RunContext) -> str:
    target = c.scd2_partition_path(ctx.dataset, ctx.calc_date)

    print(f"[build_user_scd2] {ctx.describe()}", flush=True)
    print(f"[build_user_scd2] target={target}", flush=True)

    spark = c.create_spark(f"hw23_build_user_scd2_{ctx.calc_date}")

    try:
        events = c.read_events(spark, ctx.dataset)
        known = (
            events
            .filter(
                F.col("event_time") < c.ts_literal(ctx.interval_end)
            )
            .dropDuplicates()
        )

        snapshot = build_scd2(known)
        snapshot = snapshot.withColumn(
            "snapshot_date",
            F.lit(ctx.calc_date.isoformat()).cast("date"),
        )
        snapshot = c.add_meta(snapshot, ctx)
        snapshot = c.conform(snapshot, c.SCD2_SCHEMA)
        c.overwrite_partition(snapshot, target)

        print(
            f"[build_user_scd2] DONE snapshot_date={ctx.calc_date}",
            flush=True,
        )

    finally:
        spark.stop()

    return target


def main(argv=None):
    args = c.base_arg_parser(__doc__).parse_args(argv)
    path = run(c.context_from_args(args))
    print(f"RESULT_PATH={path}", flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
