import sys

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

import hw23_common as c

# достаем домен
def email_domain_lc(col):
    return F.lower(F.substring_index(col, "@", -1))

# join
def build_recipients(snapshot: DataFrame, campaigns: DataFrame) -> DataFrame:
    u = (snapshot
         .select("user_id", "user_fio", "user_email", "user_login", "valid_from", "valid_to")
         .withColumn("_domain_lc", email_domain_lc(F.col("user_email")))
         .alias("u"))
    k = (campaigns
         .withColumn("_domain_lc", F.lower(F.col("email_domain")))
         .alias("k"))

    cond = ((F.col("u._domain_lc") == F.col("k._domain_lc"))
            & (F.col("u.valid_from") <= F.col("k.send_at"))
            & (F.col("u.valid_to").isNull() | (F.col("k.send_at") < F.col("u.valid_to"))))

    return (u.join(F.broadcast(k), cond, "inner")
            .select(F.col("k.campaign_id"), F.col("k.campaign_name"), F.col("k.send_at"),
                    F.col("k.email_domain"),
                    F.col("u.user_id"), F.col("u.user_fio"), F.col("u.user_email"), F.col("u.user_login"),
                    F.col("u.valid_from").alias("user_valid_from"),
                    F.col("u.valid_to").alias("user_valid_to")))

# выбор кампаний за сутки
def campaigns_for_interval(campaigns: DataFrame, ctx: c.RunContext) -> DataFrame:
    return campaigns.filter((F.col("send_at") >= c.ts_literal(ctx.interval_start))
                            & (F.col("send_at") < c.ts_literal(ctx.interval_end)))


def run(ctx: c.RunContext, scd2_path: str) -> str:
    target = c.recipients_partition_path(
        ctx.dataset,
        ctx.calc_date,
    )

    print(f"[build_campaign_recipients] {ctx.describe()}", flush=True)
    print(f"[build_campaign_recipients] scd2_path={scd2_path}", flush=True)
    print(f"[build_campaign_recipients] target={target}", flush=True)

    spark = c.create_spark(
        f"hw23_build_campaign_recipients_{ctx.calc_date}"
    )

    try:
        snapshot = c.read_partition(
            spark,
            c.scd2_table_path(ctx.dataset),
            scd2_path,
            c.SCD2_SCHEMA,
        )

        campaigns = c.read_campaigns(spark, ctx.dataset)
        campaigns = campaigns_for_interval(campaigns, ctx)

        recipients = build_recipients(snapshot, campaigns)
        recipients = recipients.withColumn(
            "calculation_date",
            F.lit(ctx.calc_date.isoformat()).cast("date"),
        )
        recipients = c.add_meta(recipients, ctx)
        recipients = c.conform(recipients, c.RECIPIENTS_SCHEMA)

        recipients.explain(mode="formatted")
        c.overwrite_partition(recipients, target)

        print(
            f"[build_campaign_recipients] DONE target={target}",
            flush=True,
        )

    finally:
        spark.stop()

    return target


def main(argv=None):
    p = c.base_arg_parser(__doc__)
    p.add_argument("--scd2-path", required=True, help="путь к снимку user_scd2 за D от задачи 1")
    args = p.parse_args(argv)
    path = run(c.context_from_args(args), args.scd2_path)
    print(f"RESULT_PATH={path}", flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
