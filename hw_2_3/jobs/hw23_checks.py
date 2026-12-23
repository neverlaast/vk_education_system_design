import argparse
import os
import subprocess
import sys
from datetime import date, datetime, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

import hw23_common as c
from build_campaign_recipients import build_recipients, campaigns_for_interval

DEFAULT_DATES = ["2026-01-23", "2026-01-24", "2026-01-25"]
FAILURES = []


def h(title):
    print("\n" + "=" * 100 + f"\n{title}\n" + "=" * 100, flush=True)


def check(name, ok, detail=""):
    status = "OK  " if ok else "FAIL"
    print(f"[{status}] {name}" + (f" — {detail}" if detail else ""), flush=True)
    if not ok:
        FAILURES.append(name)


def show(df: DataFrame, n=100):
    df.show(n, truncate=False)


def read_table(spark, path, schema):
    return spark.read.schema(schema).option("basePath", path).parquet(path)


def s3():
    sys.path.insert(0, "/opt/airflow/scripts")
    from upload_data import s3_client
    return s3_client()


def list_keys(client, prefix):
    keys = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=c.BUCKET, Prefix=prefix):
        keys += [o["Key"] for o in page.get("Contents", [])]
    return keys


# report
def scd2_checks(spark, dataset, dates):
    table = c.scd2_table_path(dataset)
    h(f"1. SCD2: {table}")
    for d in dates:
        dd = date.fromisoformat(d)
        part = c.scd2_partition_path(dataset, dd)
        s = c.read_partition(spark, table, part, c.SCD2_SCHEMA).cache()
        s.createOrReplaceTempView("s")
        print(f"\n--- snapshot_date={d}  ({part})")
        row = spark.sql("SELECT count(*) rows, count(DISTINCT user_id) users, "
                        "sum(CAST(is_current AS INT)) current_rows, min(valid_from) min_vf, "
                        "max(valid_from) max_vf FROM s").first()
        print(f"rows={row.rows} users={row.users} current_rows={row.current_rows} "
              f"valid_from=[{row.min_vf}, {row.max_vf}]")

        dup = spark.sql("SELECT user_id, valid_from FROM s GROUP BY 1,2 HAVING count(*) > 1").count()
        check(f"{d}: нет дублей ключа (user_id, valid_from)", dup == 0, f"дублей={dup}")

        overlaps = spark.sql("""
            SELECT a.user_id FROM s a JOIN s b
              ON a.user_id = b.user_id AND a.valid_from < b.valid_from
             AND (a.valid_to IS NULL OR a.valid_to > b.valid_from)""").count()
        check(f"{d}: нет пересечений интервалов [valid_from, valid_to)", overlaps == 0, f"пересечений={overlaps}")

        gaps = spark.sql("""
            SELECT * FROM (SELECT user_id, valid_to,
                   lead(valid_from) OVER (PARTITION BY user_id ORDER BY valid_from) nxt FROM s)
            WHERE NOT (valid_to <=> nxt)""").count()
        check(f"{d}: valid_to = valid_from следующей версии, у последней NULL", gaps == 0, f"нарушений={gaps}")

        bad_cur = spark.sql("""SELECT user_id FROM s GROUP BY user_id
                               HAVING sum(CAST(is_current AS INT)) != 1""").count()
        check(f"{d}: ровно одна текущая версия на пользователя", bad_cur == 0, f"нарушений={bad_cur}")

        cur_mismatch = spark.sql("SELECT * FROM s WHERE is_current != (valid_to IS NULL)").count()
        check(f"{d}: is_current=true ⇔ valid_to IS NULL", cur_mismatch == 0, f"нарушений={cur_mismatch}")

        same = spark.sql("""
            SELECT * FROM (SELECT user_fio, user_email, user_login,
                   lag(struct(user_fio, user_email, user_login))
                       OVER (PARTITION BY user_id ORDER BY valid_from) prev FROM s)
            WHERE prev IS NOT NULL AND prev <=> struct(user_fio, user_email, user_login)""").count()
        check(f"{d}: нет лишних версий (соседние версии различаются по ФИО/почте/логину)", same == 0,
              f"лишних={same}")

        future = s.filter(F.col("valid_from") >= c.ts_literal(datetime.fromisoformat(d + "T00:00:00+00:00")
                                                              + timedelta(days=1))).count()
        check(f"{d}: нет будущих событий (valid_from < конец интервала)", future == 0, f"будущих={future}")

        nulls = s.filter(" OR ".join(f"{col} IS NULL" for col in c.SCD2_SCHEMA.fieldNames()
                                     if col != "valid_to")).count()
        check(f"{d}: NULL только в valid_to", nulls == 0, f"строк с NULL={nulls}")

        sd = s.filter(F.col("snapshot_date") != F.lit(d).cast("date")).count()
        check(f"{d}: snapshot_date = {d}", sd == 0)

        s.unpersist()


def recipients_checks(spark, dataset, dates):
    table = c.recipients_table_path(dataset)
    h(f"2. Получатели: {table}")
    all_campaigns = c.read_campaigns(spark, dataset)
    for d in dates:
        dd = date.fromisoformat(d)
        part = c.recipients_partition_path(dataset, dd)
        r = c.read_partition(spark, table, part, c.RECIPIENTS_SCHEMA).cache()
        r.createOrReplaceTempView("r")
        snap = c.read_partition(spark, c.scd2_table_path(dataset), c.scd2_partition_path(dataset, dd),
                                c.SCD2_SCHEMA)
        snap.createOrReplaceTempView("snap")
        start = datetime.fromisoformat(d + "T00:00:00+00:00")
        camp = all_campaigns.filter((F.col("send_at") >= c.ts_literal(start))
                                    & (F.col("send_at") < c.ts_literal(start + timedelta(days=1))))
        camp.createOrReplaceTempView("camp")
        print(f"\n--- calculation_date={d}  ({part})")
        tot = r.count()
        print(f"rows={tot} distinct_users={r.select('user_id').distinct().count()} "
              f"campaigns_in_interval={camp.count()}")
        print("Получатели по campaign_id (рассылки интервала, включая с нулём получателей):")
        show(spark.sql("""SELECT k.campaign_id, k.campaign_name, k.email_domain, k.send_at,
                                 count(r.user_id) recipients
                            FROM camp k LEFT JOIN r ON r.campaign_id = k.campaign_id
                           GROUP BY 1,2,3,4 ORDER BY 1"""))

        dup = spark.sql("SELECT campaign_id, user_id FROM r GROUP BY 1,2 HAVING count(*) > 1").count()
        check(f"{d}: нет дублей (campaign_id, user_id)", dup == 0, f"дублей={dup}")

        dom = spark.sql("""SELECT * FROM r WHERE lower(substring_index(user_email, '@', -1))
                           != lower(email_domain)""").count()
        check(f"{d}: домен почты совпадает с email_domain (без учёта регистра)", dom == 0, f"нарушений={dom}")

        hist = spark.sql("""SELECT * FROM r WHERE NOT (user_valid_from <= send_at
                            AND (user_valid_to IS NULL OR send_at < user_valid_to))""").count()
        check(f"{d}: send_at внутри [user_valid_from, user_valid_to)", hist == 0, f"нарушений={hist}")

        win = r.filter((F.col("send_at") < c.ts_literal(start))
                       | (F.col("send_at") >= c.ts_literal(start + timedelta(days=1)))).count()
        check(f"{d}: send_at внутри интервала запуска", win == 0, f"нарушений={win}")

        ver = spark.sql("""SELECT r.* FROM r LEFT ANTI JOIN snap s ON s.user_id = r.user_id
                           AND s.valid_from = r.user_valid_from AND s.user_email = r.user_email
                           AND s.user_fio = r.user_fio AND s.user_login = r.user_login
                           AND s.valid_to <=> r.user_valid_to""").count()
        check(f"{d}: каждая строка соответствует версии из снимка SCD2 за {d}", ver == 0, f"нарушений={ver}")

        nulls = r.filter(" OR ".join(f"{col} IS NULL" for col in c.RECIPIENTS_SCHEMA.fieldNames()
                                     if col != "user_valid_to")).count()
        check(f"{d}: NULL только в user_valid_to", nulls == 0, f"строк с NULL={nulls}")

        r.unpersist()


def meta_checks(spark, dataset, dates):
    h("3. Метаполя:")
    scd2 = read_table(spark, c.scd2_table_path(dataset), c.SCD2_SCHEMA) \
        .filter(F.col("snapshot_date").isin(dates)).withColumn("_table", F.lit("user_scd2")) \
        .withColumn("_date", F.col("snapshot_date"))
    rec = read_table(spark, c.recipients_table_path(dataset), c.RECIPIENTS_SCHEMA) \
        .filter(F.col("calculation_date").isin(dates)).withColumn("_table", F.lit("campaign_recipients")) \
        .withColumn("_date", F.col("calculation_date"))
    cols = ["_table", "_date", *c.META_COLUMNS]
    both = scd2.select(*cols).unionByName(rec.select(*cols))
    both.createOrReplaceTempView("m")
    summary = spark.sql("""
        SELECT _table, _date, _dag_id, _run_id, _task_id, _data_interval_start, _data_interval_end,
               count(*) rows, min(_loaded_at) min_loaded_at, max(_loaded_at) max_loaded_at
          FROM m GROUP BY 1,2,3,4,5,6,7 ORDER BY _date, _table DESC""")
    show(summary)
    print("Пустые партиции (0 строк) в сводку не попадают — их количество подтверждается проверками 1–2.")

    nulls = both.filter(" OR ".join(f"{x} IS NULL" for x in c.META_COLUMNS)).count()
    check("нет NULL/пустых значений в метаполях",
          nulls == 0 and both.filter("_dag_id = '' OR _run_id = '' OR _task_id = ''").count() == 0,
          f"строк с NULL={nulls}")

    per = spark.sql("SELECT _table, _date, count(DISTINCT struct(_dag_id,_run_id,_task_id,_data_interval_start,"
                    "_data_interval_end,_loaded_at)) n FROM m GROUP BY 1,2 HAVING n != 1").count()
    check("в каждой партиции один набор метаполей (один запуск, один _loaded_at)", per == 0, f"нарушений={per}")

    bad_int = spark.sql("""SELECT * FROM m WHERE _data_interval_end != _data_interval_start + INTERVAL 1 DAY
                           OR to_date(_data_interval_start) != _date
                           OR date_format(_data_interval_start, 'HH:mm:ss') != '00:00:00'""").count()
    check("интервал = ровно сутки с 00:00 UTC, дата партиции = дата начала интервала", bad_int == 0,
          f"нарушений={bad_int}")

    tasks = spark.sql("""SELECT * FROM m WHERE NOT ((_table = 'user_scd2' AND _task_id = 'build_user_scd2')
                         OR (_table = 'campaign_recipients' AND _task_id = 'build_campaign_recipients'))""").count()
    check("_task_id соответствует задаче, записавшей таблицу", tasks == 0)

    a = spark.sql("SELECT DISTINCT _date, _dag_id, _run_id, _data_interval_start, _data_interval_end "
                  "FROM m WHERE _table = 'user_scd2'")
    b = spark.sql("SELECT DISTINCT _date, _dag_id, _run_id, _data_interval_start, _data_interval_end "
                  "FROM m WHERE _table = 'campaign_recipients'")
    mism = b.exceptAll(a).count()
    check("у обеих задач одной даты одинаковые _dag_id, _run_id и интервал", mism == 0, f"расхождений={mism}")

def join_plan(spark, dataset, d):
    h(f"План JOIN (calculation_date={d})")
    dd = date.fromisoformat(d)
    ctx = c.RunContext("plan", "plan", "plan", d + "T00:00:00+00:00",
                       (dd + timedelta(days=1)).isoformat() + "T00:00:00+00:00", dataset)
    snap = c.read_partition(spark, c.scd2_table_path(dataset), c.scd2_partition_path(dataset, dd), c.SCD2_SCHEMA)
    camp = campaigns_for_interval(c.read_campaigns(spark, dataset), ctx)
    df = build_recipients(snap, camp)
    df.explain(mode="formatted")


def cmd_report(args):
    spark = c.create_spark("hw23_checks_report")
    try:
        print(f"dataset={args.dataset} dates={args.dates} Spark {spark.version} "
              f"timezone={spark.conf.get('spark.sql.session.timeZone')}")
        ev = c.read_events(spark, args.dataset)
        st = ev.agg(F.count("*").alias("n"), F.countDistinct("user_id").alias("u"),
                    F.min("event_time").alias("a"), F.max("event_time").alias("b")).first()
        print(f"Источник событий: rows={st.n} users={st.u} event_time=[{st.a}, {st.b}]")
        scd2_checks(spark, args.dataset, args.dates)
        recipients_checks(spark, args.dataset, args.dates)
        meta_checks(spark, args.dataset, args.dates)
        if not args.no_plan:
            join_plan(spark, args.dataset, args.dates[-1])
    finally:
        spark.stop()


# backup / compare
def cmd_backup(args):
    client = s3()
    n = 0
    for table in ("user_scd2", "campaign_recipients"):
        src = f"results/{args.dataset}/{table}/"
        dst = f"results/{args.dataset}/_backup/{args.tag}/{table}/"
        old = list_keys(client, dst)
        if old and not args.force:
            raise SystemExit(f"Копия {dst} уже существует; используйте другой --tag или --force")
        for k in old:
            client.delete_object(Bucket=c.BUCKET, Key=k)
        for key in list_keys(client, src):
            client.copy_object(Bucket=c.BUCKET, Key=dst + key[len(src):],
                               CopySource={"Bucket": c.BUCKET, "Key": key})
            n += 1
    print(f"BACKUP OK: скопировано объектов={n} -> s3://{c.BUCKET}/results/{args.dataset}/_backup/{args.tag}/")


def cmd_compare(args):
    spark = c.create_spark("hw23_checks_compare")
    try:
        h(f"4. Повторный расчёт {args.rerun_date}: сравнение с копией '{args.tag}'")
        backup_root = f"{c.results_root(args.dataset)}/_backup/{args.tag}"
        specs = [("user_scd2", c.SCD2_SCHEMA, c.SCD2_BUSINESS_COLUMNS, "snapshot_date"),
                 ("campaign_recipients", c.RECIPIENTS_SCHEMA, c.RECIPIENTS_BUSINESS_COLUMNS, "calculation_date")]
        for table, schema, business, pcol in specs:
            before = read_table(spark, f"{backup_root}/{table}", schema)
            after = read_table(spark, f"{c.results_root(args.dataset)}/{table}", schema)
            print(f"\n--- {table}")
            for d in args.dates:
                b = before.filter(F.col(pcol) == d)
                a = after.filter(F.col(pcol) == d)
                cols = business if d == args.rerun_date else schema.fieldNames()
                what = "бизнес-поля и поле даты (без 6 метаполей)" if d == args.rerun_date else "ВСЕ поля, включая метаполя"
                ba, ab = b.select(*cols).exceptAll(a.select(*cols)).count(), a.select(*cols).exceptAll(b.select(*cols)).count()
                nb, na = b.count(), a.count()
                check(f"{table} {d}: {what} совпадают", ba == 0 and ab == 0 and nb == na,
                      f"строк до={nb} после={na}; before−after={ba}, after−before={ab}")
                if d == args.rerun_date:
                    print("Метаполя до и после повтора:")
                    show(b.select(F.lit("before").alias("version"), *c.META_COLUMNS).distinct()
                         .unionByName(a.select(F.lit("after").alias("version"), *c.META_COLUMNS).distinct()))
                    rb = {r._run_id for r in b.select("_run_id").distinct().collect()}
                    ra = {r._run_id for r in a.select("_run_id").distinct().collect()}
                    if nb:
                        check(f"{table} {d}: _run_id сохранён (Clear внутри того же DAG run)", rb == ra, f"{rb} -> {ra}")
    finally:
        spark.stop()


# fixtures
TS = lambda s: datetime.fromisoformat(s)

# Ожидаемые снимки SCD2
EXPECTED_SCD2 = {
    "2026-01-21": [],
    "2026-01-23": [
        (1001, "2026-01-22 08:00:00", "2026-01-23 12:00:00", False, "alice@example.com", "alice", "Alice One"),
        (1001, "2026-01-23 12:00:00", None, True, "alice@mail.example", "alice", "Alice One"),
        (1002, "2026-01-23 12:00:00", None, True, "bob@example.com", "bob", "Bob Two"),
    ],
    "2026-01-25": [
        (1001, "2026-01-22 08:00:00", "2026-01-23 12:00:00", False, "alice@example.com", "alice", "Alice One"),
        (1001, "2026-01-23 12:00:00", "2026-01-24 09:00:00", False, "alice@mail.example", "alice", "Alice One"),
        (1001, "2026-01-24 09:00:00", "2026-01-25 12:00:00", False, "alice@mail.example", "alice", "Alicia One"),
        (1001, "2026-01-25 12:00:00", "2026-01-25 18:00:00", False, "alice@mail.example", "alice_new", "Alicia One"),
        (1001, "2026-01-25 18:00:00", None, True, "alice@mail.example", "alice", "Alicia One"),
        (1002, "2026-01-23 12:00:00", "2026-01-24 00:00:00", False, "bob@example.com", "bob", "Bob Two"),
        (1002, "2026-01-24 00:00:00", "2026-01-25 00:00:00", False, "bob@mail.example", "bob", "Bob Two"),
        (1002, "2026-01-25 00:00:00", None, True, "bob@post.example", "bob", "Bob Two"),
        (1003, "2026-01-24 18:00:00", None, True, "cara@Inbox.Example", "cara", "Cara Three"),
        (1004, "2026-01-25 23:59:59", None, True, "dan@example.com", "dan", "Dan Four"),
    ],
}
# Ожидаемые получатели
EXPECTED_RECIPIENTS = {
    "2026-01-21": ([], "нет рассылок и пустой снимок -> пустая партиция"),
    "2026-01-22": ([(112, 1001, "2026-01-22 08:00:00", "alice")], "профиль 1001 создан в 08:00, рассылка в 09:00"),
    "2026-01-23": ([(101, 1001, "2026-01-22 08:00:00", "alice"),
                    (102, 1002, "2026-01-23 12:00:00", "bob"),
                    (103, 1001, "2026-01-23 12:00:00", "alice")],
                   "104 (mail.example в 11:59:59) — 0 получателей: домен ещё старый"),
    "2026-01-24": ([(105, 1001, "2026-01-23 12:00:00", "alice"),
                    (105, 1002, "2026-01-24 00:00:00", "bob"),
                    (106, 1003, "2026-01-24 18:00:00", "cara")],
                   "107 (17:59:59) — 0: профиль 1003 появляется только в 18:00"),
    "2026-01-25": ([(108, 1002, "2026-01-25 00:00:00", "bob"),
                    (109, 1001, "2026-01-24 09:00:00", "alice"),
                    (110, 1004, "2026-01-25 23:59:59", "dan"),
                    (115, 1001, "2026-01-25 12:00:00", "alice_new"),
                    (116, 1001, "2026-01-25 18:00:00", "alice")],
                   "113 absent.example — 0; 111 (26.01) и 114 (27.01) в интервал не входят"),
    "2026-01-27": ([], "единственная рассылка 114 absent.example -> пустой результат"),
}


def run_fixture_jobs(d):
    start = datetime.fromisoformat(d + "T00:00:00+00:00")
    end = start + timedelta(days=1)
    common = ["--dag-id", "hw23_fixtures_manual", "--run-id", f"manual__fixtures_{d}",
              "--data-interval-start", start.isoformat(), "--data-interval-end", end.isoformat(),
              "--dataset", "fixtures"]
    jobs = os.path.dirname(os.path.abspath(__file__))
    subprocess.run([sys.executable, f"{jobs}/build_user_scd2.py", "--task-id", "build_user_scd2", *common],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run([sys.executable, f"{jobs}/build_campaign_recipients.py", "--task-id",
                    "build_campaign_recipients", "--scd2-path",
                    c.scd2_partition_path("fixtures", start.date()), *common],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def check_empty_parquet(spark, path, schema, name):
    df = spark.read.parquet(path)
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    expected = {f.name: f.dataType.simpleString() for f in schema.fields}
    files = [f for f in df.inputFiles() if f.endswith(".parquet")]
    check(f"{name}: 0 строк, Parquet читается",
          df.count() == 0 and actual == expected and len(files) >= 1,
          f"файлов={len(files)} полей={len(actual)} отличия={set(expected.items()) ^ set(actual.items()) or 'нет'}")


def cmd_fixtures(args):
    dates = sorted(set(EXPECTED_SCD2) | set(EXPECTED_RECIPIENTS))
    if not args.skip_run:
        for d in dates:
            print(f"Расчёт fixtures за {d} ...", flush=True)
            run_fixture_jobs(d)
    spark = c.create_spark("hw23_checks_fixtures")
    try:
        h("Контрольные примеры на data/fixtures (s3a://hw23/results/fixtures/)")
        for d in dates:
            dd = date.fromisoformat(d)
            snap = c.read_partition(spark, c.scd2_table_path("fixtures"), c.scd2_partition_path("fixtures", dd),
                                    c.SCD2_SCHEMA)
            rec = c.read_partition(spark, c.recipients_table_path("fixtures"),
                                   c.recipients_partition_path("fixtures", dd), c.RECIPIENTS_SCHEMA)
            print(f"\n--- D={d}: снимок SCD2 ({snap.count()} строк)")
            show(snap.select("user_id", "user_fio", "user_email", "user_login", "valid_from", "valid_to",
                             "is_current").orderBy("user_id", "valid_from"))
            if d in EXPECTED_SCD2:
                exp = spark.createDataFrame(
                    [(u, TS(a), TS(b) if b else None, cur, e, lg, fio) for u, a, b, cur, e, lg, fio in EXPECTED_SCD2[d]],
                    "user_id bigint, valid_from timestamp, valid_to timestamp, is_current boolean, "
                    "user_email string, user_login string, user_fio string")
                act = snap.select(*exp.columns)
                diff = exp.exceptAll(act).count() + act.exceptAll(exp).count()
                check(f"fixtures {d}: снимок SCD2 совпадает с ожидаемым", diff == 0, f"расхождений={diff}")
            print(f"--- D={d}: получатели ({rec.count()} строк)")
            show(rec.select("campaign_id", "campaign_name", "email_domain", "send_at", "user_id", "user_email",
                            "user_login", "user_valid_from", "user_valid_to").orderBy("campaign_id", "user_id"))
            rows, note = EXPECTED_RECIPIENTS[d]
            exp = spark.createDataFrame([(a, b, TS(v), lg) for a, b, v, lg in rows],
                                        "campaign_id bigint, user_id bigint, user_valid_from timestamp, user_login string")
            act = rec.select(*exp.columns)
            diff = exp.exceptAll(act).count() + act.exceptAll(exp).count()
            check(f"fixtures {d}: получатели совпадают с ожидаемыми ({note})", diff == 0, f"расхождений={diff}")
            if not rows:
                check_empty_parquet(spark, c.recipients_partition_path("fixtures", dd), c.RECIPIENTS_SCHEMA,
                                    f"fixtures {d}: пустая партиция campaign_recipients")
            if d in EXPECTED_SCD2 and not EXPECTED_SCD2[d]:
                check_empty_parquet(spark, c.scd2_partition_path("fixtures", dd), c.SCD2_SCHEMA,
                                    f"fixtures {d}: пустой снимок user_scd2")
        print("\nСхема user_scd2:"); snap.printSchema()
        print("Схема campaign_recipients:"); rec.printSchema()
    finally:
        spark.stop()


# export
def cmd_export(args):
    client = s3()
    out = args.out
    n = 0
    for table in ("user_scd2", "campaign_recipients"):
        prefix = f"results/{args.dataset}/{table}/"
        for key in list_keys(client, prefix):
            if not any(f"={d}/" in key for d in args.dates):
                continue
            local = os.path.join(out, key)
            os.makedirs(os.path.dirname(local), exist_ok=True)
            client.download_file(c.BUCKET, key, local)
            n += 1
    print(f"EXPORT OK: файлов={n} -> {out}/results/{args.dataset}/")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("report", "backup", "compare", "export"):
        sp = sub.add_parser(name)
        sp.add_argument("--dataset", default="demo")
        sp.add_argument("--dates", nargs="+", default=DEFAULT_DATES)
        if name == "report":
            sp.add_argument("--no-plan", action="store_true")
        if name in ("backup", "compare"):
            sp.add_argument("--tag", default="before_rerun")
        if name == "backup":
            sp.add_argument("--force", action="store_true")
        if name == "compare":
            sp.add_argument("--rerun-date", default="2026-01-23")
        if name == "export":
            sp.add_argument("--out", default="/opt/airflow/output")
    fx = sub.add_parser("fixtures")
    fx.add_argument("--skip-run", action="store_true")
    args = p.parse_args()
    {"report": cmd_report, "backup": cmd_backup, "compare": cmd_compare,
     "fixtures": cmd_fixtures, "export": cmd_export}[args.cmd](args)
    h("ИТОГ")
    if FAILURES:
        print(f"FAILED: {len(FAILURES)} проверок:\n  - " + "\n  - ".join(FAILURES))
        sys.exit(1)
    print("ALL CHECKS PASSED" if args.cmd in ("report", "compare", "fixtures") else "DONE")


if __name__ == "__main__":
    main()
