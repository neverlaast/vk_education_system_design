import re

from pyspark.sql import Window, functions as F, types as T

EVENTS = {"event_id": "string", "event_time": "string", "user_id": "long", "event_type": "string",
          "content_id": "long", "watch_time_seconds": "long", "query": "string", "available_at": "string"}
CHANGES = {"change_id": "string", "user_id": "long", "effective_at": "string", "country": "string",
           "subscription_tier": "string", "available_at": "string"}
CATALOGUE = {"content_id": "long", "category": "string", "duration_seconds": "long"}
KEYS = {
    "minute": ("day", "minute", "content_id"),
    "country_tier": ("day", "country", "subscription_tier"),
    "top_content": ("day", "rank"),
    "search_words": ("day", "word"),
}
TIMESTAMP = "yyyy-MM-dd'T'HH:mm:ssX"
SPACE = r"(?U)\s+"


def schema(fields):
    types = {"string": T.StringType, "long": T.LongType}
    return T.StructType([T.StructField(name, types[dtype]()) for name, dtype in fields.items()])


def require_empty(frame, context):
    sample = frame.limit(3).toJSON().collect()
    if sample:
        raise ValueError(f"{context}: {sample}")


def assert_unique(frame, columns, context):
    require_empty(frame.groupBy(*columns).count().filter("count > 1"), context)


def distinct_business(rows, id_column, required):
    business = rows.drop("available_at").distinct().cache()
    require_empty(business.filter(~F.coalesce(required, F.lit(False))), f"Invalid {id_column}")
    assert_unique(business, [id_column], f"Conflicting payloads for {id_column}")
    return business


def nonempty(name):
    return F.col(name).isNotNull() & (F.length(F.trim(F.col(name))) > 0)


def clean_events(events):
    events = events.withColumn("event_time", F.to_timestamp("event_time", TIMESTAMP))
    valid_view = ((F.col("event_type") == "view") & (F.col("content_id") >= 0)
                  & (F.col("watch_time_seconds") >= 0) & F.col("query").isNull())
    valid_search = ((F.col("event_type") == "search") & F.col("query").isNotNull()
                    & F.col("content_id").isNull() & F.col("watch_time_seconds").isNull())
    return distinct_business(events, "event_id", nonempty("event_id") & F.col("event_time").isNotNull()
                             & (F.col("user_id") >= 0) & (valid_view | valid_search))


def clean_changes(changes):
    changes = changes.withColumn("effective_at", F.to_timestamp("effective_at", TIMESTAMP))
    return distinct_business(
        changes, "change_id", nonempty("change_id") & F.col("effective_at").isNotNull()
        & (F.col("user_id") >= 0) & F.col("country").isin("RU", "KZ", "BY", "AM")
        & F.col("subscription_tier").isin("basic", "standard", "premium"),
    )


def check_catalogue(catalogue):
    valid = F.coalesce((F.col("content_id") >= 0) & nonempty("category")
                       & (F.col("duration_seconds") > 0), F.lit(False))
    require_empty(catalogue.filter(~valid), "Invalid catalogue")
    assert_unique(catalogue, ["content_id"], "Duplicate catalogue key")


def scd2(changes):
    states = changes.drop("change_id").distinct()
    assert_unique(states, ["user_id", "effective_at"], "Conflicting profile states at the same timestamp")
    order = Window.partitionBy("user_id").orderBy("effective_at")
    state = F.struct("country", "subscription_tier")
    return (states.withColumn("previous", F.lag(state).over(order))
            .filter(F.col("previous").isNull() | (F.col("previous") != state))
            .drop("previous")
            .withColumn("valid_to", F.lead("effective_at").over(order))
            .withColumnRenamed("effective_at", "valid_from"))


def check_scd2(versions):
    assert_unique(versions, ["user_id", "valid_from"], "Duplicate SCD2 start")
    window = Window.partitionBy("user_id").orderBy("valid_from")
    require_empty(
        versions.withColumn("next_from", F.lead("valid_from").over(window)).filter(
            (~F.col("valid_to").eqNullSafe(F.col("next_from")))
            | (F.col("valid_to") <= F.col("valid_from"))
        ),
        "Overlapping, missing or nonpositive SCD2 interval",
    )


def join_views(events, versions, catalogue):
    views = events.filter("event_type = 'view'").alias("e")
    versions, catalogue = versions.alias("p"), catalogue.alias("c")
    temporal = (
        (F.col("e.user_id") == F.col("p.user_id"))
        & (F.col("e.event_time") >= F.col("p.valid_from"))
        & (F.col("p.valid_to").isNull() | (F.col("e.event_time") < F.col("p.valid_to")))
    )
    joined = (
        views.join(versions, temporal, "left")
        .join(F.broadcast(catalogue), F.col("e.content_id") == F.col("c.content_id"), "left")
        .select("e.*", "p.country", "p.subscription_tier", "p.valid_from",
                F.col("c.content_id").alias("catalogue_match"), "c.category", "c.duration_seconds")
        .cache()
    )
    require_empty(joined.filter(F.col("valid_from").isNull() | F.col("catalogue_match").isNull()),
                  "View without catalogue or profile match")
    assert_unique(joined, ["event_id"], "View joined to multiple catalogue/profile versions")
    return joined


def date_key(frame):
    return frame.withColumn("day", F.to_date("event_time"))


def views_agg(frame, *keys):
    return frame.groupBy(*keys).agg(F.count("*").alias("view_count"),
                                    F.sum("watch_time_seconds").alias("watch_seconds"))


def marts(events, views):
    views = date_key(views)
    minute = views_agg(views.withColumn("minute", F.date_trunc("minute", "event_time")),
                       "day", "minute", "content_id")
    country = views_agg(views, "day", "country", "subscription_tier")
    order = Window.partitionBy("day").orderBy(F.desc("view_count"), F.asc("content_id"))
    top = (views.groupBy("day", "content_id").agg(F.count("*").alias("view_count"))
           .withColumn("rank", F.row_number().over(order)).filter("rank <= 5"))
    words = (date_key(events.filter("event_type = 'search'"))
             .select("day", F.explode(F.split(F.lower("query"), SPACE)).alias("word"))
             .filter(F.length("word") > 4)
             .groupBy("day", "word").agg(F.count("*").alias("word_count")))
    return {"minute": minute, "country_tier": country, "top_content": top, "search_words": words}


def tokens(query):
    return (word for word in re.split(r"\s+", query.lower()) if len(word) > 4)


def best_five(pair):
    return sorted(pair, key=lambda item: (-item[1], item[0]))[:5]


def verify_rdd(spark, events, views, actual):
    words = (date_key(events.filter("event_type = 'search'")).select("day", "query").rdd
             .flatMap(lambda row: (((row.day, token), 1) for token in tokens(row.query)))
             .reduceByKey(lambda a, b: a + b)
             .map(lambda item: (*item[0], item[1])))
    counts = (date_key(views).select("day", "content_id").rdd
              .map(lambda row: ((row.day, row.content_id), 1)).reduceByKey(lambda a, b: a + b))
    top = (counts.map(lambda item: (item[0][0], (item[0][1], item[1])))
           .combineByKey(lambda item: [item], lambda old, item: best_five(old + [item]),
                         lambda left, right: best_five(left + right))
           .flatMap(lambda item: ((item[0], rank, content, count)
                                  for rank, (content, count) in enumerate(item[1], 1))))
    specs = [
        ("search_words", words, "day date, word string, word_count long"),
        ("top_content", top, "day date, rank int, content_id long, view_count long"),
    ]
    for name, records, record_schema in specs:
        expected = spark.createDataFrame(records, record_schema)
        dataframe = actual[name].select(*expected.columns)
        require_empty(expected.exceptAll(dataframe), f"{name}: RDD result missing from DataFrame")
        require_empty(dataframe.exceptAll(expected), f"{name}: DataFrame result missing from RDD")
