import json
import os
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from cinema import warehouse as w

ROOT = Path(os.getenv("FIXTURE_DIR", Path(__file__).resolve().parents[2] / "data" / "fixture"))
CUTOFF = "2026-01-04T00:00:00Z"


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").appName("cinema-test")
               .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2").config("spark.driver.memory", "768m")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def load(spark, name, fields, late):
    path = ROOT / f"{name}.jsonl"
    if not path.exists():
        path = ROOT / f"fixture_{name}.jsonl"
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    return spark.createDataFrame(
        [row for row in rows if late or row.get("available_at", "") < CUTOFF], w.schema(fields)
    )


@pytest.mark.parametrize("late", [False, True])
def test_fixture(spark, late):
    events = w.clean_events(load(spark, "events", w.EVENTS, late))
    changes = w.clean_changes(load(spark, "profile_changes", w.CHANGES, late))
    catalogue = load(spark, "catalogue", w.CATALOGUE, late)
    w.check_catalogue(catalogue)
    profiles = w.scd2(changes)
    w.check_scd2(profiles)
    assert profiles.filter("user_id = 1001").count() == (4 if late else 3)
    joined = w.join_views(events, profiles, catalogue)
    metrics = w.marts(events, joined)
    assert joined.count() == (20 if late else 19)
    assert joined.filter("event_time = '2026-01-01 12:00:00'").first().country == ("KZ" if late else "RU")
    assert joined.filter("event_time = '2026-01-02 00:00:00'").first().subscription_tier == "premium"
    assert metrics["minute"].filter("minute = '2026-01-01 00:01:00' AND content_id = 0").first().view_count == 1
    assert metrics["country_tier"].filter("day = '2026-01-01' AND country = 'KZ'").count() == int(late)
    assert metrics["top_content"].filter("day = '2026-01-01' AND rank = 1").first().content_id == 0
    assert metrics["search_words"].filter("word = 'кино'").count() == 0
    w.verify_rdd(spark, events, joined, metrics)
