"""Small Spark regressions for edge cases beyond the complete fixture replay."""
from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import SparkSession

from experiments.catalog_spark import SCHEMA, catalog_rows
from experiments.quality import flag_outliers, monthly
from experiments.snapshots import encode, record
from experiments.v2 import classify


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[2]").config("spark.ui.enabled","false")
               .config("spark.sql.session.timeZone","UTC").config("spark.sql.shuffle.partitions","2")
               .config("spark.sql.legacy.timeParserPolicy","CORRECTED").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_transport_replay_and_conflict(spark):
    timestamp = datetime(2025,1,1)
    message = encode(record("eia","NG.RNGWHHD.D","2024-12-01",3.1,"USD/MMBtu"))
    conflict = encode(record("eia","NG.RNGWHHD.D","2024-12-01",3.2,"USD/MMBtu"))
    raw = spark.createDataFrame([("fixture","test",0,0,timestamp,message.encode())]*2+
         [("fixture","test",0,1,timestamp,conflict.encode())],
         "snapshot_id string,topic string,partition int,offset long,kafka_timestamp timestamp,payload binary")
    result = {r.offset:r for r in classify(raw,spark.createDataFrame(catalog_rows(),SCHEMA),"2025-12-31")
              .select("offset","reject_reason","transport_replays").collect()}
    assert len(result) == 2 and result[0].transport_replays == 1
    assert {r.reject_reason for r in result.values()} == {"conflicting_duplicate"}


def test_causal_outliers_and_all_flagged_month(spark):
    frame = spark.createDataFrame([
        ("gas","eia","NG.RNGWHHD.D","value","Henry Hub Natural Gas","USD/MMBtu","daily","test",0,i,
         date(2025,1,27)+timedelta(days=i),value)
        for i,value in enumerate([3.,3.,3.,3.,3.,300.])],
        "series_key string, source string, series_id string, measure string, indicator string, unit string,"
        "native_frequency string, topic string, partition int, offset long, obs_date date, value double")
    result = flag_outliers(frame,"ratio")
    rows = result.orderBy("offset").collect()
    assert [row.history_count for row in rows] == list(range(6))
    assert all(row.is_outlier is None for row in rows[:5])
    assert rows[5].is_outlier and rows[5].rolling_median == 3
    feb = monthly(result,"2025-02-10").where("month = '2025-02-01'").first()
    assert feb.n_obs == 1 and feb.n_outliers == 1 and feb.n_used == 0
    assert feb.avg_value is None and feb.median_value == 300 and not feb.is_closed_month
