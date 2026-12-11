"""Recover ZIP quality functions from actual main streaming outcomes."""
import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F

from experiments.baseline import IDENTITY, ROOT, main_source, normalization, with_identity
from experiments.quality import KEY, check, finite, flag_outliers, job_summary, monthly, series_key, sum_if, write_plan


def batch_intervals(progress, topic):
    intervals = []
    for run in progress:
        for batch in run["progress"]["clean"]:
            source = batch["sources"][0]
            end = source.get("endOffset")
            if not end or not batch["numInputRows"]:
                continue
            start = source.get("startOffset") or {topic: {"0": 0}}
            states = batch["stateOperators"]
            if len(states) != 1:
                raise ValueError("Expected one deduplication state operator")
            intervals.append((batch["batchId"], start[topic]["0"], end[topic]["0"],
                              batch["eventTime"]["watermark"], states[0]["numRowsDroppedByWatermark"],
                              states[0]["customMetrics"].get("numDroppedDuplicateRows")))
    return intervals


def audit(spark, normalized, accepted, rejected, intervals):
    # This replay lab has one partition. Production requires partition-specific progress ranges.
    bounds = spark.createDataFrame(intervals, "batch long, low long, high long, watermark string,"
                                  " late_total long, duplicate_total long")
    def tag(frame):
        return frame.join(F.broadcast(bounds), (F.col("offset") >= F.col("low")) &
                          (F.col("offset") < F.col("high")), "left")
    candidates = tag(normalized.join(accepted.select(*IDENTITY), IDENTITY, "left_anti")
                     .join(rejected.select(*IDENTITY), IDENTITY, "left_anti"))
    late_candidate = F.coalesce(F.col("ingested_ts") <= F.to_timestamp("watermark"), F.lit(False))
    by_batch = Window.partitionBy("batch")
    candidates = (candidates.withColumn("_late_candidate", late_candidate)
                  .withColumn("_late_candidates", sum_if(F.col("_late_candidate")).over(by_batch))
                  .withColumn("_remaining", F.count("*").over(by_batch) - F.col("late_total")))
    incoming = candidates.alias("c")
    winners = tag(accepted).alias("w")
    matching = F.col("w.batch") <= F.col("c.batch")
    for column in KEY + ["obs_date"]:
        matching = matching & F.col(f"w.{column}").eqNullSafe(F.col(f"c.{column}"))
    ranked = (incoming.join(winners, matching, "left")
              .select("c.*", F.col("w.topic").alias("winner_topic"),
                      F.col("w.partition").alias("winner_partition"), F.col("w.offset").alias("winner_offset"),
                      F.col("w.value").alias("winner_value"), F.col("w.batch").alias("winner_batch"))
              .withColumn("_rank", F.row_number().over(Window.partitionBy(*IDENTITY)
                          .orderBy(F.desc_nulls_last("winner_batch"), F.asc("winner_offset"))))
              .filter("_rank = 1"))
    late_proven = (F.col("late_total") > 0) & (F.col("late_total") == F.col("_late_candidates"))
    duplicate_proven = ((F.col("late_total") == 0) | late_proven) & (
        F.col("duplicate_total") == F.col("_remaining")) & F.col("winner_offset").isNotNull()
    return (ranked.withColumn("audit_type", F.when(late_proven & F.col("_late_candidate"), "late_dropped")
                              .when(duplicate_proven & (F.col("value_num") == F.col("winner_value")), "exact_duplicate")
                              .when(duplicate_proven, "conflicting_duplicate").otherwise("unresolved"))
            .withColumn("reason", F.when(F.col("audit_type") == "late_dropped", "watermark_and_state_count")
                        .when(F.col("audit_type") == "unresolved", "no_conclusive_state_trace")
                        .otherwise("observed_winner_and_state_count"))
            .withColumns({c:F.when(F.col("audit_type").isin("exact_duplicate","conflicting_duplicate"), F.col(c))
                          for c in ("winner_topic","winner_offset","winner_partition","winner_value","winner_batch")})
            .drop("_rank", "_late_candidate", "_late_candidates", "_remaining"))


def run(spark, source, output):
    start = time.perf_counter()
    manifest = json.loads((source / "manifest.json").read_text())
    assert manifest["status"] == "complete" and manifest["version"] == "v1-stream"
    snapshot = manifest["snapshot"]
    raw = spark.read.parquet(str(source / "raw"))
    env = dict(raw=raw.select(F.col("payload").alias("value"), *IDENTITY,
                              F.col("kafka_timestamp").alias("timestamp")), IDENTITY=IDENTITY,
               F=F)
    from pyspark.sql.types import StringType, StructField, StructType
    from ingestion.catalog import indicator_names
    env.update(StringType=StringType, StructField=StructField, StructType=StructType, indicator_names=indicator_names)
    exec(with_identity(normalization(main_source("stream_clean.py"))), env)
    parsed = env["df"].join(raw.select(*IDENTITY, "payload"), IDENTITY).cache()
    accepted = spark.read.parquet(str(source / "clean"))
    rejected = spark.read.parquet(str(source / "quarantine"))
    intervals = batch_intervals(json.loads((source / "progress.json").read_text()), manifest["topic"])
    dispositions = audit(spark, parsed, accepted, rejected, intervals)
    observations = flag_outliers(
        accepted.withColumn("series_key", series_key(*KEY))
        .withColumn("measure", F.when(F.col("source") != "yfinance", "value")
                    .when(F.col("indicator_key").endswith("volume"), "Volume")
                    .when(F.col("indicator_key").endswith("adjclose"), "Adj Close").otherwise("Close"))
        .withColumn("native_frequency", F.lit(None).cast("string")), "ratio").cache()
    gold = monthly(observations, snapshot["as_of"]).cache()
    quarantine = rejected.join(raw.select(*IDENTITY,"payload"), IDENTITY)
    datasets = {"silver/observations": observations, "silver/quarantine": quarantine,
                "silver/duplicate_audit": dispositions, "gold/monthly": gold}
    try:
        write_plan(output, observations=observations, monthly=gold, audit=dispositions)
        timings = {}
        for path, df in datasets.items():
            tick = time.perf_counter()
            (df.withColumn("snapshot_id", F.lit(snapshot["snapshot_id"])).write.parquet(str(output / path)))
            timings[path] = time.perf_counter() - tick
        dispositions = spark.read.parquet(str(output / "silver/duplicate_audit"))
        counts = {r[0]:r[1] for r in dispositions.groupBy("audit_type").count().collect()}
        statuses = {r[0]:r[1] for r in observations.groupBy("outlier_status").count().collect()}
        rejected_counts = manifest["storage"]["quarantine"].get("reasons", {})
        metrics = {"1_raw_rows": snapshot["count"], "2_rejected_bad_date": rejected_counts.get("bad_date",0),
                   "3_rejected_missing_value": rejected_counts.get("missing_value",0),
                   "4_rejected_sentinel": rejected_counts.get("sentinel",0),
                   "5_rejected_duplicate": counts.get("exact_duplicate",0)+counts.get("conflicting_duplicate",0),
                   "6_clean_rows": sum(statuses.values()), "7_outliers_flagged": statuses.get("outlier",0),
                   "8_monthly_rows": gold.count(), "audit_rows": sum(counts.values()),
                   "quarantined": sum(rejected_counts.values()), **statuses, **counts,
                   "distinct_indicator_spellings_raw": parsed.agg(F.countDistinct("indicator_raw")).first()[0],
                   "distinct_indicators_clean": observations.agg(F.countDistinct("series_key")).first()[0]}
        legacy_cols = ["source", "series_id", "indicator", "month", "median_value", "min_value", "max_value", "n_obs"]
        expected = spark.read.parquet(str(source/"monthly")).select(*legacy_cols)
        actual = gold.select(*legacy_cols)
        delta = actual.exceptAll(expected).unionByName(expected.exceptAll(actual)).count()
        identity = (accepted.select(*IDENTITY).unionByName(rejected.select(*IDENTITY))
                    .unionByName(dispositions.select(*IDENTITY)))
        raw_ids = raw.select(*IDENTITY)
        mismatches = identity.exceptAll(raw_ids).unionByName(raw_ids.exceptAll(identity)).count()
        checks = [check("raw_identity_accounting",0,mismatches),
                  check("all_dispositions_known",0,counts.get("unresolved",0)),
                  check("legacy_monthly_parity",0,delta),
                  check("monthly_used_count",0,gold.filter("n_used != n_obs - n_outliers").count()),
                  check("finite_accepted",0,observations.filter(~finite(F.col("value"))).count())]
        timings["processing"] = time.perf_counter() - start
        # Preserve the actual published schemas with the snapshot lineage column.
        datasets = {p:spark.read.parquet(str(output/p)) for p in datasets}
        job_summary(spark, output, snapshot, "V1", "500d first accepted; causal ratio", datasets,
                    metrics, checks, timings, [Path(__file__),ROOT/"experiments/quality.py"], True)
    finally:
        for df in (parsed, observations, gold):
            df.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    out = args.output.resolve()
    if ROOT / ".lab" not in out.parents:
        parser.error("Use an output directory under .lab")
    out.mkdir(parents=True, exist_ok=False)
    spark = SparkSession.builder.config("spark.sql.legacy.timeParserPolicy", "CORRECTED").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, args.input.resolve(), out)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
