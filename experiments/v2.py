"""Validate and clean an immutable bounded raw Kafka snapshot in the Spark lab."""
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F

from experiments.baseline import IDENTITY, ROOT
from experiments.catalog_spark import SCHEMA, catalog_rows
from experiments.quality import check, finite, flag_outliers, job_summary, monthly, series_key, sum_if, write_plan
from experiments.snapshots import dump

PAYLOAD_SCHEMA = ("source string, series_id string, indicator string, date string, value string,"
                  " ingested_at string, unit string, description string, _bad_json string")
FORMATS = ("yyyy-MM-dd", "yyyy-MM-dd'T'HH:mm:ss'Z'", "MM/dd/yyyy", "yyyy/MM/dd", "dd-MMM-yyyy",
           "yyyyMMdd", "dd.MM.yyyy", "MMMM dd, yyyy", "yyyy-MM")

UNIT_ALIASES = {"dollars per million btu":"USD/MMBtu", "dollars per barrel":"USD/bbl",
                "dollars per gallon":"USD/gal", "percent":"%", "pct":"%", "usd/mmbtu":"USD/MMBtu",
                "usd/bbl":"USD/bbl", "usd/gal":"USD/gal", "billion usd":"billion USD",
                "index points":"index points", "reported volume":"reported volume"}


def normalize(raw, catalog, cutoff):
    parsed = raw.withColumn("d", F.from_json(F.col("payload").cast("string"), PAYLOAD_SCHEMA,
                                           {"columnNameOfCorruptRecord":"_bad_json"}))
    frame = parsed.select("*", F.col("d.source").alias("source_raw"), F.trim("d.indicator").alias("indicator_raw"),
                          F.upper(F.trim("d.series_id")).alias("series_id"), F.trim("d.unit").alias("unit_raw"),
                          F.col("d.date").alias("date_raw"), F.col("d.value").alias("value_raw"))
    frame = (frame.withColumn("source", F.regexp_replace(F.lower(F.trim("source_raw")), "_api$", ""))
             .withColumn("indicator_key", F.regexp_replace(F.lower(F.regexp_replace("indicator_raw", "&", "and")),
                                                           "[^a-z0-9]", ""))
             .withColumn("obs_date", F.coalesce(*[F.try_to_timestamp(F.trim("date_raw"),F.lit(fmt)).cast("date")
                                                  for fmt in FORMATS]))
             .withColumn("ingested_ts", F.expr("try_cast(d.ingested_at AS timestamp)"))
             .withColumn("value", F.expr("try_cast(regexp_replace(value_raw, '[,$%\\\\s]', '') AS double)")))
    a, c = frame.alias("a"), catalog.alias("c")
    matched = ((a.source == c.source) & (a.series_id == c.series_id) &
               ((a.source != "yfinance") | (a.indicator_key == c.catalog_name_key)))
    frame = (a.join(F.broadcast(c), matched, "left")
             .select("a.*", *[F.col(f"c.{col}") for col in catalog.columns if col not in ("source","series_id")])
             .withColumn("series_key", F.when(F.col("measure").isNotNull(),
                                             series_key("source", "series_id", "measure")))
             .withColumn("indicator", F.col("display_name"))
             .withColumn("unit", F.col("canonical_unit"))
             .withColumn("period", F.when(F.col("native_frequency") == "monthly", F.trunc("obs_date","month"))
                         .when(F.col("native_frequency") == "quarterly", F.trunc("obs_date","quarter"))
                         .otherwise(F.col("obs_date"))))
    value = F.col("value")
    aliases = F.create_map(*[F.lit(item) for pair in UNIT_ALIASES.items() for item in pair])
    unit = F.coalesce(F.element_at(aliases, F.lower("unit_raw")), F.lower("unit_raw"))
    mismatched_unit = (F.length("unit_raw") > 0) & (unit != F.col("canonical_unit"))
    sentinel = value.isin(-999.0,-9999.0) | ((F.col("sentinel_policy") == "exact_codes") & (value == 999999.0))
    domain = ((F.col("value_kind").isin("index","gdp") & (value <= 0)) |
              ((F.col("value_kind") == "volume") & (value < 0)) |
              ((F.col("value_kind") == "unemployment") & ~value.between(0,100)))
    checks = (
        ("invalid_json", F.col("d").isNull() | F.col("d._bad_json").isNotNull()),
        ("missing_identifier", F.coalesce(F.length("source"),F.lit(0)) == 0),
        ("missing_identifier", F.coalesce(F.length("series_id"),F.lit(0)) == 0),
        ("missing_identifier", F.coalesce(F.length("indicator_key"),F.lit(0)) == 0),
        ("unknown_identifier", F.col("series_key").isNull()),
        ("bad_date", F.col("obs_date").isNull() | (F.col("obs_date") > F.lit(cutoff).cast("date"))),
        ("bad_ingested_at", F.col("ingested_ts").isNull()),
        ("missing_value", ~finite(value)),
        ("unit_mismatch", mismatched_unit),
        ("sentinel", sentinel),
        ("domain_violation", domain),
    )
    issues = F.array_distinct(F.filter(F.array(*[F.when(condition, F.lit(name)) for name,condition in checks]),
                                       lambda reason: reason.isNotNull()))
    return (frame.withColumn("validation_reasons", issues)
            .withColumn("reject_reason", F.when(F.size(issues) > 0, F.element_at(issues, 1)))
            .withColumn("value_warning", F.when((value == 0) & (F.col("value_kind") == "price"),
                                               "zero_price_review"))
            .drop("d","display_name","catalog_name_key","canonical_unit"))


def classify(raw, catalog, cutoff):
    identity = Window.partitionBy(*IDENTITY)
    # A transport replay is byte-identical at the same topic/partition/offset.
    hashed = raw.withColumn("_signature", F.coalesce(F.sha2("payload",256),F.lit("tombstone")))
    ordered = identity.orderBy("kafka_timestamp","_signature")
    unique = (hashed.withColumn("transport_replays", F.count("*").over(identity)-1)
              .withColumn("transport_conflict", F.min("_signature").over(identity) != F.max("_signature").over(identity))
              .withColumn("_row", F.row_number().over(ordered)).filter("_row = 1").drop("_row","_signature"))
    typed = normalize(unique, catalog, cutoff)
    typed = typed.withColumn("reject_reason", F.when(F.col("transport_conflict"), "transport_conflict")
                            .otherwise(F.col("reject_reason")))
    # Invalid rows cannot compete with a valid observation at the same business key.
    group = Window.partitionBy("series_key", "period")
    valid = typed.filter(F.col("reject_reason").isNull())
    ranked = group.orderBy("kafka_timestamp", *IDENTITY)
    winner = F.first(F.struct(*IDENTITY), ignorenulls=True).over(ranked)
    valid = (valid.withColumn("_rank", F.row_number().over(ranked))
             .withColumn("winner", winner)
             .withColumn("group_conflict", F.min("value").over(group) != F.max("value").over(group))
             .withColumn("reject_reason", F.when(F.col("group_conflict"), "conflicting_duplicate")
                         .when(F.col("_rank") > 1, "exact_duplicate"))
             .withColumn("winner", F.when(F.col("reject_reason") == "exact_duplicate", F.col("winner")))
             .drop("_rank"))
    return valid.unionByName(typed.filter(F.col("reject_reason").isNotNull()), allowMissingColumns=True)


def datasets_for(classified, detector, as_of):
    obs = flag_outliers(classified.filter(F.col("reject_reason").isNull()).drop("payload"), detector)
    quarantine = classified.filter(F.col("reject_reason").isNotNull())
    duplicates = classified.filter(F.col("reject_reason").isin("conflicting_duplicate","exact_duplicate"))
    replays = classified.filter("transport_replays > 0")
    audit = (duplicates.withColumn("audit_type", F.col("reject_reason"))
             .unionByName(replays.withColumn("audit_type", F.lit("transport_replay"))))
    return {"silver/observations":obs, "silver/quarantine":quarantine,
            "silver/duplicate_audit":audit, "gold/monthly":monthly(obs,as_of)}


def compute_metrics(frames, raw, optimized):
    obs, bad, audit, gold = [frames[k] for k in ("silver/observations","silver/quarantine",
                                                "silver/duplicate_audit","gold/monthly")]
    status = ("normal","outlier","not_evaluated")
    if optimized:
        counts = obs.agg(F.count("*").alias("accepted"), F.countDistinct("series_key").alias("series"),
                         *[sum_if(F.col("outlier_status") == s).alias(s) for s in status]).first().asDict()
    else:
        counts = dict(accepted=obs.count(), series=obs.select("series_key").distinct().count(),
                      **{s:obs.filter(F.col("outlier_status") == s).count() for s in status})
    reasons = {r[0]:r[1] for r in bad.groupBy("reject_reason").count().collect()}
    transport = audit.filter("audit_type = 'transport_replay'").agg(F.sum("transport_replays")).first()[0] or 0
    return dict(counts, **{f"rejected_{k}":v for k,v in reasons.items()},
                **{"1_raw_rows": raw.count(),"2_rejected_bad_date":reasons.get("bad_date",0),
                   "3_rejected_missing_value":reasons.get("missing_value",0),"4_rejected_sentinel":reasons.get("sentinel",0),
                   "5_rejected_duplicate":reasons.get("exact_duplicate",0)+reasons.get("conflicting_duplicate",0),
                   "6_clean_rows":counts["accepted"],"7_outliers_flagged":counts["outlier"],"8_monthly_rows":gold.count(),
                   "distinct_indicator_spellings_raw":raw.select(F.trim(F.get_json_object(F.col("payload").cast("string"),
                                                                                          "$.indicator")).alias("name"))
                   .agg(F.countDistinct("name")).first()[0],
                   "distinct_indicators_clean":counts["series"],"quarantined":sum(reasons.values()),
                   "audit_rows":audit.count(),"transport_replay_rows":transport})


def validate(raw, frames, metrics, snapshot):
    obs, bad, gold = [frames[k] for k in ("silver/observations","silver/quarantine","gold/monthly")]
    ids = obs.select(*IDENTITY).unionByName(bad.select(*IDENTITY))
    expected = raw.select(*IDENTITY).distinct()
    identity_delta = ids.exceptAll(expected).unionByName(expected.exceptAll(ids)).count()
    mismatch = ~finite(F.col("value")) | F.col("series_key").isNull() | F.col("period").isNull()
    month_invalid = ("n_used + n_outliers != n_obs OR n_not_evaluated > n_used OR "
                     "(n_used = 0 AND avg_value IS NOT NULL) OR (n_used > 0 AND avg_value IS NULL)")
    return [
        check("raw_identity_accounting",0,identity_delta),
        check("raw_rows",snapshot["count"],metrics["1_raw_rows"]),
        check("transport_payload_not_conflicting",0,bad.filter("transport_conflict").count()),
        check("observation_key_unique",0,obs.groupBy("series_key","period").count().filter("count > 1").count()),
        check("required_numeric_and_keys",0,obs.filter(mismatch).count()),
        check("monthly_key_unique",0,gold.groupBy("series_key","month").count().filter("count > 1").count()),
        check("monthly_counts_and_nulls",0,gold.filter(month_invalid).count()),
        check("outlier_partition",metrics["accepted"],sum(metrics[s] for s in ("normal","outlier","not_evaluated"))),
        check("input_output_snapshot_match",0,sum(
            df.filter(~F.col("snapshot_id").eqNullSafe(F.lit(snapshot["snapshot_id"]))).count()
            for df in frames.values())),
    ]


def run(spark, source, output, detector, optimized):
    started_at = datetime.now(timezone.utc).isoformat()
    source_manifest = json.loads((source/"manifest.json").read_text())
    if source_manifest["status"] != "complete":
        raise ValueError("Requires verified streaming capture")
    snapshot = source_manifest["snapshot"]
    raw = spark.read.parquet(str(source/"raw"))
    catalog = spark.createDataFrame(catalog_rows(), SCHEMA)
    tick = time.perf_counter()
    classified = classify(raw, catalog, snapshot["observation_cutoff"])
    if optimized:
        classified.persist(StorageLevel.MEMORY_AND_DISK)
    frames = datasets_for(classified, detector, snapshot["as_of"])
    try:
        write_plan(output, classified=classified, monthly=frames["gold/monthly"])
        timings = {}
        for name, frame in frames.items():
            start = time.perf_counter()
            frame.withColumn("snapshot_id", F.lit(snapshot["snapshot_id"])).write.parquet(str(output/name))
            timings[name] = time.perf_counter() - start
        published = {name:spark.read.parquet(str(output/name)) for name in frames}
        metrics = compute_metrics(published,raw,optimized)
        checks = validate(raw,published,metrics,snapshot)
        timings["processing"] = time.perf_counter() - tick
        snapshot = dict(snapshot, topic=source_manifest["topic"], accepted_offset_end=source_manifest["acknowledgments"][-1]["end_exclusive"])
        job_summary(spark,output,snapshot,"V2",f"exact equality; quarantine conflicts; {detector}",published,metrics,
                    checks,timings,[Path(__file__),ROOT/"experiments/quality.py",ROOT/"experiments/catalog_spark.py"],optimized)
        manifest = json.loads((output/"manifest.json").read_text())
        dump(output/"manifest.json",dict(manifest, started_at=started_at, run_id=output.name,
              catalog_size=len(catalog_rows()), event_log_dir=spark.conf.get("spark.eventLog.dir",None)))
    finally:
        if optimized:
            classified.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input",type=Path)
    parser.add_argument("output",type=Path)
    parser.add_argument("--detector",choices=["ratio","mad"],default="ratio")
    parser.add_argument("--unoptimized",action="store_true")
    args = parser.parse_args()
    output = args.output.resolve()
    if ROOT/".lab" not in output.parents:
        parser.error("Use an output directory under .lab")
    output.mkdir(parents=True,exist_ok=False)
    spark = SparkSession.builder.config("spark.sql.legacy.timeParserPolicy","CORRECTED").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark,args.input.resolve(),output,args.detector,not args.unoptimized)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
