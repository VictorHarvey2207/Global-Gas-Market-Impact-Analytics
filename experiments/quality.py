"""Shared bounded Spark quality operations and output schemas."""
import contextlib
import hashlib
from datetime import datetime, timezone

from pyspark.sql import Window, functions as F

from experiments.baseline import IDENTITY, execution_config, storage
from experiments.snapshots import dump

KEY = ["source", "series_id", "indicator_key"]
CHECK_SCHEMA = "check string, status string, expected long, observed long, scope string, detail string"
QUALITY_SCHEMA = "metric string, scope string, count long, denominator long, unit string, status string"


def sum_if(condition):
    return F.count(F.when(condition, 1))


def finite(value):
    return value.isNotNull() & ~F.isnan(value) & (F.abs(value) < float("inf"))


def series_key(*columns):
    return F.to_json(F.struct(*columns), {"ignoreNullFields": "false"})


def median_array(column):
    half = f"cast(size({column}) / 2 as int)"
    return F.expr(f"""CASE WHEN size({column}) > 0 THEN
         (element_at(array_sort({column}), {half} + 1) +
          element_at(array_sort({column}), cast((size({column}) + 1) / 2 as int))) / 2D END""")


def flag_outliers(frame, detector):
    history = (Window.partitionBy("series_key").orderBy("obs_date", *IDENTITY)
               .rowsBetween(-5, -1))
    frame = (frame.withColumn("_history", F.collect_list("value").over(history))
             .withColumn("history_count", F.size("_history"))
             .withColumn("rolling_median", median_array("_history")))
    med, value = F.col("rolling_median"), F.col("value")
    ratio = F.abs(value) / F.abs(med)
    enough = F.col("history_count") >= 5
    reversal = (F.signum(value) == -F.signum(med)) & ratio.between(0.5, 2.0)
    # The WTI series can cross zero in valid market data. Nonzero scale checks still apply.
    reversal = reversal & ~F.col("series_id").rlike(r"^(PET\.RWTC\.|DCOILWTICO$|CL=F$)")
    scale = (ratio > 50) | ((ratio < .02) & (value != 0))
    ratio_reason = F.when(scale, "scale_ratio").when(reversal, "sign_reversal")
    if detector == "mad":
        frame = (frame.withColumn("_deviation", F.expr("transform(_history, x -> abs(x - rolling_median))"))
                 .withColumn("rolling_mad", median_array("_deviation")).drop("_deviation"))
        mad = F.col("rolling_mad")
        score = F.lit(.67448975) * F.abs(value - med) / mad
        # For constant history use the same conservative ratio rule, rather than flag all deviations.
        flagged = F.when(mad > 1e-9, F.when(score > 3.5, "modified_zscore")).otherwise(ratio_reason)
        eligible = enough & ((mad > 1e-9) | (F.abs(med) > 1e-9))
    else:
        frame = frame.withColumn("rolling_mad", F.lit(None).cast("double"))
        flagged = ratio_reason
        eligible = enough & (F.abs(med) > 1e-9)
    return (frame.withColumn("outlier_reason", F.when(~enough, "insufficient_history")
                             .when(~eligible, "zero_reference").otherwise(flagged))
            .withColumn("is_outlier", F.when(eligible, flagged.isNotNull()))
            .withColumn("outlier_status", F.when(~eligible, "not_evaluated")
                        .when(F.col("is_outlier"), "outlier").otherwise("normal"))
            .withColumn("outlier_method", F.lit(detector)).drop("_history"))


def monthly(observations, as_of):
    used = F.col("is_outlier").isNull() | ~F.col("is_outlier")
    value = F.when(used, F.col("value"))
    month = F.trunc("obs_date", "month")
    return (observations.groupBy("series_key", "source", "series_id", "measure", "indicator",
                                 month.alias("month"))
            .agg(F.max("unit").alias("unit"), F.max("native_frequency").alias("native_frequency"),
                 F.percentile_approx("value", .5).alias("median_value"),
                 F.min("value").alias("min_value"), F.max("value").alias("max_value"),
                 F.count("*").alias("n_obs"), F.avg(value).alias("avg_value"),
                 F.min(value).alias("min_inlier"), F.max(value).alias("max_inlier"),
                 sum_if(F.col("is_outlier")).alias("n_outliers"),
                 sum_if(F.col("is_outlier").isNull()).alias("n_not_evaluated"),
                 F.count(value).alias("n_used"), F.min("obs_date").alias("first_obs"),
                 F.max("obs_date").alias("last_obs"))
            .withColumn("aggregation_method", F.lit("mean_of_nonflagged_observations"))
            .withColumn("is_closed_month", F.add_months("month", 1) <= F.lit(as_of).cast("date")))


def job_summary(spark, output, snapshot, version, policy, datasets, metrics, checks, timings, code, optimized):
    status = "complete" if all(row[1] == "PASS" for row in checks) else "partial"
    quality = [(name, "all", value, None, "count", "observed") for name, value in metrics.items()]
    tables = {
        "gold/quality_summary": spark.createDataFrame(quality, QUALITY_SCHEMA),
        "gold/validation_results": spark.createDataFrame(checks, CHECK_SCHEMA),
    }
    inventory = {}
    for path, frame in datasets.items():
        inventory[path] = dict(storage(output / path), schema=frame.schema.jsonValue(),
                               rows={ "silver/observations": metrics["6_clean_rows"],
                                      "silver/quarantine": metrics["quarantined"],
                                      "silver/duplicate_audit": metrics["audit_rows"],
                                      "gold/monthly": metrics["8_monthly_rows"] }[path])
    for path, frame in tables.items():
        frame.coalesce(1).write.parquet(str(output / path))
    processing = [(p, timings.get(p), d["rows"], d["files"], d["bytes"]) for p,d in inventory.items()]
    spark.createDataFrame(processing, "dataset string, write_seconds double, rows long, files long, bytes long"
                          ).coalesce(1).write.parquet(str(output / "gold/processing_metrics"))
    dump(output / "manifest.json", dict(status=status, version=version, schema_version=version,
         snapshot=snapshot, policy=policy, catalog_version="spark-catalog-v1" if version == "V2" else "main",
         code_sha256={p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in code}, config=execution_config(spark),
         metrics=metrics, checks=list(map(dict_check, checks)), timings_seconds=timings, backend="local Parquet",
         as_of=snapshot["as_of"], optimized=optimized, completed_at=datetime.now(timezone.utc).isoformat(),
         datasets=inventory))
    if status != "complete":
        raise ValueError("Quality checks did not all pass. See manifest and validation_results.")


def dict_check(row):
    return dict(zip(("check", "status", "expected", "observed", "scope", "detail"), row))


def check(name, expected, observed, detail=""):
    return (name, "PASS" if observed == expected else "FAIL", int(expected), int(observed), "all", detail)


def write_plan(output, **frames):
    with (output / "plan.txt").open("w", encoding="utf-8") as handle, contextlib.redirect_stdout(handle):
        for name, frame in frames.items():
            print(name)
            frame.explain("formatted")
