"""Measure fixture recovery and outlier errors against labels hidden from the cleaner."""
import argparse
import json
import time
from pathlib import Path

from pyspark.sql import SparkSession

from experiments.quality import flag_outliers
from experiments.snapshots import dump

KEEP = {"valid","recoverable","clock_advance","expired_key"}


def score_flags(rows, truth, method):
    eligible = {r.offset:r for r in rows if r.outlier_status != "not_evaluated"
                and truth[r.offset]["kind"] in KEEP | {"outlier"}}
    positive_all = {i for i,label in truth.items() if label["kind"] == "outlier"}
    positive = positive_all & eligible.keys()
    flagged = {i for i,row in eligible.items() if row.is_outlier}
    tp, fp, fn = len(flagged & positive), len(flagged - positive), len(positive - flagged)
    return dict(algorithm=method, eligible=len(eligible), positives=len(positive), tp=tp, fp=fp, fn=fn,
                false_flags=sorted(flagged-positive), missed=sorted(positive-flagged),
                precision=rate(tp,tp+fp), recall=rate(tp,tp+fn), f1=rate(2*tp,2*tp+fp+fn),
                false_flag_rate=rate(fp,len(eligible)-len(positive)), e2e_recall=rate(tp,len(positive_all)))


def rate(num, den):
    return None if not den else num / den


def evaluate(spark, path, truth):
    observations = spark.read.parquet(str(path/"silver/observations"))
    rows = {r.offset:r for r in observations.collect()}
    audit = spark.read.parquet(str(path/"silver/duplicate_audit"))
    outcomes = {r.offset:r.audit_type for r in audit.select("offset","audit_type").collect()}
    quarantine = spark.read.parquet(str(path/"silver/quarantine"))
    fixture = json.loads((path/"manifest.json").read_text())
    recovered, recoverable, false_rejection, keep = [], [], [], []
    for offset, ref in truth.items():
        row, original = rows.get(offset), ref["original"]
        kind = ref["kind"]
        if kind in KEEP:
            keep.append(offset)
            # The expired-key row is a valid re-acceptance on V1 and a true redundant report on V2.
            if row is None and outcomes.get(offset) != "exact_duplicate":
                false_rejection.append(offset)
        if kind == "recoverable":
            recoverable.append(offset)
            if (row is not None and str(row.obs_date) == original["date"] and row.source == original["source"]
                and row.series_id == original["series_id"] and row.indicator == original["indicator"]
                and abs(row.value - float(original["value"])) <= 0.00500001):
                recovered.append(offset)
    # The input contains a single deliberate, independently labeled conflicting group.
    exact = [i for i,t in truth.items() if t["kind"] == "exact_duplicate"]
    conflicts = [i for i,t in truth.items() if t["kind"] == "conflicting_duplicate"]
    duplicates = sum(outcomes.get(i) == "exact_duplicate" for i in exact)
    observed_conflicts = sum(outcomes.get(i) == "conflicting_duplicate" for i in conflicts)
    report = dict(version=fixture["version"], recovery=dict(n=len(recovered),denominator=len(recoverable),
                         rate=rate(len(recovered),len(recoverable)), misses=sorted(set(recoverable)-set(recovered))),
                  false_rejection=dict(n=len(false_rejection),denominator=len(keep),rate=rate(len(false_rejection),len(keep)),
                                       offsets=false_rejection),
                  exact_duplicate=dict(n=duplicates,denominator=len(exact),rate=rate(duplicates,len(exact))),
                  conflicting_group=dict(n=observed_conflicts,denominator=len(conflicts),
                                         rate=rate(observed_conflicts,len(conflicts))),
                  dispositions_by_kind={}, outliers=score_flags(rows.values(),truth,fixture["policy"]))
    rejected = {r.offset:r.reject_reason for r in quarantine.select("offset","reject_reason").collect()}
    for i,label in truth.items():
        category = label["kind"]
        result = rows[i].outlier_status if i in rows else outcomes.get(i,rejected.get(i,"missing"))
        cell = report["dispositions_by_kind"].setdefault(category,{})
        cell[result] = cell.get(result,0)+1
    return report, observations


def metrics_table(spark, stats, output):
    rows = []
    for report in stats:
        for key in ["recovery","false_rejection","exact_duplicate","conflicting_group"]:
            value = report[key]
            rows.append((report["version"],key,value["n"],value["denominator"],value["rate"]))
        out = report["outliers"]
        for key, num, den in (
            ("precision",out["tp"],out["tp"]+out["fp"]),("recall",out["tp"],out["tp"]+out["fn"]),
            ("f1",2*out["tp"],2*out["tp"]+out["fp"]+out["fn"]),
            ("false_flag_rate",out["fp"],out["eligible"]-out["positives"]),
        ):
            rows.append((report["version"],key,num,den,rate(num,den)))
    spark.createDataFrame(rows, "version string, metric string, numerator long, denominator long, value double"
                          ).coalesce(1).write.parquet(str(output/"cleaning_evaluation"))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for field in ("truth","v1","v2","output"):
        p.add_argument(field,type=Path)
    a = p.parse_args()
    a.output.mkdir(exist_ok=False,parents=True)
    truth = {r["ordinal"]:r for r in json.loads(a.truth.read_text())}
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        first, _ = evaluate(spark,a.v1,truth)
        second, obs = evaluate(spark,a.v2,truth)
        compare = []
        for method in ("ratio","mad"):
            start = time.perf_counter()
            result = flag_outliers(obs,method).select("offset","outlier_status","is_outlier").collect()
            elapsed = time.perf_counter()-start
            compare.append(dict(score_flags(result,truth,method),seconds=elapsed,input_rows=len(result)))
        dump(a.output/"evaluation.json",dict(provenance="labeled synthetic fixture",
             recovery_tolerance=.00500001,eligible="accepted + labeled + evaluated",
             versions=[first,second],outlier_ab=compare))
        metrics_table(spark,[first,second],a.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
