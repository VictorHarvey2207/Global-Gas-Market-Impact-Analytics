"""Controlled M0/M1 fit and score on the frozen V0 monthly Parquet reference."""
import argparse
import json
import math
from datetime import date
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler,VectorAssembler
from pyspark.ml.regression import GBTRegressor,LinearRegression,RandomForestRegressor
from pyspark.sql import SparkSession,Window,functions as F

from experiments.baseline import ROOT, main_source
from experiments.m1 import BASELINE,MODELS,METRIC_SCHEMA,PRED_SCHEMA,change,metrics,predict,read_reference
from experiments.snapshots import dump


def legacy_inputs(spark,monthly,output):
    source=main_source("predict.py")
    features=source[source.index("# the series we use"):source.index("# split by time")]
    fitting=source[source.index("def fit("):source.index("# choose the best model")]
    (output/"m0-method.py.txt").write_text(features+"\n"+fitting,encoding="utf-8")
    env=dict(spark=spark,monthly=monthly,math=math,F=F,Window=Window,Pipeline=Pipeline,
             StandardScaler=StandardScaler,VectorAssembler=VectorAssembler,GBTRegressor=GBTRegressor,
             LinearRegression=LinearRegression,RandomForestRegressor=RandomForestRegressor)
    exec(compile(features+"\n"+fitting,"pinned-main/legacy_features_and_fit.py","exec"),env)
    return env


def run(spark,ref,source,out):
    m1=json.loads((source/"training_metadata.json").read_text())
    if m1["status"]!="complete":
        raise ValueError("M1 did not complete")
    as_of=date.fromisoformat(m1["as_of"])
    monthly, series, digest=read_reference(spark,ref,as_of)
    if digest!=m1["input_monthly_sha256"]:
        raise ValueError("Monthly inputs differ")
    monthly=monthly.filter(F.col("month")<F.lit(as_of.replace(day=1)))
    legacy=legacy_inputs(spark,monthly,out)
    labeled=legacy["labeled"].withColumn("target_month",F.add_months("month",1))
    t,v=(date.fromisoformat(d) for d in m1["boundaries"])
    train=labeled.filter(F.col("target_month")<=t)
    val=labeled.filter(F.col("target_month").between(F.add_months(F.lit(t),1),F.lit(v)))
    test=labeled.filter(F.col("target_month")>v)
    usable={s:[str(r.target_month) for r in frame.select("target_month").orderBy("target_month").collect()]
            for s,frame in [("train",train),("validation",val),("test",test)]}
    legacy_native=[str(r.target_month) for r in labeled.select("target_month").orderBy("target_month").collect()]
    t0,v0=int(len(legacy_native)*.7),int(len(legacy_native)*.85)
    native_segments=[legacy_native[:t0],legacy_native[t0:v0],legacy_native[v0:]]
    predictions, raw_val = [],{}
    if not all(usable.values()):
        raise ValueError("Controlled M0 does not have three usable splits")
    for split,evaluate,fit_data in (("validation",val,train),("test",test,train.unionByName(val))):
        for model in (BASELINE,*MODELS):
            fitted=legacy["fit"](model,fit_data) if model!=BASELINE else None
            ps=predict(evaluate,model,fitted,split,"m0-controlled")
            if split=="validation":
                raw_val[model]=metrics(ps,model,split,"M0_legacy_validation")
            predictions.extend(ps)
    champion=min(MODELS,key=lambda name:raw_val[name][2])
    m1_test=spark.read.parquet(str(source/"all_predictions")).filter("split = 'test'").collect()
    scopes={"M0_controlled":[r for r in predictions if r[1]=="test"],"M1_controlled":[tuple(r) for r in m1_test]}
    by_method = [set.intersection(*({r[0] for r in rows if r[5]==model} for model in (BASELINE,*MODELS)))
                 for rows in scopes.values()]
    test_months=set.union(*by_method)
    both=set.intersection(*by_method)
    gas=series["gas"]
    base_month={r[0]:r[6] for rows in scopes.values() for r in rows}
    common={m for m in both if change(gas.get(m),gas.get(base_month[m])) is not None}
    if not common:
        raise ValueError("Empty common test with observed gas base and actual")
    controlled=[]
    rescored=[]
    for scope, rows in scopes.items():
        for name in (BASELINE,*MODELS):
            filtered=[]
            for r in rows:
                if r[0] not in common or r[5]!=name:
                    continue
                ref_actual, ref_base=gas[r[0]],gas[r[6]]
                filtered.append((r[0],"test",ref_actual,ref_base,ref_base if name==BASELINE else r[4],
                                 name,r[6],scope))
            assert len(filtered)==len(common)
            controlled.append(metrics(filtered,name,"test",scope))
            rescored.extend(filtered)
    by_scope = {}
    for row in controlled:
        by_scope.setdefault(row[6],{})[row[0]]=row[2]
    improvement={scope:{model:(scores[BASELINE]-scores[model])/scores[BASELINE]*100 if scores[BASELINE]>0 else None
                        for model in MODELS} for scope,scores in by_scope.items()}
    spark.createDataFrame(controlled,METRIC_SCHEMA).coalesce(1).write.parquet(str(out/"metrics"))
    spark.createDataFrame(rescored,PRED_SCHEMA).coalesce(1).write.parquet(str(out/"predictions"))
    spark.createDataFrame(predictions,PRED_SCHEMA).coalesce(1).write.parquet(str(out/"m0_all_predictions"))
    covered=legacy["span"].agg(*[F.count(c).alias(c) for c in legacy["names"]]).first().asDict()
    dump(out/"metadata.json",dict(status="complete",input_monthly_sha256=digest,as_of=as_of,
         common_months=sorted(common),n_common=len(common),scheduled_test=m1["split_summary"]["test"]["scheduled"],
         missing_either_prediction=sorted(test_months-both),missing_observed_in_intersection=sorted(both-common),
         coverage_common=len(common)/m1["split_summary"]["test"]["scheduled"],
         boundaries=m1["boundaries"],m0_features=legacy["feats"],m0_coverage_after_fill=covered,
         m0_coverage_denominator=legacy["total_months"],m0_usable_targets=usable,
         m0_native_target_ranges=[dict(first=s[0],last=s[-1],n=len(s)) for s in native_segments],
         m0_control_champion=champion,m1_champion=m1["champion"],relative_rmse_percent=improvement,
         m0_limitations="legacy full-history post-fill coverage and filled gas used in fitting; test targets held out",
         point_in_time="unverified revised snapshot; no vintage"))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for arg in ("reference","m1","output"):
        p.add_argument(arg,type=Path)
    a=p.parse_args()
    if ROOT/".lab" not in a.output.resolve().parents:
        p.error("Use an output under .lab")
    a.output.mkdir(exist_ok=False,parents=True)
    spark=SparkSession.builder.appName("Controlled Henry Hub scoring").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run(spark,a.reference,a.m1,a.output)
    finally:
        spark.stop()


if __name__=="__main__":
    main()
