"""M1: forecast the next observed monthly Henry Hub median using Spark MLlib."""
import argparse
import json
import math
import time
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession

from experiments.baseline import BASE, ROOT, execution_config
from experiments.snapshots import dump, fingerprint
from ingestion.catalog import indicator_key

BASELINE = "baseline_no_change"
MODELS = ("linear","random_forest","gradient_boosting")
SERIES = {
    ("eia","NG.RNGWHHD.D","value"):("gas","pct"),
    ("eia","PET.RWTC.D","value"):("wti","pct"),
    ("eia","PET.RBRTE.D","value"):("brent","pct"),
    ("fred","DFF","value"):("fed_funds","diff"),
    ("fred","DGS10","value"):("yield_10y","diff"),
    ("fred","T10YIE","value"):("breakeven_10y","diff"),
    ("fred","UNRATE","value"):("unemployment","diff"),
    ("fred","CPIAUCSL","value"):("cpi","pct"),
    ("yfinance","^GSPC","Close"):("sp500","pct"),
}
EPS = 1e-9
PRED_SCHEMA = ("target_month date,split string,actual double,baseline double,predicted double,"
               "model string,based_on_month date,run_id string")
METRIC_SCHEMA = ("model string,split string,rmse double,mae double,directional_accuracy double,n long,"
                 "evaluation_scope string,unit string")
FC_SCHEMA = ("forecast_month date,based_on_month date,last_price double,predicted_change double,"
             "predicted_price double,model string,training_months long,as_of date,status string,unit string,run_id string")
IMP_SCHEMA = "feature string,importance double,model string,method string"


def add_month(month):
    return date(month.year + (month.month == 12), month.month % 12 + 1, 1)


def calendar(start, end):
    result = []
    while start <= end:
        result.append(start)
        start = add_month(start)
    return result


def number(value):
    return value if value is not None and math.isfinite(value) else None


def change(current, past, kind="pct"):
    if number(current) is None or number(past) is None:
        return None
    if kind == "diff":
        return number(current-past)
    if abs(past) <= EPS:
        return None
    return number(current/past-1)


def read_reference(spark, input_path, as_of):
    monthly = spark.read.parquet(str(input_path))
    cols = ["source","series_id","indicator","month","median_value"]
    month_rows = monthly.select(*cols).collect()
    digest = fingerprint(json.dumps(r.asDict(),sort_keys=True,default=str,separators=(",",":"))
                         for r in sorted(month_rows,key=lambda r:tuple(str(r[c]) for c in cols[:4])))
    series = {v[0]:{} for v in SERIES.values()}
    closed = as_of.replace(day=1)
    seen = set()
    for r in month_rows:
        if r.month is None or r.month >= closed:
            continue
        if r.month.day != 1:
            raise ValueError(f"Invalid monthly key {r.month}")
        measure = "value"
        if r.source == "yfinance":
            measure = "Close" if r.indicator and indicator_key(r.indicator) == "sandp500" else None
        pair = SERIES.get((r.source,r.series_id,measure))
        if pair is None:
            continue
        name,_ = pair
        if (name,r.month) in seen:
            raise ValueError(f"Multiple monthly rows for {name} {r.month}")
        seen.add((name,r.month))
        series[name][r.month] = number(r.median_value)
    return monthly, series, digest


def split_for(target, boundaries):
    if target <= boundaries[0]:
        return "train"
    if target <= boundaries[1]:
        return "validation"
    return "test"


def prepare(series, as_of, coverage_limit=.7, gap=1, macro_lag=1):
    gas = series["gas"]
    first = min((m for m,v in gas.items() if number(v) is not None), default=None)
    last = date.fromordinal(as_of.replace(day=1).toordinal()-1).replace(day=1)
    months = calendar(first,last) if first else []
    if len(months)<4:
        return None, "no_closed_gas_history"
    targets = months[1:]
    cuts = (int(len(targets)*.7),int(len(targets)*.85))
    if not (0<cuts[0]<cuts[1]<len(targets)):
        return None, "insufficient_calendar_splits"
    bounds = (targets[cuts[0]-1],targets[cuts[1]-1])
    coverage, fill, kept, imputation = {}, {}, [], []
    backward = {"cpi":macro_lag,"unemployment":macro_lag}
    for name, origin in series.items():
        observed = [number(origin.get(m)) for m in months]
        lag = backward.get(name,0)
        available = [observed[i-lag] if i>=lag else None for i in range(len(months))]
        train_n = cuts[0]
        n_observed = sum(v is not None for v in observed[:train_n])
        eligible = name=="gas" or n_observed/train_n >= coverage_limit
        policy_gap = 0 if name=="gas" else gap
        values, last_value, last_idx = [],None,None
        records = []
        for i,val in enumerate(available):
            if val is not None:
                last_value,last_idx=val,i
            elif last_idx is not None and i-last_idx<=policy_gap:
                val=last_value
                records.append(dict(series=name,month=months[i],age_months=i-last_idx,
                                    observed_month=months[last_idx-lag]))
            values.append(val)
        fill[name]=values
        coverage[name] = dict(kept=eligible,reason="mandatory_target" if name=="gas" else
                              "coverage_met" if eligible else "below_train_coverage",
                              train_months=train_n,train_observed=n_observed,train_missing=train_n-n_observed,
                              observed_coverage=n_observed/train_n,publication_lag_months=lag,
                              observed_entire_calendar=sum(v is not None for v in observed),
                              train_available_before_fill=sum(v is not None for v in available[:train_n]),
                              train_available_after_fill=sum(v is not None for v in values[:train_n]),
                              imputed_train=sum(r["month"]<=months[train_n-1] for r in records),
                              imputed_all=len(records),max_gap=policy_gap)
        if eligible:
            kept.append(name)
            imputation.extend(records)
    kinds = dict(SERIES.values())
    features = [f"{name}_{part}" for name in kept for part in ("chg1","chg3","level")]
    features += ["gas_chg1_lag1","gas_chg1_lag2","gas_vs_ma12","month_sin","month_cos"]
    gas_obs = fill["gas"]
    rows, scoring = [], []
    for i,month in enumerate(months):
        vector = []
        for k in kept:
            values=fill[k]
            vector.extend([change(values[i],values[i-lag],kinds[k]) if i>=lag else None for lag in (1,3)])
            vector.append(values[i])
        vector.extend([change(gas_obs[i-lag],gas_obs[i-lag-1]) if i>lag else None for lag in (1,2)])
        recent = [v for v in gas_obs[max(0,i-11):i+1] if v is not None]
        vector.extend([change(gas_obs[i],sum(recent)/len(recent)) if recent else None,
                       math.sin(2*math.pi*month.month/12),math.cos(2*math.pi*month.month/12)])
        actual = gas_obs[i+1] if i+1<len(months) else None
        base=gas_obs[i]
        ret=change(actual,base)
        target=add_month(month)
        complete = all(v is not None for v in vector)
        if complete and base is not None and abs(base)>EPS:
            scoring.append((month,target,base,actual,ret,vector))
        if i+1<len(months):
            reason = ("invalid_base" if base is None or abs(base)<=EPS else
                      "missing_actual" if actual is None else "invalid_return" if ret is None else
                      "missing_feature" if not complete else "usable")
            rows.append(dict(month=month,target=target,split=split_for(target,bounds),reason=reason,
                             value=(month,target,base,actual,ret,vector)))
    groups={}
    for split in ("train","validation","test"):
        sequence=[row for row in rows if row["split"]==split]
        usable=[row for row in sequence if row["reason"]=="usable"]
        groups[split]=dict(first_target=sequence[0]["target"],last_target=sequence[-1]["target"],
                           scheduled=len(sequence),n=len(usable),
                           first_used=usable[0]["target"] if usable else None,
                           last_used=usable[-1]["target"] if usable else None,
                           excluded={r:sum(row["reason"]==r for row in sequence) for r in
                                     ("invalid_base","missing_actual","invalid_return","missing_feature")})
    return dict(months=months,features=features,coverage=coverage,imputation=imputation,rows=rows,
                split_summary=groups,boundaries=bounds,scoring=scoring),None


def fit_model(name, frame, features):
    if name=="linear":
        reg=LinearRegression(regParam=.1,elasticNetParam=.5)
        stages=[VectorAssembler(inputCols=features,outputCol="raw"),
                StandardScaler(inputCol="raw",outputCol="features",withMean=True,withStd=True)]
    elif name=="random_forest":
        reg=RandomForestRegressor(numTrees=100,maxDepth=4,seed=42)
        stages=[VectorAssembler(inputCols=features,outputCol="features")]
    else:
        reg=GBTRegressor(maxIter=60,maxDepth=3,stepSize=.05,seed=42)
        stages=[VectorAssembler(inputCols=features,outputCol="features")]
    return Pipeline(stages=stages+[reg.setLabelCol("target_ret").setPredictionCol("pred_ret")]).fit(frame)


def metrics(rows, name, split, scope):
    pairs=[(r[4]-r[2], math.copysign(1,r[4]-r[3]) if r[4]!=r[3] else 0,
            math.copysign(1,r[2]-r[3]) if r[2]!=r[3] else 0) for r in rows]
    n=len(pairs)
    return (name,split,math.sqrt(sum(e*e for e,_,_ in pairs)/n) if n else None,
            sum(abs(e) for e,_,_ in pairs)/n if n else None,
            sum(p==q for _,p,q in pairs)/n if n and name!=BASELINE else None,
            n,scope,"USD/MMBtu")


def frame_for(spark,rows,features):
    schema="month date,target_month date,gas double,gas_next double,target_ret double"
    schema+="".join(f",`{f}` double" for f in features)
    return spark.createDataFrame([(*row[:5],*row[5]) for row in rows],schema)


def predict(frame,name,model,split,run_id):
    if name==BASELINE:
        rows=frame.select("target_month","gas_next","gas","month").collect()
        predicted=[(r.target_month,split,r.gas_next,r.gas,r.gas,name,r.month,run_id) for r in rows]
    else:
        rows=model.transform(frame).select("target_month","gas_next","gas","pred_ret","month").collect()
        predicted=[(r.target_month,split,r.gas_next,r.gas,r.gas*(1+r.pred_ret),name,r.month,run_id) for r in rows]
    if not all(number(r[4]) is not None for r in predicted):
        raise ValueError(f"{name} produced a nonfinite price")
    return predicted


def train(spark, prep, as_of, run_id):
    pred, scores, importance, fits = [],[],[],[]
    forecast=[(None,None,None,None,None,None,0,as_of,"insufficient_usable_months","USD/MMBtu",run_id)]
    if prep is None or sum(s["n"] for s in prep["split_summary"].values())<30 or any(
            s["n"]==0 for s in prep["split_summary"].values()):
        return dict(status="skipped",reason="insufficient_usable_months",fits=fits),pred,scores,forecast,importance
    feats=prep["features"]
    usable=[r for r in prep["rows"] if r["reason"]=="usable"]
    groups={s:frame_for(spark,[r["value"] for r in usable if r["split"]==s],feats)
            for s in ("train","validation","test")}
    def fit(name,frame,stage):
        model=fit_model(name,frame,feats)
        fits.append(dict(model=name,stage=stage))
        return model
    for split in ("validation","test"):
        fit_data=groups["train"] if split=="validation" else groups["train"].unionByName(groups["validation"])
        for name in (BASELINE,*MODELS):
            model=fit(name,fit_data,split) if name!=BASELINE else None
            values=predict(groups[split],name,model,split,run_id)
            scores.append(metrics(values,name,split,"M1_native"))
            pred.extend(values)
        if split=="validation":
            # Iteration order gives the no-change method priority on exact ties.
            champion=min(scores,key=lambda score:score[2])[0]
    future=prep["scoring"][-1] if prep["scoring"] else None
    if future is None:
        forecast=[(None,None,None,None,None,champion,len(usable),as_of,"no_forecast_features","USD/MMBtu",run_id)]
    else:
        if champion==BASELINE:
            predicted=future[2]
        else:
            final=fit(champion,frame_for(spark,[r["value"] for r in usable],feats),"forecast")
            predicted=predict(frame_for(spark,[future],feats),champion,final,"inference",run_id)[0][4]
            model=final.stages[-1]
            weights=abs(model.coefficients.toArray()) if champion=="linear" else model.featureImportances.toArray()
            total=float(sum(weights)) or 1
            method="absolute_scaled_coefficients" if champion=="linear" else "split_gain"
            importance=[(f,float(w)/total,champion,method) for f,w in zip(feats,weights)]
        month,target,base= future[:3]
        forecast=[(target,month,base,predicted/base-1,predicted,champion,len(usable),as_of,
                   "forecast" if target==as_of.replace(day=1) else "stale_historical","USD/MMBtu",run_id)]
    return dict(status="complete",champion=champion,fits=fits,
                importance_status="N/A for baseline" if champion==BASELINE else "model-specific"),pred,scores,forecast,importance


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("monthly",type=Path)
    p.add_argument("output",type=Path)
    p.add_argument("--as-of",type=date.fromisoformat,required=True)
    p.add_argument("--coverage",type=float,default=.7)
    p.add_argument("--gap",type=int,default=1)
    p.add_argument("--macro-lag",type=int,default=1)
    args=p.parse_args()
    out=args.output.resolve()
    if ROOT/".lab" not in out.parents or not 0<=args.coverage<=1 or min(args.gap,args.macro_lag)<0:
        p.error("Use an output under .lab, coverage in [0,1] and nonnegative lags")
    out.mkdir(parents=True,exist_ok=False)
    spark=SparkSession.builder.appName("M1 Henry Hub median").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    tick=time.perf_counter()
    started=datetime.now(timezone.utc).isoformat()
    try:
        _,series,sha=read_reference(spark,args.monthly,args.as_of)
        prep,error=prepare(series,args.as_of,args.coverage,args.gap,args.macro_lag)
        meta,pred,score,forecast,importance=train(spark,prep,args.as_of,out.name)
        if error:
            meta["reason"]=error
        tables={"predictions":([r for r in pred if r[5]==meta.get("champion")],PRED_SCHEMA),
                "all_predictions":(pred,PRED_SCHEMA),"metrics":(score,METRIC_SCHEMA),
                "forecast":(forecast,FC_SCHEMA),"importance":(importance,IMP_SCHEMA)}
        for name,(rows,schema) in tables.items():
            spark.createDataFrame(rows,schema).coalesce(1).write.parquet(str(out/name))
        properties=({k:prep[k] for k in ("coverage","imputation","features","split_summary","boundaries")} if prep else {})
        dump(out/"training_metadata.json",dict(meta, **properties, run_id=out.name, version="M1",
             input_monthly_sha256=sha, main_sha=BASE, source=str(args.monthly), as_of=args.as_of,
             anchor="closed calendar month; cutoff month excluded; missing features may make forecast stale",
             coverage_threshold=args.coverage, predictor_gap=args.gap, macro_lag=args.macro_lag,
             config=execution_config(spark),seed=42,
             limitations=["monthly medians from one revised snapshot, no vintage data","macro publication lag assumed"],
             started_at=started, runtime_seconds=time.perf_counter()-tick))
    finally:
        spark.stop()


if __name__=="__main__":
    main()
