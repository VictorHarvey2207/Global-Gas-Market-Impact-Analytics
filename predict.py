import math
import os
from datetime import date

from pymongo import MongoClient
from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("GasPricePrediction").config("spark.sql.shuffle.partitions", "4").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


# read the monthly table from mongo
client = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"))
docs = list(client["market"]["monthly"].find({}, {"_id": 0, "source": 1, "series_id": 1, "indicator": 1,
                                                  "month": 1, "median_value": 1}))
client.close()

if len(docs) == 0:
    raise ValueError("no monthly data in mongo yet, run stream_clean.py first")

rows = []
for d in docs:
    rows.append((d["source"], d["series_id"], d["indicator"], date.fromisoformat(d["month"]), d["median_value"]))

monthly = spark.createDataFrame(rows, "source string, series_id string, indicator string, month date, median_value double")


# the series we use, with their short name and how to measure change (pct = percent, diff = difference)
series = {
    "NG.RNGWHHD.D": ("gas", "pct"),
    "PET.RWTC.D": ("wti", "pct"),
    "PET.RBRTE.D": ("brent", "pct"),
    "DFF": ("fed_funds", "diff"),
    "DGS10": ("yield_10y", "diff"),
    "T10YIE": ("breakeven_10y", "diff"),
    "UNRATE": ("unemployment", "diff"),
    "CPIAUCSL": ("cpi", "pct"),
    "S&P 500": ("sp500", "pct"),
}

mapping_rows = []
names = []
kinds = {}
for key in series:
    mapping_rows.append((key, series[key][0]))
    names.append(series[key][0])
    kinds[series[key][0]] = series[key][1]
mapping = spark.createDataFrame(mapping_rows, ["key", "name"])

# yahoo series share a ticker, so for them the key is the indicator name
monthly = monthly.withColumn("key", F.when(F.col("source") == "yfinance", F.col("indicator")).otherwise(F.col("series_id")))

# one row per month, one column per series
wide = monthly.join(F.broadcast(mapping), "key").groupBy("month").pivot("name", names).agg(F.avg("median_value"))

if "gas" not in wide.columns or wide.filter(F.col("gas").isNotNull()).count() == 0:
    raise ValueError("no Henry Hub gas series in the monthly table")

# make a row for every month so a lag always means n months ago
first_month, last_month = wide.agg(F.min("month"), F.max("month")).first()
all_months = spark.range(1).select(F.explode(F.sequence(F.lit(first_month), F.lit(last_month), F.expr("interval 1 month"))).alias("month"))
wide = all_months.join(wide, "month", "left")

# fill the gaps with the last known value
cols = []
for c in names:
    if c in wide.columns:
        cols.append(c)

fill_window = Window.orderBy("month").rowsBetween(Window.unboundedPreceding, 0)
for c in cols:
    wide = wide.withColumn(c, F.last(c, ignorenulls=True).over(fill_window))

# drop series that start late, they would throw away most of the history
first_gas_month = wide.filter(F.col("gas").isNotNull()).agg(F.min("month")).first()[0]
span = wide.filter(F.col("month") >= F.lit(first_gas_month))
total_months = span.count()

keep = []
for c in cols:
    coverage = span.filter(F.col(c).isNotNull()).count() / total_months
    if coverage >= 0.7 or c == "gas":
        keep.append(c)
    else:
        print("dropping", c, "it only covers", round(coverage * 100), "% of the gas history")

wide = span.select("month", *keep)


# build the features
w = Window.orderBy("month")
df = wide
feats = []

for c in keep:
    # change over 1 and 3 months
    for n in (1, 3):
        name = c + "_chg" + str(n)
        lagged = F.lag(c, n).over(w)
        if kinds[c] == "pct":
            df = df.withColumn(name, F.col(c) / lagged - 1)
        else:
            df = df.withColumn(name, F.col(c) - lagged)
        feats.append(name)

    # the value itself
    df = df.withColumn(c + "_level", F.col(c))
    feats.append(c + "_level")

# gas momentum
df = df.withColumn("gas_chg1_lag1", F.lag("gas_chg1", 1).over(w))
df = df.withColumn("gas_chg1_lag2", F.lag("gas_chg1", 2).over(w))

# gas compared to its 12 month average
df = df.withColumn("gas_vs_ma12", F.col("gas") / F.avg("gas").over(w.rowsBetween(-11, 0)) - 1)

# month of the year as a circle
df = df.withColumn("month_sin", F.sin(2 * math.pi * F.month("month") / 12))
df = df.withColumn("month_cos", F.cos(2 * math.pi * F.month("month") / 12))

feats = feats + ["gas_chg1_lag1", "gas_chg1_lag2", "gas_vs_ma12", "month_sin", "month_cos"]

# what we want to predict: how much gas changes next month
df = df.withColumn("gas_next", F.lead("gas", 1).over(w))
df = df.withColumn("target_ret", F.col("gas_next") / F.col("gas") - 1)


# keep only the months where every feature and the target exist
complete = F.lit(True)
for c in feats:
    complete = complete & F.col(c).isNotNull() & ~F.isnan(c)

df = df.cache()
labeled = df.filter(complete & F.col("target_ret").isNotNull())
n = labeled.count()
if n < 30:
    raise ValueError("not enough months to train")

# split by time, 70% train, 15% validation, 15% test
ranked = labeled.withColumn("rn", F.row_number().over(Window.orderBy("month"))).cache()
cut1 = int(n * 0.70)
cut2 = int(n * 0.85)

train = ranked.filter(F.col("rn") <= cut1)
val = ranked.filter((F.col("rn") > cut1) & (F.col("rn") <= cut2))
test = ranked.filter(F.col("rn") > cut2)
train_val = ranked.filter(F.col("rn") <= cut2)

print(n, "usable months: train", cut1, "validation", cut2 - cut1, "test", n - cut2)


def fit(name, data):
    # pick the model
    if name == "linear":
        model = LinearRegression(regParam=0.1, elasticNetParam=0.5)
        scale = True
    elif name == "random_forest":
        model = RandomForestRegressor(numTrees=100, maxDepth=4, seed=42)
        scale = False
    else:
        model = GBTRegressor(maxIter=60, maxDepth=3, stepSize=0.05, seed=42)
        scale = False

    model = model.setLabelCol("target_ret").setFeaturesCol("features").setPredictionCol("pred_ret")

    # put the features into one vector, the linear model also needs them scaled
    if scale:
        stages = [VectorAssembler(inputCols=feats, outputCol="raw"),
                  StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True),
                  model]
    else:
        stages = [VectorAssembler(inputCols=feats, outputCol="features"), model]

    return Pipeline(stages=stages).fit(data)


def score(pred, model_name, split_name, is_baseline=False):
    # the baseline always says the price stays the same
    if is_baseline:
        pred = pred.withColumn("pred_ret", F.lit(0.0))

    pred = pred.withColumn("pred_price", F.col("gas") * (1 + F.col("pred_ret")))
    error = F.col("pred_price") - F.col("gas_next")

    # how often the model gets up or down right
    if is_baseline:
        direction = F.lit(None).cast("double")
    else:
        direction = F.avg(F.when(F.signum("pred_ret") == F.signum("target_ret"), 1.0).otherwise(0.0))

    row = pred.agg(F.sqrt(F.avg(error * error)), F.avg(F.abs(error)), direction, F.count("*")).first()

    accuracy = None
    if row[2] is not None:
        accuracy = float(row[2])
    return (model_name, split_name, float(row[0]), float(row[1]), accuracy, int(row[3]))


# choose the best model on the validation months
model_names = ["linear", "random_forest", "gradient_boosting"]
val_scores = {}
for name in model_names:
    model = fit(name, train)
    val_scores[name] = score(model.transform(val), name, "validation")

best = model_names[0]
for name in model_names:
    if val_scores[name][2] < val_scores[best][2]:
        best = name
print("best model on validation:", best)

# score every model on the test months, after training on train + validation
metrics = [score(val, "baseline_no_change", "validation", True),
           score(test, "baseline_no_change", "test", True)]
for name in model_names:
    metrics.append(val_scores[name])

refit = {}
for name in model_names:
    refit[name] = fit(name, train_val)
    metrics.append(score(refit[name].transform(test), name, "test"))

# predictions of the best model, for the charts
val_pred = fit(best, train).transform(val).withColumn("split", F.lit("validation"))
test_pred = refit[best].transform(test).withColumn("split", F.lit("test"))
both = val_pred.unionByName(test_pred).withColumn("pred_price", F.col("gas") * (1 + F.col("pred_ret")))
predictions = both.select(F.add_months("month", 1).alias("target_month"), "split",
                          F.col("gas_next").alias("actual"), F.col("gas").alias("baseline"),
                          F.col("pred_price").alias("predicted"), F.lit(best).alias("model"))
predictions = predictions.orderBy("target_month")

# train the best model on every month and forecast the month after the latest data
final = fit(best, ranked)
latest = df.filter(complete).orderBy(F.desc("month")).limit(1)
latest = final.transform(latest).withColumn("pred_price", F.col("gas") * (1 + F.col("pred_ret")))
forecast = latest.select(F.add_months("month", 1).alias("forecast_month"),
                         F.col("month").alias("based_on_month"),
                         F.col("gas").alias("last_price"),
                         F.col("pred_ret").alias("predicted_change"),
                         F.col("pred_price").alias("predicted_price"),
                         F.lit(best).alias("model"),
                         F.lit(n).alias("training_months"))

metrics_df = spark.createDataFrame(metrics, "model string, split string, rmse double, mae double, directional_accuracy double, n long")

# which features the best model uses most
last_stage = final.stages[-1]
if hasattr(last_stage, "coefficients"):
    values = abs(last_stage.coefficients.toArray())
else:
    values = last_stage.featureImportances.toArray()
total = float(sum(values))
if total == 0:
    total = 1.0

importance_rows = []
for i in range(len(feats)):
    importance_rows.append((feats[i], float(values[i]) / total))
importance = spark.createDataFrame(importance_rows, "feature string, importance double").orderBy(F.desc("importance"))


# save everything to hdfs
predictions.coalesce(1).write.mode("overwrite").parquet("hdfs://namenode:9000/market-data/clean/ml/predictions")
metrics_df.coalesce(1).write.mode("overwrite").parquet("hdfs://namenode:9000/market-data/clean/ml/metrics")
importance.coalesce(1).write.mode("overwrite").parquet("hdfs://namenode:9000/market-data/clean/ml/importance")
forecast.coalesce(1).write.mode("overwrite").parquet("hdfs://namenode:9000/market-data/clean/ml/forecast")

metrics_df.orderBy("split", "rmse").show(truncate=False)
forecast.show(truncate=False)

spark.stop()