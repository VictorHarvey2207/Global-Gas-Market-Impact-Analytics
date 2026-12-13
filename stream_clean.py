import os
from datetime import datetime, timezone

from pymongo import MongoClient, ReplaceOne
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from catalog import indicator_names

spark = (SparkSession.builder.appName("MarketDataStream")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


# read the messages from kafka
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "market-data")
       .option("startingOffsets", "earliest")
       .option("maxOffsetsPerTrigger", "200000")
       .option("failOnDataLoss", "false")
       .load())

# every message is json with only text fields
schema = StructType([
    StructField("source", StringType()),
    StructField("indicator", StringType()),
    StructField("series_id", StringType()),
    StructField("date", StringType()),
    StructField("value", StringType()),
    StructField("ingested_at", StringType()),
    StructField("unit", StringType()),
    StructField("description", StringType()),
])

# turn the json into columns
df = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d")).select("d.*")


# clean the source name (EIA, eia_api and eia should all be eia)
df = df.withColumn("source", F.regexp_replace(F.lower(F.trim("source")), "_api$", ""))

# make a key from the indicator name, so every spelling of a name gives the same key
df = df.withColumn("indicator_raw", F.trim(F.col("indicator")))
df = df.withColumn("indicator_key", F.regexp_replace(F.lower(F.regexp_replace(F.trim("indicator"), "&", "and")), "[^a-z0-9]", ""))

# use the official name for that key, or the text as it came if we do not know it
pairs = []
for key, name in indicator_names().items():
    pairs.append(F.lit(key))
    pairs.append(F.lit(name))
official_names = F.create_map(*pairs)
df = df.withColumn("indicator", F.coalesce(F.element_at(official_names, F.col("indicator_key")), F.col("indicator_raw")))


# the date comes in many formats, try them one by one
date_text = F.trim(F.col("date"))
formats = ["yyyy-MM-dd", "yyyy-MM-dd'T'HH:mm:ss'Z'", "MM/dd/yyyy", "yyyy/MM/dd", "dd-MMM-yyyy",
           "yyyyMMdd", "dd.MM.yyyy", "MMMM dd, yyyy", "yyyy-MM"]
parsed_dates = []
for f in formats:
    parsed_dates.append(F.to_date(date_text, f))
df = df.withColumn("obs_date", F.coalesce(*parsed_dates))

df = df.withColumn("ingested_ts", F.col("ingested_at").cast("timestamp"))

# turn the value into a number, remove , $ % and spaces first, text that is not a number becomes null
df = df.withColumn("value_num", F.expr("try_cast(regexp_replace(value, '[,$%\\\\s]', '') AS double)"))
v = F.col("value_num")
df = df.withColumn("value_num", F.when(F.isnan(v) | (F.abs(v) == float("inf")), None).otherwise(v))


# find the fake "no data" values, close to -999, -9999 or 999999 (duplicates can be off by 3%)
near_sentinel = F.lit(False)
for s in [-999.0, -9999.0, 999999.0]:
    near_sentinel = near_sentinel | (F.abs(F.col("value_num") - s) <= 0.035 * abs(s))

# a zero is also fake, except for volume
is_volume = F.col("indicator_key").endswith("volume")
is_zero = (F.col("value_num") == 0) & ~is_volume
sentinel = near_sentinel | is_zero

# say why a row is bad, rows that are fine stay null
df = df.withColumn("reject_reason",
                   F.when(F.col("obs_date").isNull(), "bad_date")
                   .when(F.col("value_num").isNull(), "missing_value")
                   .when(sentinel, "sentinel"))


# remove repeats of the same observation, the first one stays
# the daily job sends the last 400 days again, so we remember an observation for 500 days
valid = df.filter(F.col("reject_reason").isNull())
valid = valid.withWatermark("ingested_ts", "500 days")
clean = valid.dropDuplicatesWithinWatermark(["source", "series_id", "indicator_key", "obs_date"])


# save the clean rows to hdfs
clean_out = clean.select("source", "series_id", "indicator", "obs_date", F.col("value_num").alias("value"),
                         "unit", "description", "ingested_at")
clean_query = (clean_out.writeStream.format("parquet").outputMode("append")
               .option("path", "hdfs://namenode:9000/market-data/clean/clean")
               .option("checkpointLocation", "hdfs://namenode:9000/market-data/checkpoints/clean/clean")
               .trigger(processingTime="10 seconds").start())

# save the bad rows to hdfs, with the reason
bad = df.filter(F.col("reject_reason").isNotNull())
bad_out = bad.select("source", "series_id", "indicator_raw", "date", "value", "ingested_at", "reject_reason")
bad_query = (bad_out.writeStream.format("parquet").outputMode("append")
             .option("path", "hdfs://namenode:9000/market-data/clean/quarantine")
             .option("checkpointLocation", "hdfs://namenode:9000/market-data/checkpoints/clean/quarantine")
             .trigger(processingTime="10 seconds").start())


# the median value of each series for each month, the median ignores a stray huge value
month = F.date_trunc("month", "obs_date").cast("date").alias("month")
monthly = clean.groupBy("source", "series_id", "indicator", month).agg(
    F.percentile_approx("value_num", 0.5).alias("median_value"),
    F.min("value_num").alias("min_value"),
    F.max("value_num").alias("max_value"),
    F.count("*").alias("n_obs"))


# for every batch of months, save them in mongo (saving the same month twice just overwrites it)
def write_monthly(batch_df, batch_id):
    batch_df = batch_df.select("source", "series_id", "indicator", F.col("month").cast("string").alias("month"),
                               "median_value", "min_value", "max_value", "n_obs")
    rows = batch_df.collect()
    if len(rows) == 0:
        return

    operations = []
    for r in rows:
        doc = r.asDict()
        doc["updated_at"] = datetime.now(timezone.utc)
        key = str(r["source"]) + "|" + str(r["series_id"]) + "|" + str(r["indicator"]) + "|" + str(r["month"])
        operations.append(ReplaceOne({"_id": key}, doc, upsert=True))

    client = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"))
    client["market"]["monthly"].bulk_write(operations, ordered=False)
    client.close()
    print("batch", batch_id, "saved", len(operations), "months", flush=True)


monthly_query = (monthly.writeStream.outputMode("update").foreachBatch(write_monthly)
                 .option("checkpointLocation", "hdfs://namenode:9000/market-data/checkpoints/clean/monthly")
                 .trigger(processingTime="10 seconds").start())

# keep running
spark.streams.awaitAnyTermination()