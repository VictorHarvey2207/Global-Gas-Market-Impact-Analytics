import os
from datetime import datetime, timezone

from pymongo import MongoClient, ReplaceOne
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

spark = (SparkSession.builder.appName("LiveNews")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


# read the messages from kafka
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "live-news")
       .option("startingOffsets", "earliest")
       .option("failOnDataLoss", "false")
       .load())

# every message is json with only text fields
schema = StructType([
    StructField("source", StringType()),
    StructField("item_id", StringType()),
    StructField("published", StringType()),
    StructField("domain", StringType()),
    StructField("url", StringType()),
    StructField("title", StringType()),
    StructField("themes", StringType()),
    StructField("tone", StringType()),
    StructField("ingested_at", StringType()),
])

# turn the json into columns, keep the kafka position so a bad message can be told apart
items = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"), "partition", "offset")
items = items.select("d.*", "partition", "offset")

# the publish time as a real timestamp, text that is not a time becomes null
items = items.withColumn("ts", F.col("published").cast("timestamp"))

# the tone as a number, text that is not a number becomes null (the article stays)
items = items.withColumn("tone_num", F.expr("try_cast(tone AS double)"))
tone = F.col("tone_num")
items = items.withColumn("tone_num", F.when(F.isnan(tone), None).otherwise(tone))

# say why a record is bad, records that are fine stay null
items = items.withColumn("reject_reason",
                         F.when(F.col("item_id").isNull(), "bad_key")
                         .when(F.col("ts").isNull(), "bad_time"))

valid = items.filter(F.col("reject_reason").isNull())
bad = items.filter(F.col("reject_reason").isNotNull())


# give each article its topics, an article can be about more than one topic
def add_topics(df):
    gas = F.when(F.col("themes").rlike("ENV_NATURALGAS|NATURAL_GAS|GAS_TRANSPORTATION|GAS_TO_POWER"), "natural_gas")
    oil = F.when(F.col("themes").rlike("ENV_OIL|ECON_OILPRICE|OIL_AND_GAS|NATIONAL_OIL"), "oil")
    inflation = F.when(F.col("themes").rlike("ECON_INFLATION|WB_442_INFLATION|ECON_COST_OF_LIVING"), "inflation")
    rates = F.when(F.col("themes").rlike("ECON_INTEREST_RATES|CENTRAL_BANK"), "rates")
    markets = F.when(F.col("themes").rlike("ECON_STOCKMARKET|ECON_GOLDPRICE|ECON_BITCOIN|ECON_WORLDCURRENCIES"), "markets")

    df = df.withColumn("topics", F.array_compact(F.array(gas, oil, inflation, rates, markets)))

    # articles about none of the topics are dropped
    return df.filter(F.size("topics") > 0)


# remove repeats of the same article, anything more than 2 hours older than the newest article is dropped
articles = valid.withWatermark("ts", "2 hours")
articles = articles.dropDuplicatesWithinWatermark(["item_id"])

# count the articles and the tone of each topic in 15 minute windows
by_topic = add_topics(articles).withColumn("topic", F.explode("topics"))
counts = by_topic.groupBy(F.window("ts", "15 minutes").alias("w"), "topic").agg(
    F.count("*").alias("articles"),
    F.avg("tone_num").alias("avg_tone"),
    F.approx_count_distinct("domain").alias("sites"))


# for every batch of windows, save them in mongo (saving the same window twice just overwrites it)
def write_counts(batch_df, batch_id):
    batch_df = batch_df.select("topic", F.col("w.start").cast("long").alias("start_seconds"),
                               F.col("w.end").cast("long").alias("end_seconds"), "articles", "avg_tone", "sites")
    rows = batch_df.collect()
    if len(rows) == 0:
        return

    operations = []
    for r in rows:
        start = datetime.fromtimestamp(r["start_seconds"], tz=timezone.utc)
        end = datetime.fromtimestamp(r["end_seconds"], tz=timezone.utc)
        doc = {"topic": r["topic"], "window_start": start, "window_end": end, "articles": r["articles"],
               "avg_tone": r["avg_tone"], "sites": r["sites"], "updated_at": datetime.now(timezone.utc)}
        key = r["topic"] + "|" + start.strftime("%Y-%m-%dT%H:%M")
        operations.append(ReplaceOne({"_id": key}, doc, upsert=True))

    client = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"))
    client["market"]["news_15m"].bulk_write(operations, ordered=False)
    client.close()
    print("batch", batch_id, "saved", len(operations), "windows", flush=True)


# for every batch of articles, save the ones about our topics (the id is the key, so repeats overwrite)
def write_headlines(batch_df, batch_id):
    batch_df = add_topics(batch_df)
    batch_df = batch_df.select("item_id", "topics", F.col("ts").cast("long").alias("ts_seconds"), "domain", "url", "title", "tone_num")
    rows = batch_df.collect()
    if len(rows) == 0:
        return

    operations = []
    for r in rows:
        doc = {"topics": list(r["topics"]), "published": datetime.fromtimestamp(r["ts_seconds"], tz=timezone.utc),
               "domain": r["domain"], "url": r["url"], "title": r["title"], "tone": r["tone_num"]}
        operations.append(ReplaceOne({"_id": r["item_id"]}, doc, upsert=True))

    client = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"))
    client["market"]["headlines"].bulk_write(operations, ordered=False)
    client.close()
    print("batch", batch_id, "saved", len(operations), "headlines", flush=True)


# for every batch of bad records, save them with the reason (the kafka position is the key, so repeats overwrite)
def write_rejects(batch_df, batch_id):
    rows = batch_df.select("partition", "offset", "reject_reason", "item_id", "published", "title", "ingested_at").collect()
    if len(rows) == 0:
        return

    operations = []
    for r in rows:
        doc = {"reject_reason": r["reject_reason"], "item_id": r["item_id"], "published": r["published"],
               "title": r["title"], "ingested_at": r["ingested_at"]}
        key = str(r["partition"]) + "-" + str(r["offset"])
        operations.append(ReplaceOne({"_id": key}, doc, upsert=True))

    client = MongoClient(os.environ.get("MONGO_URI", "mongodb://mongodb:27017"))
    client["market"]["live_rejects"].bulk_write(operations, ordered=False)
    client.close()
    print("batch", batch_id, "saved", len(operations), "bad records", flush=True)


# start the three streams
counts_query = (counts.writeStream.outputMode("update").foreachBatch(write_counts)
                .option("checkpointLocation", "hdfs://namenode:9000/market-data/checkpoints/live/counts")
                .trigger(processingTime="5 seconds").start())

headlines_query = (valid.writeStream.foreachBatch(write_headlines)
                   .option("checkpointLocation", "hdfs://namenode:9000/market-data/checkpoints/live/headlines")
                   .trigger(processingTime="5 seconds").start())

rejects_query = (bad.writeStream.foreachBatch(write_rejects)
                 .option("checkpointLocation", "hdfs://namenode:9000/market-data/checkpoints/live/rejects")
                 .trigger(processingTime="5 seconds").start())

# keep running
spark.streams.awaitAnyTermination()