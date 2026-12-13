import os
from datetime import datetime, timedelta, timezone

from bson.json_util import CANONICAL_JSON_OPTIONS, dumps
from pymongo import DeleteOne
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from mongodb_repository import connect_database


# move old dashboard news to HDFS before removing it from MongoDB
keep_days = int(os.getenv('NEWS_KEEP_DAYS', '7'))
if keep_days < 2:
    raise ValueError('Keep at least two days of news for the dashboard')
cutoff = datetime.now(timezone.utc) - timedelta(days=keep_days)

spark = (SparkSession.builder.appName('ArchiveNews')
         .config('spark.sql.session.timeZone', 'UTC').getOrCreate())
spark.sparkContext.setLogLevel('WARN')
db = connect_database()

try:
    for name, date_field in [('headlines', 'published'), ('news_15m', 'window_start')]:
        collection = db[name]
        while True:
            docs = list(collection.find({date_field: {'$lt': cutoff}}).sort(date_field, 1).limit(5000))
            if not docs:
                break

            # extended JSON preserves MongoDB dates and other BSON values
            rows = [(str(doc['_id']), dumps(doc, json_options=CANONICAL_JSON_OPTIONS)) for doc in docs]
            data = spark.createDataFrame(rows, '_id string, document string')
            data = data.withColumn('archived_at', F.current_timestamp())
            path = 'hdfs://namenode:9000/market-data/archive/mongodb/' + name
            data.coalesce(1).write.mode('append').option('compression', 'snappy').parquet(path)

            # only delete the documents we just saved; skip rows that changed
            result = collection.bulk_write([DeleteOne(doc) for doc in docs], ordered=False)
            print(name, 'archived:', len(docs), 'deleted:', result.deleted_count, flush=True)
            if result.deleted_count == 0:
                break
finally:
    db.client.close()
    spark.stop()
