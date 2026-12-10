from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName('RawDataArchive')
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.hadoop.dfs.replication', '2')
         .getOrCreate())
spark.sparkContext.setLogLevel('WARN')

# keep the Kafka message before Spark cleans it
raw = (spark.readStream.format('kafka')
       .option('kafka.bootstrap.servers', 'kafka:9092')
       .option('subscribe', 'market-data,live-news')
       .option('startingOffsets', 'earliest')
       .option('maxOffsetsPerTrigger', '100000')
       .option('failOnDataLoss', 'true')
       .load())

# use Kafka time because the date inside the message may be wrong
rows = raw.selectExpr('CAST(value AS STRING) AS payload', 'topic', 'partition',
                      'offset', 'timestamp AS kafka_time', 'to_date(timestamp) AS ingest_date')

query = (rows.writeStream.format('parquet').outputMode('append')
         .partitionBy('topic', 'ingest_date')
         .option('compression', 'snappy')
         .option('path', 'hdfs://namenode:9000/market-data/raw/kafka')
         .option('checkpointLocation', 'hdfs://namenode:9000/market-data/checkpoints/bronze')
         .trigger(processingTime='5 minutes').start())
query.awaitTermination()
