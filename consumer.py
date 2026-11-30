import argparse
from configuration.settings import DATA_ROOT, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC
from data_processing.spark_runtime import create_spark_session, monitor_stream_query


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--once', action='store_true', help='Drain available Kafka offsets and exit')
    options = parser.parse_args()
    spark = create_spark_session('gas-kafka-bronze')
    kafka_events = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', KAFKA_BOOTSTRAP_SERVERS)
              .option('subscribe', KAFKA_TOPIC).option('startingOffsets', 'earliest')
              .option('maxOffsetsPerTrigger', 100000).option('failOnDataLoss', 'true').load()
              .selectExpr('CAST(value AS STRING) AS payload', 'topic', 'partition', 'offset',
                          'timestamp AS kafka_time'))
    stream_writer = (kafka_events.writeStream.format('parquet').outputMode('append')
              .option('path', f'{DATA_ROOT}/raw/kafka')
              .option('checkpointLocation', f'{DATA_ROOT}/checkpoints/bronze'))
    query = stream_writer.trigger(availableNow=True).start() if options.once else stream_writer.trigger(processingTime='15 seconds').start()
    monitor_stream_query(query)


if __name__ == '__main__':
    main()
