from configuration.settings import SNAPSHOT_PATH, RUN_ID
from data_processing.spark_runtime import create_spark_session
from data_serving.mongodb_repository import connect_database, upsert_rows
from pyspark.sql import functions as F


def main():
    spark = create_spark_session('gas-publish')
    mongo_database = connect_database()
    collection_keys = {'market':['month','series'], 'predictions':['month'], 'forecast':['month'],
            'metrics':['model','split'], 'stats':['reject_reason'], 'coverage':['source','series_id','field']}
    try:
        # Reject incomplete output before touching the active snapshot.
        forecast = spark.read.parquet(f'{SNAPSHOT_PATH}/forecast')
        if forecast.count() != 1 or forecast.where(F.col('predicted').isNull() | F.isnan('predicted') | (F.abs('predicted') == float('inf'))).count():
            raise ValueError('Forecast is missing or non-finite')
        for collection_name,key_fields in collection_keys.items():
            summary_rows = spark.read.parquet(f'{SNAPSHOT_PATH}/{collection_name}').withColumn('run',F.lit(RUN_ID))
            if collection_name == 'coverage':
                summary_rows = summary_rows.where(~F.col('series_id').startswith('DEMO.'))
            mongo_database[collection_name].create_index('run')
            # These are compact summaries, not the raw data lake.
            upsert_rows(mongo_database,collection_name,summary_rows.toLocalIterator(),['run']+key_fields)
        mongo_database['active'].replace_one({'_id':'latest'},{'_id':'latest','run':RUN_ID},upsert=True)
    finally:
        mongo_database.client.close()
        spark.stop()


if __name__ == '__main__':
    main()
