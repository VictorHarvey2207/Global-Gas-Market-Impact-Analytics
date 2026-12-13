# Spark jobs (stream_clean.py, stream_news.py, predict.py) + the shared series catalog. Build from the repo root:
#   docker build -f docker/spark.Dockerfile -t market-data/spark:latest .
FROM apache/spark:3.5.6-python3
USER root
WORKDIR /app
RUN python3 -m pip install --no-cache-dir pymongo numpy
COPY ingestion/catalog.py stream_clean.py stream_news.py predict.py /app/
USER spark