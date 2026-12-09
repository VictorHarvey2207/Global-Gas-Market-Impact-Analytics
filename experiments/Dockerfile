FROM spark:3.5.6-python3
USER root
RUN python3 -m pip install --no-cache-dir pymongo==4.10.1 numpy==1.24.4 kafka-python==2.2.15 pytest==8.3.5
COPY ivy.xml /opt/ggm/ivy.xml
# Resolve once so downloads stay outside benchmark timings.
RUN /opt/spark/bin/spark-submit --master 'local[1]' --conf spark.jars.ivy=/opt/ggm/ivy \
    --conf spark.jars.ivySettings=/opt/ggm/ivy.xml \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 --class org.apache.spark.examples.SparkPi \
    /opt/spark/examples/jars/spark-examples_2.12-3.5.6.jar 2
WORKDIR /work
