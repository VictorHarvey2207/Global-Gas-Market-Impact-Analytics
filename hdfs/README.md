# HDFS storage

`consumer.py` reads `market-data` and `live-news` from Kafka and saves the original messages in HDFS before cleaning. The files use Parquet with Snappy compression and are partitioned by topic and Kafka date. The existing clean data and ML paths stay the same.

## Run it

Use the current `main` setup with Kafka, the `market-data` namespace and the Spark image. Run these commands from the repo root.

```bash
kubectl apply -f k8s/20-hdfs.yaml
kubectl -n market-data rollout status statefulset/namenode
kubectl -n market-data rollout status statefulset/datanode
kubectl -n market-data create configmap hdfs-scripts --from-file=consumer.py --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/hdfs-archive.yaml
kubectl -n market-data logs -f deploy/hdfs-archive
```

The archive is in `/market-data/raw/kafka`. New files can take up to five minutes to appear. It starts from the oldest messages still available in Kafka.

## Replication

HDFS runs with two DataNodes. New raw files have two copies; existing files keep their replication setting. Use `kubectl -n market-data get pods -o wide` to check where the DataNodes are running. They can share one node on Minikube, so two copies only protect against machine failure when the DataNodes are on separate machines. The NameNode still runs as one replica.
