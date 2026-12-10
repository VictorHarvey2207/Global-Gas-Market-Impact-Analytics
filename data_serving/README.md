# MongoDB storage

MongoDB keeps monthly market statistics and recent news for the dashboard. The collection names and document ids are the same as in `main`. The scripts use PyMongo with connection pooling, timeouts and read retries.

## Indexes

Start MongoDB using the current `main` setup. Run these commands from the repo root to create the indexes for market series, headlines and news windows.

```bash
kubectl -n market-data create configmap mongodb-scripts --from-file=data_serving/mongodb_repository.py --from-file=data_serving/create_indexes.py --from-file=data_serving/publish_snapshot.py --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/mongodb-indexes.yaml
kubectl -n market-data logs -f job/mongodb-indexes
```

The market index helps when reading a specific series. The current dashboard still loads all monthly rows. Delete the completed job if you need to run it again.

## Old news

`publish_snapshot.py` saves headlines and news windows older than seven days to `/market-data/archive/mongodb` in HDFS. It deletes the saved documents only after the write succeeds. Monthly statistics and rejected news stay in MongoDB. If a run is interrupted, the archive may contain repeated documents; use the latest `archived_at` for each `_id` within its collection.

The daily job is disabled by default. With HDFS and MongoDB running, you can start it manually or enable the schedule after checking the archive. Do not run two retention jobs at the same time.

```bash
kubectl apply -f k8s/mongodb-retention.yaml
kubectl -n market-data create job --from=cronjob/mongodb-retention mongodb-retention-now
kubectl -n market-data logs -f job/mongodb-retention-now
```

To enable the daily schedule, run `kubectl -n market-data patch cronjob mongodb-retention -p '{"spec":{"suspend":false}}'`. Change `NEWS_KEEP_DAYS` in the YAML to keep more news.
