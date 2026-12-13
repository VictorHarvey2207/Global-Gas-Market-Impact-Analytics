# Kubernetes

Everything runs in the namespace market-data.

- kafka, namenode, datanode, mongodb : the services (10-kafka, 20-hdfs, 30-mongodb)
- spark-clean, live-news, spark-news : run all the time (40-streams)
- ingestion : a job that loads the full history once (50-jobs)
- ingestion-daily : a cronjob that sends the last 400 days every day at 06:00 (50-jobs)
- spark-predict : trains the forecast every 6 hours (60-predict)
- dashboard : the streamlit page (70-dashboard)

We tested it on a local cluster made with minikube. The whole stack needs about 10 GB of free memory.

## 1. Make a cluster

You need docker and minikube installed.

```
minikube start --driver=docker --cpus=6 --memory=5900
```

config namespace for inspection purposes

```
kubectl config set-context --current --namespace=market-data
```


## 2. Build the images and put them in the cluster

Run this in the folder above k8s/. The cluster cannot see the images of your docker, so we load them in.

```
docker build -f docker/ingestion.Dockerfile -t market-data/ingestion:latest .
docker build -f docker/spark.Dockerfile -t market-data/spark:latest .
docker build -f docker/dashboard.Dockerfile -t market-data/dashboard:latest .

minikube image load market-data/ingestion:latest
minikube image load market-data/spark:latest
minikube image load market-data/dashboard:latest
```

You only do this again when you change the code, because the code is inside the images.

## 3. Start the services

```
kubectl apply -f k8s/00-namespace.yaml -f k8s/10-kafka.yaml -f k8s/20-hdfs.yaml -f k8s/30-mongodb.yaml
kubectl -n market-data get pods
```

Wait until all four pods are running (about a minute). Then make the kafka topics. The market-data topic keeps its messages forever (retention.ms=-1), otherwise kafka deletes them after 7 days and we could not read the history again.

```
kubectl -n market-data exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --create --topic market-data --partitions 3 --config retention.ms=-1 --bootstrap-server localhost:9092
kubectl -n market-data exec kafka-0 -- /opt/kafka/bin/kafka-topics.sh --create --topic live-news --partitions 3 --bootstrap-server localhost:9092
```

## 4. Start the streams and load the history

```
kubectl apply -f k8s/40-streams.yaml
kubectl create -f k8s/50-jobs.yaml
```

The ingestion job takes about 4 minutes. After that the cronjob ingestion-daily keeps the prices up to date by itself. To try it now:

```
kubectl -n market-data create job --from=cronjob/ingestion-daily daily-now
```

The days we already have are removed by spark-clean (it remembers every observation for 500 days), so nothing is saved twice.

To see how the streams are doing:

```
kubectl -n market-data logs deploy/spark-clean
kubectl -n market-data logs deploy/spark-news
```

## 5. Forecast and dashboard

When spark-clean has finished the history (its log stops changing), train the forecast:

```
kubectl apply -f k8s/60-predict.yaml
kubectl -n market-data create job --from=cronjob/spark-predict predict-now
kubectl -n market-data logs job/predict-now
```

If it runs too early it fails with "no monthly data", just run it again later.

Then the dashboard:

```
kubectl apply -f k8s/70-dashboard.yaml
kubectl -n market-data port-forward svc/dashboard 8501:80
```

Open http://localhost:8501

## Watch it live
bash
```
chmod +x k8s/monitor.sh 
k8s/monitor.sh
```

It refreshes about every 2 seconds and shows the pods, how many messages are in kafka, the numbers in mongodb and hdfs, and the last batch of each stream. The kafka and hdfs numbers are slow to get (about 2 seconds each), so they are updated every 10th round. During the history load you can see the monthly prices go up to 25322. Stop it with Ctrl-C.

## Access the dashboard
### Accessing the Streamlit dashboard
The recommended way to access the Streamlit dashboard is through port-forwarding:

```
kubectl -n market-data port-forward svc/dashboard 8501:80
```

Then open http://localhost:8501

This method directly forwards to your Streamlit dashboard application running in the cluster.
or run this if you're having problems with the api
```
minikube service dashboard -n market-data --url
```

### Using the Kubernetes system dashboard
If you want to view Kubernetes resources (pods, services, etc.), run:
- Note: go to the market-data namespace 

```
minikube dashboard
```

## Check the data

```
kubectl -n market-data exec mongodb-0 -- mongosh --quiet market --eval 'db.monthly.countDocuments({})'
kubectl -n market-data exec namenode-0 -- hdfs dfs -du -s -h /market-data/clean/clean
```

The monthly count should be 25322.

## Start a stream again from the beginning

Scale the deployment to 0, delete its checkpoint folder in hdfs (/market-data/checkpoints), and for spark-clean also the folders /market-data/clean/clean and /market-data/clean/quarantine. Then scale it back to 1. If the old clean files stay, the rows would be there twice.

## More nodes (not tested)

Everything runs on one node. This is what to change to use more (for example `minikube start --nodes 3`):

- kafka (10-kafka.yaml): more replicas needs a different node id, advertised listener and quorum voters for each broker, a headless service, and topics made with `--replication-factor 3`. The topics already have 3 partitions.
- hdfs (20-hdfs.yaml): the number of datanodes and `dfs.replication`. The same number has to be in `spark.hadoop.dfs.replication` of the spark commands.
- images: every node needs the three images (`minikube image load` copies them to all nodes).
- spark runs in local mode inside one pod and mongodb is a single pod, so more nodes do not help them. For mongodb you would make a replica set and set the `MONGO_URI` variable in the spark and dashboard deployments.
- minikube volumes live on one node, so a pod that moves to another node can lose its data.

## Pause or remove everything

`minikube stop` pauses the cluster and `minikube start` starts it again with everything still in it. To remove it:

```
minikube delete
