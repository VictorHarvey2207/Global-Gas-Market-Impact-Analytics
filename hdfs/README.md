# HDFS storage

HDFS runs with two DataNodes and the replication is 2, so every file has two copies. Files that were written before keep their old replication.

Use `kubectl -n market-data get pods -o wide` to see where the DataNodes run. On minikube with one node they share the node, so the two copies do not protect against a machine failure. They only do when the DataNodes are on separate machines (the anti-affinity in k8s/20-hdfs.yaml spreads them when there are more nodes).

The NameNode is still a single replica.
