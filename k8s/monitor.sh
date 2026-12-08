#!/bin/bash
# a live view of the pipeline, it refreshes every second
# run it with: bash k8s/monitor.sh      stop it with Ctrl-C

# a folder where the answers are kept for a moment
tmp=$(mktemp -d)
trap "rm -rf $tmp" EXIT

round=0

while true; do

  # ask the cluster everything at the same time (each answer goes in a file), this is much faster than one by one
  # pods, mongodb and the logs are quick, so we ask them every round
  kubectl -n market-data get pods --no-headers > $tmp/pods 2>&1 &
  kubectl -n market-data exec mongodb-0 -- mongosh --quiet market --eval 'print(db.monthly.countDocuments({}), db.news_15m.countDocuments({}), db.headlines.countDocuments({}), db.live_rejects.countDocuments({}))' > $tmp/mongo 2>/dev/null &
  kubectl -n market-data logs deploy/spark-clean --tail=200 > $tmp/clean_log 2>/dev/null &
  kubectl -n market-data logs deploy/spark-news --tail=200 > $tmp/news_log 2>/dev/null &

  # kafka and hdfs are slow (about 2 seconds each), so we ask them only every 10th round
  if [ $((round % 10)) -eq 0 ]; then
    kubectl -n market-data exec kafka-0 -- /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic market-data > $tmp/prices 2>/dev/null &
    kubectl -n market-data exec kafka-0 -- /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic live-news > $tmp/news 2>/dev/null &
    kubectl -n market-data exec namenode-0 -- hdfs dfs -du -s -h /market-data/clean/clean /market-data/clean/quarantine > $tmp/hdfs 2>/dev/null &
  fi
  wait

  # read the answers
  pods=$(awk '{printf "  %-36s %-6s %-12s %s\n", $1, $2, $3, $4}' $tmp/pods)
  monthly=$(awk '{print $1}' $tmp/mongo)
  windows=$(awk '{print $2}' $tmp/mongo)
  headlines=$(awk '{print $3}' $tmp/mongo)
  rejects=$(awk '{print $4}' $tmp/mongo)
  clean_log=$(grep "^batch" $tmp/clean_log | tail -1)
  news_log=$(grep "^batch" $tmp/news_log | tail -1)

  # the slow answers are only read when we asked, the other rounds show the last ones
  if [ $((round % 10)) -eq 0 ]; then
    prices=$(cut -d: -f3 $tmp/prices)
    news=$(cut -d: -f3 $tmp/news)
    hdfs=$(awk '{print "  " $5 " : " $1 " " $2}' $tmp/hdfs)
  fi

  # show everything at once
  clear
  echo "pipeline monitor  $(date +%H:%M:%S)   (Ctrl-C to stop)"
  echo
  echo "pods"
  echo "$pods"
  echo
  echo "messages in kafka"
  echo "  market-data (prices) : ${prices:--}"
  echo "  live-news (news)     : ${news:--}"
  echo
  echo "mongodb"
  echo "  monthly prices : ${monthly:--}   (about 25300 when the history is done)"
  echo "  news windows   : ${windows:--}"
  echo "  headlines      : ${headlines:--}"
  echo "  bad news       : ${rejects:--}"
  echo
  echo "hdfs"
  echo "${hdfs:-  -}"
  echo
  echo "last batch of the streams"
  echo "  spark-clean : ${clean_log:--}"
  echo "  spark-news  : ${news_log:--}"

  round=$((round + 1))
  sleep 1
done