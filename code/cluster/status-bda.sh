#!/usr/bin/env bash
# Show which BDA services are up, plus their web UIs.
show() { printf "  %-18s %s\n" "$1" "$2"; }
JPS=$(jps)
for svc in NameNode DataNode SecondaryNameNode ResourceManager NodeManager; do
  echo "$JPS" | grep -qw "$svc" && show "$svc" "UP" || show "$svc" "DOWN"
done
(echo > /dev/tcp/localhost/10000) 2>/dev/null && show "HiveServer2" "UP" || show "HiveServer2" "DOWN"
(echo > /dev/tcp/localhost/27017) 2>/dev/null && show "MongoDB" "UP" || show "MongoDB" "DOWN"
echo
echo "  HDFS UI  http://localhost:9870    YARN UI  http://localhost:8088"
echo "  Hive UI  http://localhost:10002   Spark UI http://localhost:4040 (while a job runs)"
