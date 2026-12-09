#!/usr/bin/env bash
# Stop MongoDB, HiveServer2, YARN and HDFS (reverse start order).
echo "[1/4] MongoDB"
if (echo > /dev/tcp/localhost/27017) 2>/dev/null; then
  "$HOME/mongodb/bin/mongod" -f "$HOME/mongodb/mongod.conf" --shutdown > /dev/null && echo "      stopped"
else
  echo "      not running"
fi
echo "[2/4] HiveServer2"
if pkill -f org.apache.hive.service.server.HiveServer2; then echo "      stopped"
else echo "      not running"; fi
echo "[3/4] YARN"
stop-yarn.sh 2>&1 | grep -v -e SLF4J -e NativeCodeLoader | sed 's/^/      /'
echo "[4/4] HDFS"
stop-dfs.sh 2>&1 | grep -v -e SLF4J -e NativeCodeLoader | sed 's/^/      /'
