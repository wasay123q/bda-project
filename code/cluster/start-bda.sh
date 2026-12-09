#!/usr/bin/env bash
# Start HDFS, YARN, HiveServer2 and MongoDB for the BDA project. Safe to re-run.
LOGDIR="$HOME/bda_logs"
mkdir -p "$LOGDIR"

if ! command -v hdfs >/dev/null; then
  echo "Hadoop is not on PATH. Run this as the hadoop user: su - hadoop"; exit 1
fi
running() { jps | grep -qw "$1"; }
port_up() { (echo > "/dev/tcp/localhost/$1") 2>/dev/null; }
wait_port() {  # port, max seconds
  for ((i = 0; i < $2; i += 5)); do port_up "$1" && return 0; sleep 5; done
  return 1
}

if ! ssh -o BatchMode=yes -o ConnectTimeout=5 localhost true 2>/dev/null; then
  echo "SSH to localhost failed. Start it with: sudo service ssh start"; exit 1
fi

echo "[1/4] HDFS"
if running NameNode && running DataNode && running SecondaryNameNode; then
  echo "      already running"
else
  setsid -w start-dfs.sh < /dev/null >> "$LOGDIR/start-dfs.log" 2>&1
fi
hdfs dfsadmin -safemode wait 2>/dev/null | sed 's/^/      /'

echo "[2/4] YARN"
if running ResourceManager && running NodeManager; then
  echo "      already running"
else
  setsid -w start-yarn.sh < /dev/null >> "$LOGDIR/start-yarn.log" 2>&1
fi
if wait_port 8088 60; then echo "      ResourceManager up on port 8088"
else echo "      WARNING: ResourceManager not responding (see $LOGDIR/start-yarn.log)"; fi

echo "[3/4] HiveServer2"
if port_up 10000; then
  echo "      already running"
else
  (cd "$HOME" && setsid nohup hive --service hiveserver2 \
     >> "$LOGDIR/hiveserver2.out" 2>&1 < /dev/null &)
  echo "      starting (can take 1-2 minutes)..."
  if wait_port 10000 180; then echo "      HiveServer2 up on port 10000"
  else echo "      WARNING: HiveServer2 not up (see $LOGDIR/hiveserver2.out)"; fi
fi

echo "[4/4] MongoDB"
if port_up 27017; then
  echo "      already running"
elif "$HOME/mongodb/bin/mongod" -f "$HOME/mongodb/mongod.conf" > /dev/null; then
  echo "      MongoDB up on port 27017"
else
  echo "      WARNING: MongoDB failed to start (see ~/mongodb/logs/mongod.log)"
fi

echo
"$HOME/bin/status-bda.sh"
