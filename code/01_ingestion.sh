#!/usr/bin/env bash
# Stage 2: download MovieLens 25M, verify it, and load the FULL raw files into HDFS.
# Prints the evidence the rubric asks for: HDFS path, size, replication, blocks, record count.
set -euo pipefail

DATA_DIR="$HOME/data"
HDFS_RAW=/bda_project/movielens/raw
URL=https://files.grouplens.org/datasets/movielens/ml-25m.zip

mkdir -p "$DATA_DIR" && cd "$DATA_DIR"
if [ ! -f ml-25m/ratings.csv ]; then
  echo "=== Download"
  wget -q --show-progress "$URL" -O ml-25m.zip
  wget -q "$URL.md5" -O ml-25m.zip.md5
  echo "=== Verify MD5 (the two hashes must match)"
  md5sum ml-25m.zip
  cat ml-25m.zip.md5
  unzip -o -q ml-25m.zip
  rm -f ml-25m/genome-scores.csv ml-25m/genome-tags.csv   # not used by this project
else
  echo "=== ml-25m already downloaded in $DATA_DIR"
fi

echo "=== Local record counts (incl. header): expect 25,000,096 and 62,424"
wc -l ml-25m/ratings.csv ml-25m/movies.csv

echo "=== Upload to HDFS"
hdfs dfs -mkdir -p $HDFS_RAW/ratings $HDFS_RAW/movies
hdfs dfs -put -f ml-25m/ratings.csv $HDFS_RAW/ratings/
hdfs dfs -put -f ml-25m/movies.csv  $HDFS_RAW/movies/

echo "=== Evidence: path, size, replication"
hdfs dfs -ls -h -R /bda_project/movielens/raw
hdfs dfs -du -h $HDFS_RAW
echo "=== Evidence: blocks and health"
hdfs fsck $HDFS_RAW -files -blocks | grep -E "ratings.csv|movies.csv|Total size|Total files|Total blocks|Status"
echo "=== Evidence: record count read back from HDFS (expect 25000096)"
hdfs dfs -cat $HDFS_RAW/ratings/ratings.csv | wc -l
