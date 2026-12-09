#!/usr/bin/env bash
# Build data_sample/ (max 5 MB, required in the submission ZIP) from the raw files in HDFS.
# The full dataset is NOT included; see README for its download source.
set -euo pipefail
OUT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/data_sample"
mkdir -p "$OUT"

hdfs dfs -cat /bda_project/movielens/raw/ratings/ratings.csv | head -n 50001 > "$OUT/ratings_sample.csv"
hdfs dfs -cat /bda_project/movielens/raw/movies/movies.csv | head -n 20001 > "$OUT/movies_sample.csv"

cat > "$OUT/README.txt" <<'TXT'
Sample of the MovieLens 25M raw files used by this project (verification only).
ratings_sample.csv : header + first 50,000 of 25,000,095 ratings (userId,movieId,rating,timestamp)
movies_sample.csv  : header + first 20,000 of 62,423 movies (movieId,title,genres)
Full dataset: https://files.grouplens.org/datasets/movielens/ml-25m.zip (GroupLens Research)
TXT

ls -lh "$OUT"
du -sh "$OUT"   # must be under 5 MB
