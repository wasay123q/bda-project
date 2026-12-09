#!/usr/bin/env bash
# Stage 9: run the whole pipeline end to end, in order, logging every step to logs/.
#
# Usage (as the hadoop user, from any folder):
#   bash "/mnt/e/BDA proje/code/run_all.sh"        # all steps, 01 -> 11
#   bash "/mnt/e/BDA proje/code/run_all.sh" 07     # resume from step 07
#
# Total runtime is roughly 2-3 hours on a 16 GB laptop (10 GB WSL).
set -eo pipefail

CODE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT="$(dirname "$CODE")"
LOGS="$PROJECT/logs"
FROM="${1:-01}"
PY=/home/hadoop/venv311/bin/python
mkdir -p "$LOGS"

SUBMIT=(spark-submit --master yarn --deploy-mode client
        --driver-memory 2g --executor-memory 2g --executor-cores 2 --num-executors 2
        --conf spark.sql.shuffle.partitions=48)
BEELINE=("$HIVE_HOME/bin/beeline" -u jdbc:hive2://localhost:10000 -n hadoop --silent=true)

step() { [ "$((10#$1))" -ge "$((10#$FROM))" ]; }
log()  { tee "$LOGS/$1.log"; }
banner() { echo; echo "##### $* #####"; }

start_all()   { "$CODE/cluster/start-bda.sh"; }
# Free ~2 GB of RAM before heavy Spark jobs (HiveServer2 and MongoDB are not needed by them)
free_memory() { pkill -f org.apache.hive.service.server.HiveServer2 || true
                "$HOME/mongodb/bin/mongod" -f "$HOME/mongodb/mongod.conf" --shutdown >/dev/null 2>&1 || true; }

banner "Starting services"; start_all

step 01 && { banner "01 Ingestion (Stage 2)";               bash "$CODE/01_ingestion.sh" 2>&1 | log 01_ingestion; }
step 02 && { banner "02 Cleaning, DataFrame (Stage 3)";     "${SUBMIT[@]}" "$CODE/02_cleaning_dataframe.py" 2>&1 | log 02_cleaning_dataframe; }
step 03 && { banner "03 Cleaning, RDD (Stage 3)";           "${SUBMIT[@]}" --executor-memory 1536m --conf spark.executor.memoryOverhead=768m \
                                                             "$CODE/03_cleaning_rdd.py" 2>&1 | log 03_cleaning_rdd; }
step 04 && { banner "04 Spark SQL S1-S5 (Stage 4)";         "${SUBMIT[@]}" "$CODE/04_spark_sql_queries.py" 2>&1 | log 04_spark_sql_queries; }
step 05 && { banner "05 HiveQL H1-H4 (Stage 4)";            "${BEELINE[@]}" -f "$CODE/05_hive_queries.hql" 2>&1 | log 05_hive_queries; }
step 06 && { banner "06 MongoDB load + M1-M4 (Stage 5)";    "${SUBMIT[@]}" "$CODE/06_mongodb_load.py" 2>&1 | log 06_mongodb_load
                                                             mongosh movielens --quiet --file "$CODE/06_mongodb_queries.js" 2>&1 | log 06_mongodb_queries; }

free_memory
step 07 && { banner "07 Classification LR/RF (Stage 6a)";   "${SUBMIT[@]}" "$CODE/07_ml_classification.py" 2>&1 | log 07_ml_classification; }
step 08 && { banner "08 ALS tune + evaluate (Stage 6b)";    "${SUBMIT[@]}" "$CODE/08_ml_als_evaluate.py" 2>&1 | log 08_ml_als_evaluate; }
step 09 && { banner "09 ALS recommendations (Stage 6b)";    "${SUBMIT[@]}" "$CODE/09_ml_als_recommend.py" 2>&1 | log 09_ml_als_recommend; }
step 10 && { banner "10 FP-Growth genre rules (Stage 7)";   "${SUBMIT[@]}" "$CODE/10_fpgrowth_genre_rules.py" 2>&1 | log 10_fpgrowth_genre_rules; }

banner "Restarting services"; start_all
step 09 && { banner "09 Recommendations -> MongoDB + M5-M7"
             spark-submit --master "local[2]" --driver-memory 2g "$CODE/09_mongodb_load_recommendations.py" 2>&1 | log 09_mongodb_load_recommendations
             mongosh movielens --quiet --file "$CODE/09_mongodb_recommendation_queries.js" 2>&1 | log 09_mongodb_recommendation_queries; }
step 11 && { banner "11 Dashboard + report figures (Stage 8)"
             $PY "$CODE/11_dashboard_export_mongodb.py" 2>&1 | log 11_dashboard_export_mongodb
             $PY "$CODE/11_dashboard_build.py"          2>&1 | log 11_dashboard_build
             $PY "$CODE/11_report_figures.py"           2>&1 | log 11_report_figures; }

banner "PIPELINE COMPLETE - open $PROJECT/dashboard/dashboard.html"
