’‘# Movie Rating Analytics and Recommendation on MovieLens 25M

**Course:** CS-323 / CS323L Big Data Analytics, Air University Multan Campus
**Instructor:** Mr. Abdul Ghani
**Track:** C. Movies & Recommendation

| Name | Registration No. | Role | Contribution (stages) |
|------|------------------|------|-----------------------|
| Abdul Wasay Sial | 233511 | **Group leader** | Stage 1 problem framing, Stage 2 HDFS ingestion, Stage 6 MLlib models (classification + ALS), Stage 9 integration |
| Faseeh Anjum | 233583 | Member | Stage 3 Spark cleaning (DataFrame + RDD), Stage 4 Spark SQL + HiveQL queries |
| Ahsan Ali | 233569 | Member | Stage 5 MongoDB, Stage 7 FP-Growth, Stage 8 dashboard |

---

## 1. Problem framing (Stage 1)

Streaming platforms hold millions of ratings, yet each user sees only a tiny fraction of
the catalog, so the platform must choose which movies to show each person. This project
analyses the **full MovieLens 25M** dataset to understand rating behaviour and to build
and evaluate a recommender.

### Analytical questions

| ID | Question | Answered by |
|----|----------|-------------|
| **RQ1** | How do users rate movies, and how has rating activity changed over time (1995–2019)? | EDA-1/2/4, S5, H1, M3, dashboard |
| **RQ2** | Which genres and movies are the most popular and the best rated, and which genres go together? | S1–S4, H2, H3, M1, M2, FP-Growth, dashboard |
| **RQ3** | Can we predict whether a user will like a movie, and recommend unseen movies they will enjoy? | H4, LR/RF classifiers, ALS, M4–M7, notebook |

### Dataset

| Item | Detail |
|------|--------|
| Name | MovieLens 25M (GroupLens Research, University of Minnesota) |
| Source | <https://grouplens.org/datasets/movielens/25m/> |
| Download | <https://files.grouplens.org/datasets/movielens/ml-25m.zip> (MD5 checked against `ml-25m.zip.md5`) |
| Files used | `ratings.csv` (userId, movieId, rating, timestamp), `movies.csv` (movieId, title, genres) |
| Size | **25,000,095 ratings**, 62,423 movies, 162,541 users. **649.7 MB** raw in HDFS (`ratings.csv` 646.8 MB + `movies.csv` 2.9 MB) |
| Period | January 1995 – November 2019 |

The **full** files are loaded into HDFS with no sampling. Both guideline thresholds
(≥ 500,000 records or ≥ 500 MB) are exceeded. `data_sample/` holds a small sample
for verification only.

### Why this is Big Data: the 5Vs

- **Volume:** 25,000,095 ratings (649.7 MB), stored as 6 HDFS blocks. The user × movie
  matrix has about 9.6 billion cells.
- **Velocity:** a continuous 24-year activity stream, peaking at 1.76 M ratings in 2016
  (about 4,800 per day). A live platform would ingest and retrain continuously.
- **Variety:** numeric ratings, Unix timestamps, free-text titles with an embedded year
  (`Jumanji (1995)`) and a multi-valued genre field (`Adventure|Children|Fantasy`).
- **Veracity:** there are no nulls, invalid ratings or duplicates. But 5,062 movies have
  no genre, the matrix is 99.74% empty, the top 10% of movies get 94% of ratings, and
  one account has 32,202 ratings (likely automated).
- **Value:** better recommendations drive what users watch and how long they stay.

---

## 2. Environment (tools and versions)

| Component | Version / detail |
|-----------|------------------|
| OS | Ubuntu 26.04 on WSL2 (Windows 11); WSL memory cap 10 GB + 4 GB swap |
| Java | OpenJDK 11.0.32 |
| Hadoop (HDFS + YARN) | 3.3.6, pseudo-distributed, `dfs.replication = 1` |
| Apache Spark / PySpark / MLlib | 3.5.8, jobs run on YARN |
| Apache Hive | 4.0.1 (HiveServer2 + Beeline, Derby metastore, MapReduce engine) |
| MongoDB | 8.0.4 Community + mongosh 2.3.8 (tarball in `~/mongodb`) |
| Python | 3.11 venv `/home/hadoop/venv311`: pandas, matplotlib, pymongo 4.20, jupyterlab |
| Dashboard | Plotly.js 2.35.2 (bundled in `dashboard/`, works offline) |

All commands run as the Linux user **`hadoop`** (`su - hadoop`).

### One-time configuration this project relies on

| Setting | Value | Why |
|---------|-------|-----|
| `yarn-site.xml` | `yarn.nodemanager.resource.memory-mb = 6144`, `yarn.scheduler.maximum-allocation-mb = 3072` | The 2 GB default is too small for ALS on 25M rows |
| `core-site.xml` | `hadoop.tmp.dir = /home/hadoop/hadoop_tmp` | Ubuntu 26.04 keeps `/tmp` in RAM; Spark shuffle files filled it and killed executors |
| `spark-defaults.conf` | `spark.local.dir /home/hadoop/spark_tmp` | Same reason, for the Spark driver |
| `~/.bashrc` | `export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop` and `export PATH=$HOME/mongodb/bin:$PATH` | Spark-on-YARN needs the Hadoop config; MongoDB tools on PATH |
| `$HIVE_HOME/conf/hive-site.xml` | `javax.jdo.option.ConnectionURL = jdbc:derby:;databaseName=/home/hadoop/metastore_db;create=true` | Fixed metastore location |
| `~/mongodb/mongod.conf` | dbPath `~/mongodb/data`, `cacheSizeGB: 1`, bind 127.0.0.1, `fork: true` | Caps MongoDB RAM |
| `pip install pymongo jupyterlab` | into `/home/hadoop/venv311` | MongoDB loader + notebook |

---

## 3. Project structure

```
README.md
code/
  cluster/start-bda.sh, stop-bda.sh, status-bda.sh   start/stop HDFS, YARN, HiveServer2, MongoDB
  01_ingestion.sh                        Stage 2  download + verify + load raw CSVs into HDFS
  02_cleaning_dataframe.py               Stage 3  schemas, quality checks, derived fields, Parquet
  03_cleaning_rdd.py                     Stage 3  RDD transformations/actions on the raw CSVs
  04_spark_sql_queries.py                Stage 4  EDA-1..4 + Spark SQL S1-S5 (+ draft charts)
  05_hive_queries.hql                    Stage 4  Hive external tables + HiveQL H1-H4
  06_mongodb_load.py, 06_mongodb_queries.js            Stage 5  MongoDB documents + M1-M4
  07_ml_classification.py                Stage 6a Logistic Regression / Random Forest
  08_ml_als_evaluate.py                  Stage 6b ALS tuning + test RMSE/MAE
  09_ml_als_recommend.py                 Stage 6b serving ALS + top-10 per user
  09_mongodb_load_recommendations.py, 09_mongodb_recommendation_queries.js   M5-M7
  10_fpgrowth_genre_rules.py             Stage 7  FP-Growth association rules
  11_dashboard_export_mongodb.py, 11_dashboard_build.py, 11_report_figures.py   Stage 8
  12_model_demo.ipynb                    Jupyter: query the trained models live
  run_all.sh                             Stage 9  runs 01 -> 11 in order, logs to logs/
  make_data_sample.sh                    builds data_sample/
dashboard/
  dashboard.html, plotly.min.js          interactive dashboard (open in a browser)
  CAPTIONS.md                            insight caption of every chart
  png/                                   static figures used in the report
data_sample/                             <= 5 MB sample of the raw files
```

---

## 4. How to run (step by step)

### 4.0 Install the service scripts (once) and start everything
```bash
su - hadoop
mkdir -p ~/bin && cp "/mnt/e/BDA proje/code/cluster/"*.sh ~/bin/ && chmod +x ~/bin/*.sh
~/bin/start-bda.sh      # HDFS -> YARN -> HiveServer2 -> MongoDB, detached; safe to re-run
~/bin/status-bda.sh     # expect 7 x UP
```
Web UIs:
- HDFS: <http://localhost:9870>
- YARN: <http://localhost:8088>
- HiveServer2: <http://localhost:10002>
- Spark: <http://localhost:4040> (only while a job is running)

### 4.1 Whole pipeline in one command
```bash
bash "/mnt/e/BDA proje/code/run_all.sh"         # all steps (about 2-3 hours)
bash "/mnt/e/BDA proje/code/run_all.sh" 07      # resume from step 07
```
Each step's output goes to `logs/NN_<step>.log`.

### 4.2 Step by step (what `run_all.sh` does)
Common Spark options are shortened to `$SUBMIT` below:
`spark-submit --master yarn --deploy-mode client --driver-memory 2g --executor-memory 2g --executor-cores 2 --num-executors 2 --conf spark.sql.shuffle.partitions=48`

| Step | Command | Output |
|------|---------|--------|
| 01 | `bash code/01_ingestion.sh` | `hdfs:///bda_project/movielens/raw/{ratings,movies}`; prints size, blocks, fsck and record count |
| 02 | `$SUBMIT code/02_cleaning_dataframe.py` | `.../clean/ratings` (Parquet, partitioned by `rating_year`), `.../clean/movies` |
| 03 | `$SUBMIT --executor-memory 1536m --conf spark.executor.memoryOverhead=768m code/03_cleaning_rdd.py` | `.../clean/rdd/genre_movie_counts`; RDD results match the DataFrame results |
| 04 | `$SUBMIT code/04_spark_sql_queries.py` | `results/4_*.csv`, `results/5_q*.csv`, `charts/` |
| 05 | `$HIVE_HOME/bin/beeline -u jdbc:hive2://localhost:10000 -n hadoop -f code/05_hive_queries.hql` | Hive DB `movielens` (external tables) + H1–H4 |
| 06 | `$SUBMIT code/06_mongodb_load.py` then `mongosh movielens --file code/06_mongodb_queries.js` | MongoDB `movies`, `users` + M1–M4 |
| 07* | `$SUBMIT code/07_ml_classification.py` | `models/like_classifier_*`, `results/6a_*.csv` |
| 08* | `$SUBMIT code/08_ml_als_evaluate.py` | `models/als_best`, `results/6b_*.csv` |
| 09* | `$SUBMIT code/09_ml_als_recommend.py` | `models/als_serving`, `results/als_top10` (HDFS) |
| 09b | `spark-submit --master local[2] code/09_mongodb_load_recommendations.py` then `mongosh movielens --file code/09_mongodb_recommendation_queries.js` | MongoDB `recommendations` + M5–M7 |
| 10* | `$SUBMIT code/10_fpgrowth_genre_rules.py` | `results/7_*_rules.csv` |
| 11 | `python code/11_dashboard_export_mongodb.py && python code/11_dashboard_build.py && python code/11_report_figures.py` | `dashboard/dashboard.html`, `dashboard/png/` |

\* Before steps 07–10, stop HiveServer2 and MongoDB to free about 2 GB of RAM:
`pkill -f org.apache.hive.service.server.HiveServer2; ~/mongodb/bin/mongod -f ~/mongodb/mongod.conf --shutdown`.
Restart them with `start-bda.sh` before step 09b. `run_all.sh` does this automatically.

### 4.3 Live model demo (Jupyter)
```bash
cd "/mnt/e/BDA proje/code"
/home/hadoop/venv311/bin/jupyter lab --no-browser --port 8888
```
Open the printed `http://localhost:8888/...` link in a Windows browser, then open
`12_model_demo.ipynb` and run all cells. It loads the saved models from HDFS and
answers four questions live:
- recommendations for a user
- a predicted rating and like-probability for a user–movie pair
- similar movies
- accuracy on held-out ratings

---

## 5. What each stage does and what it found

**Stage 2: Ingestion.**
- `hdfs dfs -put` of the full files, replication 1.
- `ratings.csv` is stored as 6 × 128 MB blocks; `fsck` reports HEALTHY.
- The 25,000,096 lines (including header) were re-counted directly from HDFS.

**Stage 3: Preparation.**
- Explicit `StructType` schemas.
- Checks for nulls, ratings outside 0.5–5.0, duplicate (user, movie) pairs and orphan movie IDs. All were 0, so no rows were removed.
- 5,062 movies with "(no genres listed)" were kept with an empty genre array.
- Derived fields: `rating_ts`, `rating_year`, release `year`, `clean_title`, `genres_array`, `num_genres`.
- Stored as Parquet (649.7 MB CSV → 411 MB, partitioned by year).
- The RDD pipeline (`textFile → map/filter → reduceByKey`, `flatMap` on genres, `join`) re-validated every raw line and reproduced the DataFrame genre averages exactly.

**Stage 4: Queries (each mapped to an RQ).**
- **Spark SQL:**
  - S1 genre volume and average rating (RQ2)
  - S2 the 20 most-rated movies (RQ2)
  - S3 the best-rated movies with ≥ 1,000 ratings (RQ2)
  - S4 genre share by year (RQ2)
  - S5 average rating by release decade (RQ1)
- **HiveQL** (external tables over the same Parquet):
  - H1 rating by user-activity segment (RQ1)
  - H2 the top 2 genres per release decade, using `LATERAL VIEW explode` + `ROW_NUMBER` (RQ2)
  - H3 the most divisive popular movies (RQ2)
  - H4 cold-start buckets (RQ3)

**Stage 5: MongoDB.** MongoDB was chosen over Neo4j because the processed data is
naturally document-shaped:
- a movie embeds its genre array and rating statistics
- a user embeds favourite genres and a top-10 recommendation list

One read returns everything without joins, multikey indexes make genre filters fast,
and our questions need no graph traversal. The collections are `movies` (62,423),
`users` (162,541) and `recommendations` (162,537). The queries:
- M1 best popular Sci-Fi movies
- M2 genre ranking per movie
- M3 favourite genres by user segment
- M4 profile lookup plus an index check (`explain`: 353 of 62,423 documents examined)
- M5 one user's recommendations with `$lookup` to their profile
- M6 the most-recommended movies
- M7 the genre mix of recommendations

**Stage 6a: Classification: will a user like a movie (rating ≥ 4)?**
- 80/20 split, seed 42.
- 12 features built from the training split only.

| Model | Accuracy | Precision | Recall | F1 | AUC |
|-------|---------:|----------:|-------:|---:|----:|
| Majority baseline | 0.502 | – | – | – | 0.50 |
| Logistic Regression | 0.7195 | 0.7165 | 0.7222 | 0.7194 | 0.7947 |
| Random Forest | 0.7186 | 0.7098 | 0.7354 | 0.7224 | 0.7887 |

Interpretation:
- Both models predict like/dislike correctly for about 72% of unseen ratings, against 50% by chance.
- Logistic Regression matches Random Forest and trains 3× faster.
- The user's overall like-rate is the strongest feature (RF importance 0.40).

**Stage 6b: ALS recommender.**
- Rank 10 and regParam 0.05 were chosen on a validation split.
- **Test RMSE 0.7927, MAE 0.6108**, against baselines of 1.0610 (global mean) and 0.9604 (movie average).
- Error rises to 1.065 for movies with fewer than 10 ratings, which is the cold-start problem.
- The evaluated model ranked obscure movies with a few enthusiastic ratings above 5 stars. Recommendations therefore come from a serving model trained on movies with ≥ 500 ratings (93% of ratings), with regParam 0.1.
- 162,537 users received a full, personalised top-10.

**Stage 7: FP-Growth.**
- **Movie genre baskets:** {Animation} → {Children}, lift 6.77.
- **User-taste baskets** (genres a user rates ≥ 0.25 above their own average) show three clusters:
  - family: Children ↔ Animation, lift 3.95
  - blockbuster: Action ↔ Adventure 3.40, Action ↔ Sci-Fi 3.38
  - classic: Western → War, lift 2.09

**Stage 8: Dashboard.** `dashboard/dashboard.html` has 12 charts grouped by RQ, each
with a one-line insight caption, plus a user recommendation explorer. The captions are
also listed in `dashboard/CAPTIONS.md`.

---

## 6. Troubleshooting notes

| Symptom | Cause | Fix |
|---------|-------|-----|
| `ResourceManager` missing from `jps` after closing a terminal | `start-yarn.sh` starts it in the terminal's session, so it receives SIGHUP | Use `start-bda.sh`, which starts it detached |
| `HADOOP_CONF_DIR or YARN_CONF_DIR must be set` | Variable not in `.bashrc` | Add `export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop` |
| `hive -e` → "No current connection" | Hive 4 has no standalone CLI | Use Beeline against HiveServer2 (port 10000) |
| `return code 1 from MapredLocalTask` | Hive 4 map-join local task bug on the MR engine | `SET hive.auto.convert.join=false;` (already in `05_hive_queries.hql`) |
| ALS executors lost, `/tmp` 96% full | `/tmp` is tmpfs (RAM) on Ubuntu 26.04 | Move `hadoop.tmp.dir` and `spark.local.dir` to disk |
| WSL disk file keeps growing | The VHDX never shrinks automatically | `sudo fstrim -av`, `wsl --shutdown`, then `diskpart` → `compact vdisk` |

---

## 7. References

1. F. Maxwell Harper and Joseph A. Konstan. 2015. *The MovieLens Datasets: History and
   Context.* ACM Transactions on Interactive Intelligent Systems 5, 4, Article 19.
   <https://doi.org/10.1145/2827872>
2. GroupLens Research, MovieLens 25M dataset. <https://grouplens.org/datasets/movielens/25m/>
3. Apache Spark 3.5 MLlib guide: ALS, FP-Growth, classification.

## AI assistance disclosure

An AI assistant (Claude, by Anthropic) was used for environment configuration,
troubleshooting, and drafting scripts and documentation. All code was run, checked and
understood by the project member(s), as required by Section 9 of the project guideline.
