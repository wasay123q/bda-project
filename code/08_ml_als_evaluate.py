"""Stage 6b (part 1): ALS collaborative filtering - tune on a validation split, evaluate on test.

Recommendations are produced by 09_ml_als_recommend.py (serving model).
"""
import time
from pathlib import Path
import pandas as pd
from pyspark import StorageLevel
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, functions as F

CLEAN = "hdfs:///bda_project/movielens/clean"
MODELS = "hdfs:///bda_project/movielens/models"
PROJECT = Path(__file__).resolve().parents[1]     # project folder (parent of code/)
RESULTS = str(PROJECT / "results")
Path(RESULTS).mkdir(exist_ok=True)
SEED = 42

spark = SparkSession.builder.appName("BDA-Phase9-ALS").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir("hdfs:///bda_project/checkpoints/als")
DISK = StorageLevel.MEMORY_AND_DISK


def banner(text):
    print("\n" + "=" * 70 + "\n" + text + "\n" + "=" * 70, flush=True)


def rmse_of(df, pred_col):
    return df.select(F.sqrt(F.avg((F.col("rating") - F.col(pred_col)) ** 2))).first()[0]


def make_als(rank, reg):
    return ALS(userCol="userId", itemCol="movieId", ratingCol="rating",
               rank=rank, regParam=reg, maxIter=10, seed=SEED,
               coldStartStrategy="drop", numUserBlocks=20, numItemBlocks=20,
               checkpointInterval=5)


rmse_eval = RegressionEvaluator(metricName="rmse", labelCol="rating", predictionCol="prediction")
mae_eval = RegressionEvaluator(metricName="mae", labelCol="rating", predictionCol="prediction")

# ----------------------------------------------------------- 1. Splits
banner("1. Train / validation / test split")
ratings = spark.read.parquet(f"{CLEAN}/ratings").select("userId", "movieId", "rating")
movies = (spark.read.parquet(f"{CLEAN}/movies")
          .select("movieId", "clean_title", "year", F.col("genres_array").alias("genres")))

train, test = ratings.randomSplit([0.8, 0.2], seed=SEED)
fit_part, val_part = train.randomSplit([0.9, 0.1], seed=SEED)
for df in (train, test, fit_part, val_part):
    df.persist(DISK)
print(f"Train      : {train.count():,}  (fit {fit_part.count():,} + validation {val_part.count():,})")
print(f"Test       : {test.count():,}")

# --------------------------------------------------------- 2. Baselines
banner("2. Baselines on the test set")
global_mean = train.agg(F.avg("rating")).first()[0]
movie_avg = train.groupBy("movieId").agg(F.avg("rating").alias("m_avg"))
base = (test.join(movie_avg, "movieId", "left")
            .withColumn("p_global", F.lit(global_mean))
            .withColumn("p_movie", F.coalesce("m_avg", F.lit(global_mean))))
rmse_global = rmse_of(base, "p_global")
rmse_movie = rmse_of(base, "p_movie")
print(f"Predict global mean ({global_mean:.3f}) : RMSE {rmse_global:.4f}")
print(f"Predict movie average            : RMSE {rmse_movie:.4f}")

# ------------------------------------------------- 3. Tuning on validation
banner("3. Hyperparameter search (trained on fit split, scored on validation)")
grid = [(10, 0.05), (10, 0.10), (20, 0.10)]
tuning = []
for rank, reg in grid:
    t0 = time.time()
    m = make_als(rank, reg).fit(fit_part)
    val_rmse = rmse_eval.evaluate(m.transform(val_part))
    secs = time.time() - t0
    tuning.append({"rank": rank, "regParam": reg, "val_rmse": round(val_rmse, 4),
                   "seconds": round(secs)})
    print(f"  rank={rank:<3} regParam={reg:<5} validation RMSE={val_rmse:.4f}  ({secs:.0f} s)")
best = min(tuning, key=lambda t: t["val_rmse"])
print(f"Best: rank={best['rank']} regParam={best['regParam']} (validation RMSE {best['val_rmse']})")
pd.DataFrame(tuning).to_csv(f"{RESULTS}/6b_als_tuning.csv", index=False)

# --------------------------------------------- 4. Final model + test metrics
banner("4. Final model on the full training split, evaluated on test")
t0 = time.time()
model = make_als(best["rank"], best["regParam"]).fit(train)
train_secs = time.time() - t0
preds = model.transform(test).persist(DISK)
n_pred = preds.count()
n_test = test.count()
rmse = rmse_eval.evaluate(preds)
mae = mae_eval.evaluate(preds)
preds = preds.withColumn("p_clip", F.least(F.greatest("prediction", F.lit(0.5)), F.lit(5.0)))
rmse_clip = rmse_of(preds, "p_clip")
print(f"Training time          : {train_secs:.0f} s")
print(f"Test ratings predicted : {n_pred:,} of {n_test:,} "
      f"({n_test - n_pred:,} dropped: movie/user unseen in training = cold start)")
print(f"ALS RMSE               : {rmse:.4f}   (clipped to 0.5-5.0: {rmse_clip:.4f})")
print(f"ALS MAE                : {mae:.4f}")
print(f"vs global-mean baseline: RMSE {rmse_global:.4f}  -> {100 * (1 - rmse / rmse_global):.1f}% lower error")
print(f"vs movie-avg baseline  : RMSE {rmse_movie:.4f}  -> {100 * (1 - rmse / rmse_movie):.1f}% lower error")

banner("4b. Test RMSE by movie popularity (training ratings per movie)")
train_counts = train.groupBy("movieId").agg(F.count("*").alias("train_n"))
bucket = (F.when(F.col("train_n") < 10, "1. under 10")
           .when(F.col("train_n") < 100, "2. 10-99")
           .when(F.col("train_n") < 1000, "3. 100-999")
           .otherwise("4. 1000+"))
by_pop = (preds.join(train_counts, "movieId")
               .withColumn("bucket", bucket)
               .groupBy("bucket")
               .agg(F.count("*").alias("test_ratings"),
                    F.round(F.sqrt(F.avg((F.col("rating") - F.col("prediction")) ** 2)), 4).alias("rmse"))
               .orderBy("bucket").toPandas())
print(by_pop.to_string(index=False))
by_pop.to_csv(f"{RESULTS}/6b_rmse_by_popularity.csv", index=False)

pd.DataFrame([{
    "rank": best["rank"], "regParam": best["regParam"], "maxIter": 10,
    "test_rmse": round(rmse, 4), "test_rmse_clipped": round(rmse_clip, 4),
    "test_mae": round(mae, 4), "baseline_global_rmse": round(rmse_global, 4),
    "baseline_movie_avg_rmse": round(rmse_movie, 4),
    "test_predicted": n_pred, "test_total": n_test, "train_seconds": round(train_secs),
}]).to_csv(f"{RESULTS}/6b_als_metrics.csv", index=False)
preds.unpersist()

model.write().overwrite().save(f"{MODELS}/als_best")
print(f"Model saved -> {MODELS}/als_best")

banner("STAGE 6b ALS EVALUATION COMPLETE")
spark.stop()
