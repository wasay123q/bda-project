"""Phase 8 (Stage 6a): supervised classification - will a user like a movie (rating >= 4.0)?"""
from pathlib import Path
import time
import pandas as pd
from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, Window, functions as F

CLEAN = "hdfs:///bda_project/movielens/clean"
MODELS = "hdfs:///bda_project/movielens/models"
PROJECT = Path(__file__).resolve().parents[1]     # project folder (parent of code/)
RESULTS = str(PROJECT / "results")
Path(RESULTS).mkdir(exist_ok=True)
SEED = 42
K = 10   # smoothing: each movie gets K pseudo-ratings at the global mean

spark = SparkSession.builder.appName("BDA-Phase8-Classification").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
DISK = StorageLevel.MEMORY_AND_DISK


def banner(text):
    print("\n" + "=" * 70 + "\n" + text + "\n" + "=" * 70, flush=True)


# ------------------------------------------------------- 1. Label + split
banner("1. Label (liked = rating >= 4.0) and 80/20 train/test split")
ratings = (spark.read.parquet(f"{CLEAN}/ratings")
           .select("userId", "movieId", "rating", "rating_year"))
movies = (spark.read.parquet(f"{CLEAN}/movies")
          .select("movieId", "year", "genres_array", "num_genres"))
data = ratings.withColumn("label", (F.col("rating") >= 4.0).cast("double"))

train, test = data.randomSplit([0.8, 0.2], seed=SEED)
train.persist(DISK)
test.persist(DISK)
n_train, n_test = train.count(), test.count()
g = train.agg(F.avg("rating").alias("mean"), F.avg("label").alias("like")).first()
global_mean, like_rate = g["mean"], g["like"]
print(f"Train rows : {n_train:,}")
print(f"Test rows  : {n_test:,}")
print(f"Global mean rating (train) : {global_mean:.3f}")
print(f"Share liked (train)        : {like_rate:.3f}")
test_counts = {r["label"]: r["count"] for r in test.groupBy("label").count().collect()}
majority_acc = max(test_counts.values()) / n_test
print(f"Test label counts          : {test_counts}")
print(f"Majority-class baseline accuracy (test): {majority_acc:.4f}")

# ------------------------------------------- 2. Features (train data only)
banner("2. Build features from TRAINING data only (no test leakage)")
user_stats = train.groupBy("userId").agg(
    F.count("*").alias("u_n"),
    F.avg("rating").alias("u_avg"),
    F.stddev_pop("rating").alias("u_std"),
    F.avg("label").alias("u_like_rate"))

movie_stats = (train.groupBy("movieId").agg(
        F.count("*").alias("m_n"),
        F.sum("rating").alias("m_sum"),
        F.sum("label").alias("m_likes"),
        F.stddev_pop("rating").alias("m_std"))
    .withColumn("m_avg_s", (F.col("m_sum") + K * global_mean) / (F.col("m_n") + K))
    .withColumn("m_like_s", (F.col("m_likes") + K * like_rate) / (F.col("m_n") + K))
    .select("movieId", "m_n", "m_std", "m_avg_s", "m_like_s"))

movie_genre = movies.select("movieId", F.explode("genres_array").alias("genre"))
fav_win = Window.partitionBy("userId").orderBy(F.desc("count"), "genre")
favourites = (train.filter(F.col("label") == 1.0)
    .join(F.broadcast(movie_genre), "movieId")
    .groupBy("userId", "genre").count()
    .withColumn("rk", F.row_number().over(fav_win))
    .filter(F.col("rk") <= 3)
    .groupBy("userId").agg(F.collect_list("genre").alias("fav_genres")))

user_feats = user_stats.join(favourites, "userId", "left")
movie_feats = movies.join(movie_stats, "movieId", "left")

FEATURES = ["u_avg", "u_std", "u_like_rate", "u_log_n",
            "m_avg_s", "m_like_s", "m_std", "m_log_n",
            "release_year", "movie_age", "num_genres", "genre_match"]
EMPTY = F.array().cast("array<string>")


def add_features(df):
    """Attach train-derived features; unseen users/movies fall back to global values."""
    return (df.join(F.broadcast(user_feats), "userId", "left")
              .join(F.broadcast(movie_feats), "movieId", "left")
              .select(
        "label",
        F.coalesce("u_avg", F.lit(global_mean)).alias("u_avg"),
        F.coalesce("u_std", F.lit(0.0)).alias("u_std"),
        F.coalesce("u_like_rate", F.lit(like_rate)).alias("u_like_rate"),
        F.log1p(F.coalesce("u_n", F.lit(0))).alias("u_log_n"),
        F.coalesce("m_avg_s", F.lit(global_mean)).alias("m_avg_s"),
        F.coalesce("m_like_s", F.lit(like_rate)).alias("m_like_s"),
        F.coalesce("m_std", F.lit(0.0)).alias("m_std"),
        F.log1p(F.coalesce("m_n", F.lit(0))).alias("m_log_n"),
        F.coalesce("year", F.lit(1995)).cast("double").alias("release_year"),
        F.greatest(F.lit(0), F.col("rating_year") - F.coalesce("year", F.col("rating_year")))
         .cast("double").alias("movie_age"),
        F.col("num_genres").cast("double").alias("num_genres"),
        F.size(F.array_intersect("genres_array", F.coalesce("fav_genres", EMPTY)))
         .cast("double").alias("genre_match")))


train_f = add_features(train).persist(DISK)
test_f = add_features(test).persist(DISK)
print(f"Feature rows: train {train_f.count():,}  test {test_f.count():,}")
train.unpersist()
test.unpersist()

summary = train_f.select(FEATURES).summary("mean", "min", "max").toPandas()
print("\nFeature summary (train):")
print(summary.set_index("summary").T.to_string())

# ------------------------------------------------- 3. Train + evaluate
assembler = VectorAssembler(inputCols=FEATURES, outputCol="features")
estimators = {
    "LogisticRegression": LogisticRegression(
        featuresCol="features", labelCol="label", maxIter=30, regParam=0.001),
    "RandomForest": RandomForestClassifier(
        featuresCol="features", labelCol="label", numTrees=20, maxDepth=8,
        subsamplingRate=0.5, seed=SEED),
}
auc_eval = BinaryClassificationEvaluator(labelCol="label",
                                         rawPredictionCol="rawPrediction",
                                         metricName="areaUnderROC")
metrics_rows, importance_rows, confusion_rows = [], [], []

for name, estimator in estimators.items():
    banner(f"3. Train and evaluate: {name}")
    t0 = time.time()
    model = Pipeline(stages=[assembler, estimator]).fit(train_f)
    train_secs = time.time() - t0
    print(f"Training time: {train_secs:.0f} s")

    preds = (model.transform(test_f)
             .select("label", "prediction", "rawPrediction").persist(DISK))
    cm = {(r["label"], r["prediction"]): r["count"]
          for r in preds.groupBy("label", "prediction").count().collect()}
    tp, fp = cm.get((1.0, 1.0), 0), cm.get((0.0, 1.0), 0)
    tn, fn = cm.get((0.0, 0.0), 0), cm.get((1.0, 0.0), 0)
    accuracy = (tp + tn) / (tp + tn + fp + fn)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    auc = auc_eval.evaluate(preds)
    preds.unpersist()

    print(f"Accuracy  : {accuracy:.4f}   (majority baseline {majority_acc:.4f})")
    print(f"Precision : {precision:.4f}   (of predicted 'liked', share truly liked)")
    print(f"Recall    : {recall:.4f}   (of truly liked, share found)")
    print(f"F1        : {f1:.4f}")
    print(f"AUC (ROC) : {auc:.4f}")
    print("Confusion matrix (rows = actual, cols = predicted):")
    print(f"               pred 0      pred 1")
    print(f"  actual 0 {tn:>10,} {fp:>10,}")
    print(f"  actual 1 {fn:>10,} {tp:>10,}")

    metrics_rows.append({"model": name, "accuracy": round(accuracy, 4),
                         "precision": round(precision, 4), "recall": round(recall, 4),
                         "f1": round(f1, 4), "auc": round(auc, 4),
                         "train_seconds": round(train_secs)})
    confusion_rows.append({"model": name, "tn": tn, "fp": fp, "fn": fn, "tp": tp})

    fitted = model.stages[-1]
    if name == "RandomForest":
        weights = fitted.featureImportances.toArray()
        kind = "importance"
    else:
        weights = fitted.coefficients.toArray()
        kind = "coefficient"
    print(f"\nFeature {kind}s:")
    for feat, w in sorted(zip(FEATURES, weights), key=lambda x: -abs(x[1])):
        print(f"  {feat:<14} {w:+.4f}")
        importance_rows.append({"model": name, "feature": feat,
                                "kind": kind, "value": round(float(w), 5)})

    path = f"{MODELS}/like_classifier_{name.lower()}"
    model.write().overwrite().save(path)
    print(f"\nModel saved -> {path}")

# ------------------------------------------------------------ 4. Summary
banner("4. Model comparison (test set)")
metrics = pd.DataFrame(metrics_rows)
print(metrics.to_string(index=False))
print(f"\nMajority-class baseline accuracy: {majority_acc:.4f}")

metrics.to_csv(f"{RESULTS}/6a_classification_metrics.csv", index=False)
pd.DataFrame(importance_rows).to_csv(f"{RESULTS}/6a_feature_weights.csv", index=False)
pd.DataFrame(confusion_rows).to_csv(f"{RESULTS}/6a_confusion_matrices.csv", index=False)
print(f"\nResults saved to {RESULTS}/6a_*.csv")

banner("PHASE 8 (CLASSIFICATION) COMPLETE")
spark.stop()
