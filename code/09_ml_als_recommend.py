"""Phase 9 (Stage 6b, part 2): serving ALS model + top-10 recommendations per user.

The evaluated model (phase9_als.py, test RMSE 0.79) ranks rarely rated movies too high,
because a few enthusiastic ratings give them extreme factors. For serving we therefore
train a separate model on movies with >= MIN_MOVIE_RATINGS ratings, with stronger
regularisation, on all ratings.
"""
from pyspark.ml.recommendation import ALS
from pyspark.sql import SparkSession, Window, functions as F

CLEAN = "hdfs:///bda_project/movielens/clean"
MODELS = "hdfs:///bda_project/movielens/models"
RECS_OUT = "hdfs:///bda_project/movielens/results/als_top10"
SEED = 42
TOP_N = 10
CANDIDATES = 100
MIN_MOVIE_RATINGS = 500
RANK, REG = 10, 0.10

spark = SparkSession.builder.appName("BDA-Phase9-ALS-Recommendations").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir("hdfs:///bda_project/checkpoints/als")


def banner(text):
    print("\n" + "=" * 70 + "\n" + text + "\n" + "=" * 70, flush=True)


ratings = spark.read.parquet(f"{CLEAN}/ratings").select("userId", "movieId", "rating")
movies = (spark.read.parquet(f"{CLEAN}/movies")
          .select("movieId", "clean_title", "year", F.col("genres_array").alias("genres")))

# --------------------------------------------------- 1. Serving model
banner(f"1. Serving model: movies with >= {MIN_MOVIE_RATINGS} ratings, rank={RANK}, regParam={REG}")
movie_counts = ratings.groupBy("movieId").agg(F.count("*").alias("n_ratings"))
eligible = movie_counts.filter(F.col("n_ratings") >= MIN_MOVIE_RATINGS).select("movieId")
serving_data = ratings.join(F.broadcast(eligible), "movieId", "left_semi").cache()
n_movies, n_rows = eligible.count(), serving_data.count()
print(f"Eligible movies : {n_movies:,}")
print(f"Ratings used    : {n_rows:,} ({100 * n_rows / ratings.count():.1f}% of all ratings)")

als = ALS(userCol="userId", itemCol="movieId", ratingCol="rating",
          rank=RANK, regParam=REG, maxIter=10, seed=SEED,
          coldStartStrategy="drop", numUserBlocks=20, numItemBlocks=20,
          checkpointInterval=5)
model = als.fit(serving_data)
model.write().overwrite().save(f"{MODELS}/als_serving")
print(f"Model saved -> {MODELS}/als_serving")

# ------------------------------------------------ 2. Top-10 per user
banner(f"2. Top-{TOP_N} unseen recommendations per user")
candidates = (model.recommendForAllUsers(CANDIDATES)
    .select("userId", F.explode("recommendations").alias("rec"))
    .select("userId", F.col("rec.movieId").alias("movieId"), F.col("rec.rating").alias("pred")))
unseen = candidates.join(ratings.select("userId", "movieId"), ["userId", "movieId"], "left_anti")
rank_win = Window.partitionBy("userId").orderBy(F.desc("pred"))
recs = (unseen.withColumn("rk", F.row_number().over(rank_win))
              .filter(F.col("rk") <= TOP_N)
              .join(F.broadcast(movies), "movieId")
              .groupBy("userId")
              .agg(F.sort_array(F.collect_list(F.struct(
                    "rk", "movieId", "clean_title", "year", "genres",
                    F.round(F.least(F.col("pred"), F.lit(5.0)), 3).alias("predicted_rating"),
                    F.round("pred", 3).alias("raw_score")))).alias("recs")))
recs.write.mode("overwrite").parquet(RECS_OUT)

# -------------------------------------------------------- 3. Quality
banner("3. Recommendation coverage and quality checks")
saved = spark.read.parquet(RECS_OUT)
n_users = saved.count()
total_users = ratings.select("userId").distinct().count()
full = saved.filter(F.size("recs") == TOP_N).count()
flat = saved.select(F.explode("recs").alias("r")).select("r.movieId").join(movie_counts, "movieId")
distinct_recommended = flat.select("movieId").distinct().count()
median_pop = flat.approxQuantile("n_ratings", [0.5], 0.01)[0]
print(f"Users with recommendations     : {n_users:,} of {total_users:,}")
print(f"Users with a full top-{TOP_N}        : {full:,}")
print(f"Distinct movies recommended    : {distinct_recommended:,} of {n_movies:,} eligible "
      f"({100 * distinct_recommended / n_movies:.1f}% catalog coverage)")
print(f"Median popularity of a rec     : {median_pop:,.0f} ratings")

# ------------------------------------------------------- 4. Examples
banner("4. Examples: what users loved vs what ALS recommends")
for uid in (1, 100, 5000):
    print(f"\nUser {uid} - top-rated movies:")
    (ratings.filter(F.col("userId") == uid).join(movies, "movieId")
            .orderBy(F.desc("rating"), "clean_title")
            .select("rating", "clean_title", "genres").show(6, truncate=55))
    print(f"User {uid} - ALS recommendations:")
    (saved.filter(F.col("userId") == uid).select(F.explode("recs").alias("r"))
          .select("r.rk", "r.predicted_rating", "r.clean_title", "r.year", "r.genres")
          .show(10, truncate=55))

banner("PHASE 9 (RECOMMENDATIONS) COMPLETE")
spark.stop()
