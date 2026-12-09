"""Phase 3 (Stage 3): schema enforcement, cleaning, and Parquet storage."""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, IntegerType,
                               DoubleType, LongType, StringType)

RAW = "hdfs:///bda_project/movielens/raw"
CLEAN = "hdfs:///bda_project/movielens/clean"

spark = (SparkSession.builder
         .appName("BDA-Phase3-Cleaning")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")


def banner(text):
    print("\n" + "=" * 70 + "\n" + text + "\n" + "=" * 70, flush=True)


# ---------------------------------------------------------------- 1. Read
ratings_schema = StructType([
    StructField("userId", IntegerType(), True),
    StructField("movieId", IntegerType(), True),
    StructField("rating", DoubleType(), True),
    StructField("timestamp", LongType(), True),
])
movies_schema = StructType([
    StructField("movieId", IntegerType(), True),
    StructField("title", StringType(), True),
    StructField("genres", StringType(), True),
])

banner("1. Read raw CSVs from HDFS with explicit StructType schemas")
ratings_raw = spark.read.csv(f"{RAW}/ratings/ratings.csv", header=True,
                             schema=ratings_schema, mode="PERMISSIVE")
movies_raw = spark.read.csv(f"{RAW}/movies/movies.csv", header=True,
                            schema=movies_schema, mode="PERMISSIVE",
                            quote='"', escape='"')
ratings_raw.printSchema()
movies_raw.printSchema()

ratings_raw.persist()
n_ratings_raw = ratings_raw.count()
n_movies_raw = movies_raw.count()
print(f"Raw ratings rows : {n_ratings_raw:,}")
print(f"Raw movies rows  : {n_movies_raw:,}")

# ------------------------------------------------------ 2. Quality checks
banner("2. Data quality checks - ratings")
print("Null count per column:")
ratings_raw.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                    for c in ratings_raw.columns]).show()

valid_rating = ((F.col("rating") >= 0.5) & (F.col("rating") <= 5.0)
                & ((F.col("rating") * 2) == F.floor(F.col("rating") * 2)))
n_invalid = ratings_raw.filter(~valid_rating).count()
n_distinct_pairs = ratings_raw.dropDuplicates(["userId", "movieId"]).count()
n_dupes = n_ratings_raw - n_distinct_pairs
print(f"Ratings outside 0.5-5.0 / not in 0.5 steps : {n_invalid:,}")
print(f"Duplicate (userId, movieId) pairs          : {n_dupes:,}")

banner("2b. Data quality checks - movies")
print("Null count per column:")
movies_raw.select([F.sum(F.col(c).isNull().cast("int")).alias(c)
                   for c in movies_raw.columns]).show()
n_no_genre = movies_raw.filter(F.col("genres") == "(no genres listed)").count()
print(f"Movies with '(no genres listed)' : {n_no_genre:,}")

# ------------------------------------------------------------ 3. Clean
banner("3. Clean and transform")
movies_clean = (movies_raw
    .dropna(subset=["movieId", "title"])
    .dropDuplicates(["movieId"])
    .withColumn("title", F.trim("title"))
    .withColumn("year_str", F.regexp_extract("title", r"\((\d{4})\)\s*$", 1))
    .withColumn("year", F.when(F.col("year_str") == "", None)
                         .otherwise(F.col("year_str").cast("int")))
    .withColumn("clean_title",
                F.trim(F.regexp_replace("title", r"\s*\(\d{4}\)\s*$", "")))
    .withColumn("genres_array",
                F.when(F.col("genres") == "(no genres listed)",
                       F.array().cast("array<string>"))
                 .otherwise(F.split("genres", r"\|")))
    .withColumn("num_genres", F.size("genres_array"))
    .select("movieId", "title", "clean_title", "year",
            "genres", "genres_array", "num_genres"))

ratings_clean = (ratings_raw
    .dropna()
    .filter(valid_rating)
    .dropDuplicates(["userId", "movieId"])
    .withColumn("rating_ts", F.timestamp_seconds("timestamp"))
    .withColumn("rating_year", F.year("rating_ts")))

n_orphans = ratings_clean.join(movies_clean.select("movieId"),
                               "movieId", "left_anti").count()
print(f"Ratings referencing unknown movieId : {n_orphans:,}")

ratings_final = (ratings_clean
    .join(movies_clean.select("movieId"), "movieId", "left_semi")
    .select("userId", "movieId", "rating", "timestamp",
            "rating_ts", "rating_year"))

# ------------------------------------------------------------ 4. Write
banner("4. Write Parquet to HDFS")
(ratings_final.repartition("rating_year")
    .write.mode("overwrite").partitionBy("rating_year")
    .parquet(f"{CLEAN}/ratings"))
print(f"Wrote {CLEAN}/ratings  (partitioned by rating_year)")

(movies_clean.coalesce(1)
    .write.mode("overwrite").parquet(f"{CLEAN}/movies"))
print(f"Wrote {CLEAN}/movies")
ratings_raw.unpersist()

# ----------------------------------------------------------- 5. Verify
banner("5. Verify by reading Parquet back")
r = spark.read.parquet(f"{CLEAN}/ratings")
m = spark.read.parquet(f"{CLEAN}/movies")
r.printSchema()
m.printSchema()
n_r, n_m = r.count(), m.count()

print("Sample ratings:")
r.orderBy("userId", "movieId").show(5, truncate=False)
print("Sample movies:")
m.show(5, truncate=False)
print("Ratings per year (partition check):")
r.groupBy("rating_year").count().orderBy("rating_year").show(40)

banner("SUMMARY")
print(f"{'':28}{'raw':>14}{'clean':>14}{'removed':>12}")
print(f"{'ratings':28}{n_ratings_raw:>14,}{n_r:>14,}{n_ratings_raw - n_r:>12,}")
print(f"{'movies':28}{n_movies_raw:>14,}{n_m:>14,}{n_movies_raw - n_m:>12,}")
print(f"  invalid rating values : {n_invalid:,}")
print(f"  duplicate pairs       : {n_dupes:,}")
print(f"  orphan movieIds       : {n_orphans:,}")
print(f"  movies w/o genres     : {n_no_genre:,} (kept, empty genres_array)")

spark.stop()
