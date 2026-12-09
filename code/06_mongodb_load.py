"""Phase 7 (Stage 5): build movie and user documents in Spark and load them into MongoDB."""
import json
from pymongo import MongoClient, ASCENDING, DESCENDING
from pyspark.sql import SparkSession, Window, functions as F

CLEAN = "hdfs:///bda_project/movielens/clean"
MONGO_URI = "mongodb://localhost:27017"
DB_NAME = "movielens"

spark = SparkSession.builder.appName("BDA-Phase7-MongoDB-Load").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def banner(text):
    print("\n" + "=" * 70 + "\n" + text + "\n" + "=" * 70, flush=True)


def load(df, collection, batch_size=5000):
    """Stream a DataFrame to the driver in partitions and bulk-insert it into MongoDB."""
    coll = db[collection]
    coll.drop()
    batch, total = [], 0
    for row in df.toLocalIterator():
        batch.append(row.asDict(recursive=True))
        if len(batch) == batch_size:
            coll.insert_many(batch, ordered=False)
            total += len(batch)
            batch = []
    if batch:
        coll.insert_many(batch, ordered=False)
        total += len(batch)
    print(f"Loaded {total:,} documents into {DB_NAME}.{collection}")
    return coll


ratings = (spark.read.parquet(f"{CLEAN}/ratings")
           .select("userId", "movieId", "rating", "rating_year"))
movies = spark.read.parquet(f"{CLEAN}/movies")

client = MongoClient(MONGO_URI)
db = client[DB_NAME]

# ------------------------------------------------------- movie documents
banner("1. Build movie documents (embedded genres array + nested stats)")
movie_stats = ratings.groupBy("movieId").agg(
    F.count("*").alias("num_ratings"),
    F.round(F.avg("rating"), 3).alias("avg_rating"),
    F.round(F.stddev_pop("rating"), 3).alias("rating_stddev"),
    F.min("rating_year").alias("first_rated_year"),
    F.max("rating_year").alias("last_rated_year"))

movie_docs = (movies.join(movie_stats, "movieId", "left")
    .select(F.col("movieId").alias("_id"),
            "movieId", "title", "clean_title", "year",
            F.col("genres_array").alias("genres"),
            F.struct(F.coalesce("num_ratings", F.lit(0)).alias("num_ratings"),
                     "avg_rating", "rating_stddev",
                     "first_rated_year", "last_rated_year").alias("stats")))

movies_coll = load(movie_docs, "movies")
movies_coll.create_index([("genres", ASCENDING)])
movies_coll.create_index([("stats.avg_rating", DESCENDING)])
movies_coll.create_index([("stats.num_ratings", DESCENDING)])
movies_coll.create_index([("year", ASCENDING)])
print("Indexes:", sorted(movies_coll.index_information().keys()))

# -------------------------------------------------------- user documents
banner("2. Build user documents (stats, segment, top-3 favourite genres)")
user_stats = ratings.groupBy("userId").agg(
    F.count("*").alias("num_ratings"),
    F.round(F.avg("rating"), 3).alias("avg_rating"),
    F.min("rating_year").alias("first_year"),
    F.max("rating_year").alias("last_year"))

movie_genre = movies.select("movieId", F.explode("genres_array").alias("genre"))
liked_genre = (ratings.filter(F.col("rating") >= 4.0)
               .join(F.broadcast(movie_genre), "movieId")
               .groupBy("userId", "genre").count())
rank_win = Window.partitionBy("userId").orderBy(F.desc("count"), "genre")
favourites = (liked_genre
    .withColumn("rk", F.row_number().over(rank_win))
    .filter(F.col("rk") <= 3)
    .groupBy("userId")
    .agg(F.sort_array(F.collect_list(F.struct("rk", "genre"))).alias("ranked"))
    .select("userId", F.col("ranked.genre").alias("favourite_genres")))

segment = (F.when(F.col("num_ratings") < 50, "1. light (20-49)")
            .when(F.col("num_ratings") < 200, "2. medium (50-199)")
            .when(F.col("num_ratings") < 1000, "3. heavy (200-999)")
            .otherwise("4. super (1000+)"))

user_docs = (user_stats.join(favourites, "userId", "left")
    .select(F.col("userId").alias("_id"), "userId",
            segment.alias("segment"),
            F.struct("num_ratings", "avg_rating",
                     "first_year", "last_year").alias("stats"),
            F.coalesce("favourite_genres",
                       F.array().cast("array<string>")).alias("favourite_genres")))

users_coll = load(user_docs, "users")
users_coll.create_index([("segment", ASCENDING)])
users_coll.create_index([("favourite_genres", ASCENDING)])
print("Indexes:", sorted(users_coll.index_information().keys()))

# ---------------------------------------------------------------- verify
banner("3. Verify")
print(f"movies : {movies_coll.count_documents({}):,} documents")
print(f"users  : {users_coll.count_documents({}):,} documents")
print("\nSample movie document:")
print(json.dumps(movies_coll.find_one({"_id": 1}), indent=2))
print("\nSample user document:")
print(json.dumps(users_coll.find_one({"_id": 1}), indent=2))

client.close()
banner("PHASE 7 LOAD COMPLETE")
spark.stop()
