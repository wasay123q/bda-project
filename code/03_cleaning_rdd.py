"""Phase 5 (Stage 3, RDD part): RDD transformations and actions on raw HDFS data."""
import csv
from operator import add
from pyspark import StorageLevel
from pyspark.sql import SparkSession

RAW = "hdfs:///bda_project/movielens/raw"
OUT = "hdfs:///bda_project/movielens/clean/rdd"

spark = SparkSession.builder.appName("BDA-Stage3-RDD").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("WARN")


def banner(text):
    print("\n" + "=" * 70 + "\n" + text + "\n" + "=" * 70, flush=True)


def parse_rating(line):
    """Parse one CSV line into (userId, movieId, rating, timestamp); None if invalid."""
    parts = line.split(",")
    if len(parts) != 4:
        return None
    try:
        user, movie = int(parts[0]), int(parts[1])
        rating, ts = float(parts[2]), int(parts[3])
    except ValueError:
        return None
    if not (0.5 <= rating <= 5.0 and (rating * 2).is_integer()):
        return None
    return (user, movie, rating, ts)


# --------------------------------------------- 1. Parse and validate
banner("1. Load raw ratings.csv as an RDD and validate every line")
lines = sc.textFile(f"{RAW}/ratings/ratings.csv", minPartitions=12)
header = lines.first()
print(f"Header     : {header}")
print(f"Partitions : {lines.getNumPartitions()}")

parsed = lines.filter(lambda l: l != header).map(parse_rating)        # transformations
valid = parsed.filter(lambda x: x is not None)                        # transformation
valid.persist(StorageLevel.MEMORY_AND_DISK)

n_lines = lines.count() - 1                                           # action
n_valid = valid.count()                                               # action
print(f"Data lines   : {n_lines:,}")
print(f"Valid rows   : {n_valid:,}")
print(f"Invalid rows : {n_lines - n_valid:,}")
print("First 3 parsed records:", valid.take(3))                       # action

# ------------------------------------------ 2. Rating distribution
banner("2. Rating distribution: map -> reduceByKey -> sortByKey -> collect")
dist = (valid.map(lambda x: (x[2], 1))
             .reduceByKey(add)
             .sortByKey()
             .collect())
for rating, count in dist:
    print(f"  {rating:>4}  {count:>10,}  {count / n_valid * 100:5.2f}%")

# --------------------------------------------- 3. Ratings per user
banner("3. Ratings per user: map -> reduceByKey -> stats / takeOrdered")
per_user = valid.map(lambda x: (x[0], 1)).reduceByKey(add)
s = per_user.values().stats()
print(f"Users            : {s.count():,}")
print(f"Mean per user    : {s.mean():.1f}")
print(f"Min / Max        : {int(s.min())} / {int(s.max()):,}")
print("Top 5 most active users (userId, ratings):")
for uid, n in per_user.takeOrdered(5, key=lambda kv: -kv[1]):
    print(f"  {uid:>7}  {n:>7,}")

# ---------------------------------------- 4. Genre counts (flatMap)
banner("4. Movies per genre: flatMap -> map -> reduceByKey -> sortBy")
movie_lines = sc.textFile(f"{RAW}/movies/movies.csv")
m_header = movie_lines.first()
movies = (movie_lines.filter(lambda l: l != m_header)
                     .mapPartitions(lambda it: csv.reader(it)))   # handles quoted titles
genre_counts = (movies.flatMap(lambda row: row[2].split("|"))
                      .filter(lambda g: g != "(no genres listed)")
                      .map(lambda g: (g, 1))
                      .reduceByKey(add)
                      .sortBy(lambda kv: -kv[1]))
for genre, n in genre_counts.collect():
    print(f"  {genre:<12} {n:>6,} movies")

genre_df = spark.createDataFrame(genre_counts, ["genre", "num_movies"])  # RDD -> DataFrame
(genre_df.coalesce(1).write.mode("overwrite")
         .option("header", True).csv(f"{OUT}/genre_movie_counts"))
print(f"Saved -> {OUT}/genre_movie_counts")

# -------------------------------- 5. Average rating per genre (join)
banner("5. Average rating per genre: reduceByKey -> join -> reduceByKey")
movie_sums = (valid.map(lambda x: (x[1], (x[2], 1)))
                   .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])))
movie_genre = movies.flatMap(
    lambda row: [(int(row[0]), g) for g in row[2].split("|")
                 if g != "(no genres listed)"])
genre_avg = (movie_genre.join(movie_sums)                       # (movieId, (genre, (sum, n)))
                        .map(lambda kv: (kv[1][0], kv[1][1]))
                        .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
                        .mapValues(lambda v: (round(v[0] / v[1], 3), v[1]))
                        .sortBy(lambda kv: -kv[1][1]))
print(f"  {'genre':<12} {'avg':>6} {'ratings':>12}")
for genre, (avg, n) in genre_avg.collect():
    print(f"  {genre:<12} {avg:>6} {n:>12,}")
print("\nCross-check: these values should match Spark SQL Q1 from Phase 4 "
      "(e.g. Drama 3.677 / 10,962,833).")

valid.unpersist()
banner("PHASE 5 (RDD) COMPLETE")
spark.stop()
