"""Phase 10 (Stage 7): association rule mining on genres with FP-Growth."""
from pathlib import Path
import pandas as pd
from pyspark.ml.fpm import FPGrowth
from pyspark.sql import SparkSession, functions as F

CLEAN = "hdfs:///bda_project/movielens/clean"
PROJECT = Path(__file__).resolve().parents[1]     # project folder (parent of code/)
RESULTS = str(PROJECT / "results")
Path(RESULTS).mkdir(exist_ok=True)
MIN_GENRE_RATINGS = 5      # user needs >= 5 ratings in a genre to judge it
TASTE_MARGIN = 0.25        # genre avg must beat the user's overall avg by this much

spark = SparkSession.builder.appName("BDA-Phase10-FPGrowth").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


def banner(text):
    print("\n" + "=" * 70 + "\n" + text + "\n" + "=" * 70, flush=True)


def mine(baskets, min_support, min_confidence, label, csv_name, top=15):
    """Run FP-Growth, print item frequencies and the top rules by lift, save rules to CSV."""
    n = baskets.count()
    print(f"Baskets: {n:,}   minSupport={min_support}   minConfidence={min_confidence}")
    model = FPGrowth(itemsCol="items", minSupport=min_support,
                     minConfidence=min_confidence).fit(baskets)

    singles = (model.freqItemsets.filter(F.size("items") == 1)
               .select(F.col("items")[0].alias("genre"),
                       F.round(F.col("freq") / n, 3).alias("support"))
               .orderBy(F.desc("support")))
    print(f"\nFrequent single genres ({label}):")
    singles.show(25, truncate=False)
    n_sets = model.freqItemsets.count()
    print(f"Frequent itemsets found: {n_sets:,}")

    rules = (model.associationRules
             .filter(F.col("lift") > 1.0)
             .select(F.concat_ws(", ", F.sort_array("antecedent")).alias("antecedent"),
                     F.concat_ws(", ", "consequent").alias("consequent"),
                     F.round("support", 4).alias("support"),
                     F.round("confidence", 3).alias("confidence"),
                     F.round("lift", 3).alias("lift"))
             .orderBy(F.desc("lift"), F.desc("confidence")))
    pdf = rules.toPandas()
    print(f"Rules with lift > 1: {len(pdf):,}\n")
    print(f"Top {top} rules by lift ({label}):")
    print(pdf.head(top).to_string(index=False))
    pdf.to_csv(f"{RESULTS}/{csv_name}", index=False)
    print(f"\nAll rules saved -> {RESULTS}/{csv_name}")
    return pdf


ratings = spark.read.parquet(f"{CLEAN}/ratings").select("userId", "movieId", "rating")
movies = spark.read.parquet(f"{CLEAN}/movies").select("movieId", "genres_array")

# ------------------------------------------------ A. Movie genre baskets
banner("A. Movie-level baskets: which genres are combined in the same film?")
movie_baskets = (movies.filter(F.size("genres_array") >= 1)
                 .select(F.array_distinct("genres_array").alias("items")))
mine(movie_baskets, min_support=0.01, min_confidence=0.3,
     label="movies", csv_name="7_movie_genre_rules.csv")

# ---------------------------------------------- B. User taste baskets
banner("B. User-taste baskets: genres each user rates above their own average")
user_avg = ratings.groupBy("userId").agg(F.avg("rating").alias("u_avg"))
movie_genre = movies.select("movieId", F.explode("genres_array").alias("genre"))
user_genre = (ratings.join(F.broadcast(movie_genre), "movieId")
              .groupBy("userId", "genre")
              .agg(F.count("*").alias("n"), F.avg("rating").alias("g_avg")))
taste_baskets = (user_genre.join(user_avg, "userId")
                 .filter((F.col("n") >= MIN_GENRE_RATINGS) &
                         (F.col("g_avg") >= F.col("u_avg") + TASTE_MARGIN))
                 .groupBy("userId").agg(F.collect_set("genre").alias("items"))
                 .cache())
total_users = user_avg.count()
print(f"Users with at least one 'above-own-average' genre: "
      f"{taste_baskets.count():,} of {total_users:,}")
print("Basket size distribution (genres per user):")
(taste_baskets.groupBy(F.size("items").alias("genres_in_basket")).count()
              .orderBy("genres_in_basket").show(25))
mine(taste_baskets, min_support=0.03, min_confidence=0.3,
     label="user taste", csv_name="7_user_taste_rules.csv")

banner("PHASE 10 (FP-GROWTH) COMPLETE")
spark.stop()
