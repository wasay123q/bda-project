"""Stage 4 (Spark SQL) + EDA: exploratory analysis and Spark SQL queries S1-S5 on cleaned Parquet.

Each query is labelled with the research question it answers (RQ1-RQ3, see README).
"""
import os
from pathlib import Path
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter
from pyspark.sql import SparkSession, functions as F

CLEAN = "hdfs:///bda_project/movielens/clean"
PROJECT = Path(__file__).resolve().parents[1]     # project folder (parent of code/)
CHARTS = str(PROJECT / "charts")
RESULTS = str(PROJECT / "results")
os.makedirs(CHARTS, exist_ok=True)
os.makedirs(RESULTS, exist_ok=True)
pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 30)

# Chart style: validated reference palette, light surface
BLUE = "#2a78d6"
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300"]
INK, INK2, GRID, SURFACE = "#0b0b0b", "#52514e", "#e4e3df", "#fcfcfb"
plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE,
    "savefig.facecolor": SURFACE, "axes.edgecolor": GRID,
    "axes.labelcolor": INK2, "axes.titlecolor": INK, "axes.titlesize": 12,
    "axes.titleweight": "bold", "axes.titlelocation": "left",
    "xtick.color": INK2, "ytick.color": INK2, "axes.grid": True,
    "axes.grid.axis": "y", "axes.axisbelow": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.spines.top": False, "axes.spines.right": False,
    "axes.spines.left": False, "font.size": 10, "legend.frameon": False,
})
compact = FuncFormatter(
    lambda v, _: f"{v/1e6:.2f}".rstrip("0").rstrip(".") + "M" if abs(v) >= 1e6
    else (f"{v/1e3:.0f}K" if abs(v) >= 1e3 else f"{v:g}"))


def banner(text):
    print("\n" + "=" * 70 + "\n" + text + "\n" + "=" * 70, flush=True)


def save_chart(fig, name):
    fig.tight_layout()
    path = f"{CHARTS}/{name}.png"
    fig.savefig(path, dpi=150)
    plt.close(fig)
    print(f"  chart -> {path}")


def save_table(pdf, name):
    path = f"{RESULTS}/{name}.csv"
    pdf.to_csv(path, index=False)
    print(f"  table -> {path}")


def run_sql(title, query, max_rows=40):
    banner(title)
    print(query.strip() + "\n")
    pdf = spark.sql(query).toPandas()
    print(pdf.head(max_rows).to_string(index=False))
    if len(pdf) > max_rows:
        print(f"... ({len(pdf)} rows total)")
    return pdf


spark = (SparkSession.builder
         .appName("BDA-Phase4-EDA-SQL")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

ratings = (spark.read.parquet(f"{CLEAN}/ratings")
           .select("userId", "movieId", "rating", "rating_year")
           .persist())
movies = spark.read.parquet(f"{CLEAN}/movies").persist()
ratings.createOrReplaceTempView("ratings")
movies.createOrReplaceTempView("movies")
spark.sql("CACHE TABLE movie_genres AS "
          "SELECT movieId, explode(genres_array) AS genre FROM movies")

# ------------------------------------------------------------- Overview
banner("DATASET OVERVIEW")
n_ratings = ratings.count()
n_users = ratings.select("userId").distinct().count()
n_movies = movies.count()
n_rated = ratings.select("movieId").distinct().count()
sparsity = 1 - n_ratings / (n_users * n_rated)
print(f"Ratings              : {n_ratings:,}")
print(f"Users                : {n_users:,}")
print(f"Movies (catalog)     : {n_movies:,}")
print(f"Movies with ratings  : {n_rated:,}")
print(f"User-movie matrix    : {sparsity*100:.3f}% empty (sparsity)")

# ------------------------------------------------ 4.1 Rating distribution
banner("EDA-1 (RQ1)  Rating value distribution")
dist = ratings.groupBy("rating").count().orderBy("rating").toPandas()
dist["share_pct"] = (dist["count"] / n_ratings * 100).round(2)
mean_r, std_r, med_r = ratings.select(
    F.mean("rating"), F.stddev("rating"),
    F.expr("percentile_approx(rating, 0.5)")).first()
print(dist.to_string(index=False))
half = dist.loc[dist["rating"] % 1 == 0.5, "count"].sum() / n_ratings * 100
print(f"\nmean = {mean_r:.3f}   median = {med_r}   std dev = {std_r:.3f}")
print(f"Half-star ratings = {half:.1f}% of all ratings")
save_table(dist, "4_1_rating_distribution")

fig, ax = plt.subplots(figsize=(8, 4.5))
ax.bar(dist["rating"].astype(str), dist["count"], color=BLUE, width=0.72)
top = dist.loc[dist["count"].idxmax()]
ax.annotate(f"{top['share_pct']:.1f}%", (str(top["rating"]), top["count"]),
            textcoords="offset points", xytext=(0, 4), ha="center", color=INK)
ax.yaxis.set_major_formatter(compact)
ax.set_title(f"Rating distribution (mean {mean_r:.2f}, median {med_r})")
ax.set_xlabel("Rating")
ax.set_ylabel("Number of ratings")
save_chart(fig, "01_rating_distribution")

# ---------------------------------------------------- 4.2 Yearly volume
yearly = run_sql("EDA-2 (RQ1)  Ratings volume and average rating per year", """
SELECT rating_year,
       COUNT(*)               AS num_ratings,
       ROUND(AVG(rating), 3)  AS avg_rating,
       COUNT(DISTINCT userId) AS active_users
FROM ratings
GROUP BY rating_year
ORDER BY rating_year
""")
save_table(yearly, "4_2_yearly_volume")

y = yearly[yearly["rating_year"] >= 1996]
fig, (a1, a2) = plt.subplots(2, 1, figsize=(10, 6.5), sharex=True,
                             gridspec_kw={"height_ratios": [3, 2]})
a1.bar(y["rating_year"], y["num_ratings"], color=BLUE, width=0.75)
a1.yaxis.set_major_formatter(compact)
a1.set_title("Ratings per year (1996-2019; 1995 has only 3 ratings, omitted)")
a1.set_ylabel("Ratings")
a2.plot(y["rating_year"], y["avg_rating"], color=BLUE, lw=2, marker="o", ms=5)
a2.set_title("Average rating per year")
a2.set_ylabel("Avg rating")
a2.set_xlabel("Year rated")
save_chart(fig, "02_yearly_volume_and_avg")

# ------------------------------------------------------ 4.3 Long tail
banner("EDA-3 (RQ2/RQ3)  Long-tail movie popularity")
per_movie = (ratings.groupBy("movieId").count().toPandas()
             .sort_values("count", ascending=False).reset_index(drop=True))
counts = per_movie["count"].to_numpy()
cum_share = counts.cumsum() / counts.sum()


def top_share(p):
    return cum_share[max(int(len(counts) * p) - 1, 0)] * 100


tail = pd.DataFrame([
    ("movies_in_catalog", n_movies),
    ("movies_with_ratings", len(counts)),
    ("movies_never_rated", n_movies - len(counts)),
    ("top_1pct_movies_share_of_ratings_pct", round(top_share(0.01), 2)),
    ("top_10pct_movies_share_of_ratings_pct", round(top_share(0.10), 2)),
    ("median_ratings_per_movie", int(np.median(counts))),
    ("movies_with_lt_10_ratings", int((counts < 10).sum())),
    ("movies_with_exactly_1_rating", int((counts == 1).sum())),
    ("max_ratings_single_movie", int(counts[0])),
], columns=["metric", "value"])
print(tail.to_string(index=False))
save_table(tail, "4_3_long_tail")

fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 4.5))
rank = np.arange(1, len(counts) + 1)
a1.plot(rank, counts, color=BLUE, lw=2)
a1.set_xscale("log")
a1.set_yscale("log")
a1.grid(True, axis="both")
a1.set_title("Ratings per movie by popularity rank")
a1.set_xlabel("Movie rank (log scale)")
a1.set_ylabel("Ratings (log scale)")
a2.plot(rank / len(counts) * 100, cum_share * 100, color=BLUE, lw=2)
a2.axvline(10, color=INK2, lw=1, ls="--")
a2.annotate(f"Top 10% of movies\n= {top_share(0.10):.1f}% of ratings",
            (10, top_share(0.10)), xytext=(30, 55), color=INK,
            arrowprops=dict(arrowstyle="-", color=INK2, lw=1))
a2.set_xlim(0, 100)
a2.set_ylim(0, 101)
a2.grid(True, axis="both")
a2.set_title("Cumulative share of all ratings")
a2.set_xlabel("% of movies (most-rated first)")
a2.set_ylabel("% of ratings")
save_chart(fig, "03_long_tail")

# --------------------------------------------------- 4.4 User activity
banner("EDA-4 (RQ1)  User activity")
per_user = (ratings.groupBy("userId")
            .agg(F.count("*").alias("n"), F.avg("rating").alias("avg_rating"))
            .toPandas())
desc = per_user["n"].describe(percentiles=[.25, .5, .75, .9, .99]).round(1)
print("Ratings per user:")
print(desc.to_string())
save_table(desc.reset_index().rename(columns={"index": "stat", "n": "value"}),
           "4_4_user_activity")

fig, ax = plt.subplots(figsize=(8, 4.5))
bins = np.logspace(np.log10(per_user["n"].min()),
                   np.log10(per_user["n"].max()), 45)
ax.hist(per_user["n"], bins=bins, color=BLUE, edgecolor=SURFACE, linewidth=1)
ax.set_xscale("log")
med = per_user["n"].median()
ax.axvline(med, color=INK, lw=1, ls="--")
ax.annotate(f"median {med:.0f}", (med, ax.get_ylim()[1] * 0.92),
            xytext=(6, 0), textcoords="offset points", color=INK)
ax.yaxis.set_major_formatter(compact)
ax.set_title(f"Ratings per user ({len(per_user):,} users)")
ax.set_xlabel("Ratings per user (log scale)")
ax.set_ylabel("Users")
save_chart(fig, "04_user_activity")

# ------------------------------------------------- Stage 5: Spark SQL
genre = run_sql("S1 (RQ2)  Ratings volume and average rating per genre", """
SELECT g.genre,
       COUNT(*)                  AS num_ratings,
       ROUND(AVG(r.rating), 3)   AS avg_rating,
       COUNT(DISTINCT r.movieId) AS rated_movies
FROM ratings r
JOIN movie_genres g ON r.movieId = g.movieId
GROUP BY g.genre
ORDER BY num_ratings DESC
""")
save_table(genre, "5_q1_genre_stats")

g = genre.sort_values("num_ratings")
fig, ax = plt.subplots(figsize=(8, 6.5))
ax.barh(g["genre"], g["num_ratings"], color=BLUE, height=0.72)
ax.grid(False)
ax.grid(True, axis="x")
ax.xaxis.set_major_formatter(compact)
ax.set_title("Ratings volume by genre")
ax.set_xlabel("Ratings (a multi-genre movie counts in each genre)")
save_chart(fig, "05_genre_volume")

g = genre.sort_values("avg_rating")
fig, ax = plt.subplots(figsize=(8, 6.5))
ax.scatter(g["avg_rating"], g["genre"], s=64, color=BLUE, zorder=3)
ax.axvline(mean_r, color=INK2, lw=1, ls="--")
ax.annotate(f"overall mean {mean_r:.2f}", (mean_r, 0), xytext=(4, -2),
            textcoords="offset points", color=INK2)
ax.grid(False)
ax.grid(True, axis="both")
ax.set_title("Average rating by genre")
ax.set_xlabel("Average rating")
save_chart(fig, "06_genre_avg_rating")

most = run_sql("S2 (RQ2)  Top 20 most-rated movies", """
SELECT m.clean_title AS title, m.year,
       COUNT(*)                AS num_ratings,
       ROUND(AVG(r.rating), 2) AS avg_rating
FROM ratings r
JOIN movies m ON r.movieId = m.movieId
GROUP BY m.movieId, m.clean_title, m.year
ORDER BY num_ratings DESC
LIMIT 20
""")
save_table(most, "5_q2_most_rated")

best = run_sql("S3 (RQ2)  Top 20 highest-rated movies (>= 1000 ratings)", """
SELECT m.clean_title AS title, m.year,
       COUNT(*)                AS num_ratings,
       ROUND(AVG(r.rating), 3) AS avg_rating
FROM ratings r
JOIN movies m ON r.movieId = m.movieId
GROUP BY m.movieId, m.clean_title, m.year
HAVING COUNT(*) >= 1000
ORDER BY avg_rating DESC, num_ratings DESC
LIMIT 20
""")
save_table(best, "5_q3_top_rated")

trend = run_sql("S4 (RQ2)  Genre share of ratings per year", """
WITH gy AS (
  SELECT r.rating_year, g.genre
  FROM ratings r
  JOIN movie_genres g ON r.movieId = g.movieId
  WHERE r.rating_year >= 1996
),
totals AS (
  SELECT rating_year, COUNT(*) AS total FROM gy GROUP BY rating_year
)
SELECT gy.rating_year, gy.genre,
       ROUND(100.0 * COUNT(*) / MAX(t.total), 2) AS share_pct
FROM gy
JOIN totals t ON gy.rating_year = t.rating_year
GROUP BY gy.rating_year, gy.genre
ORDER BY gy.rating_year, share_pct DESC
""", max_rows=10)
save_table(trend, "5_q4_genre_share_by_year")

top6 = genre["genre"].head(6).tolist()
pv = (trend[trend["genre"].isin(top6)]
      .pivot(index="rating_year", columns="genre", values="share_pct")[top6])
print("\nTop-6 genres, % share by year:")
print(pv.to_string())

fig, ax = plt.subplots(figsize=(10, 5))
for color, name in zip(SERIES, top6):
    ax.plot(pv.index, pv[name], color=color, lw=2, label=name)
ax.legend(loc="center left", bbox_to_anchor=(1.0, 0.5))
ax.set_title("Share of yearly ratings by genre (top 6 genres)")
ax.set_ylabel("% of genre-tagged ratings")
ax.set_xlabel("Year rated")
save_chart(fig, "07_genre_share_trend")

decade = run_sql("S5 (RQ1)  Average rating by movie release decade", """
SELECT CAST(FLOOR(m.year / 10) * 10 AS INT) AS decade,
       COUNT(DISTINCT m.movieId)            AS movies,
       COUNT(*)                             AS num_ratings,
       ROUND(AVG(r.rating), 3)              AS avg_rating
FROM ratings r
JOIN movies m ON r.movieId = m.movieId
WHERE m.year IS NOT NULL
GROUP BY CAST(FLOOR(m.year / 10) * 10 AS INT)
HAVING COUNT(*) >= 1000
ORDER BY decade
""")
save_table(decade, "5_q5_decade_avg_rating")

fig, ax = plt.subplots(figsize=(9, 4.5))
ax.plot(decade["decade"].astype(str) + "s", decade["avg_rating"],
        color=BLUE, lw=2, marker="o", ms=6)
ax.set_title("Average rating by release decade (decades with >= 1,000 ratings)")
ax.set_xlabel("Release decade")
ax.set_ylabel("Average rating")
save_chart(fig, "08_decade_avg_rating")

banner("STAGE 4 (SPARK SQL) COMPLETE")
print(f"Charts  : {CHARTS}")
print(f"Results : {RESULTS}")
spark.stop()
