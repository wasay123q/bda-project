-- Phase 6 (Stage 4, HiveQL): Hive external tables over the cleaned Parquet + analytical queries

-- Session settings: MapReduce environment and memory for Hive jobs on YARN
SET yarn.app.mapreduce.am.env=HADOOP_MAPRED_HOME=/home/hadoop/hadoop;
SET mapreduce.map.env=HADOOP_MAPRED_HOME=/home/hadoop/hadoop;
SET mapreduce.reduce.env=HADOOP_MAPRED_HOME=/home/hadoop/hadoop;
SET mapreduce.map.memory.mb=1024;
SET mapreduce.map.java.opts=-Xmx820m;
SET mapreduce.reduce.memory.mb=1024;
SET mapreduce.reduce.java.opts=-Xmx820m;
SET hive.strict.checks.cartesian.product=false;
SET hive.auto.convert.join=false;   -- Hive 4 map-join local task is broken on MR; use shuffle join

-- ------------------------------------------------------------- Tables
CREATE DATABASE IF NOT EXISTS movielens;
USE movielens;

-- EXTERNAL: Hive only stores the table definition; data stays in HDFS
DROP TABLE IF EXISTS ratings;
CREATE EXTERNAL TABLE ratings (
  userid      INT,
  movieid     INT,
  rating      DOUBLE,
  `timestamp` BIGINT
)
PARTITIONED BY (rating_year INT)
STORED AS PARQUET
LOCATION '/bda_project/movielens/clean/ratings';

MSCK REPAIR TABLE ratings;   -- register the 25 rating_year=YYYY partition folders

DROP TABLE IF EXISTS movies;
CREATE EXTERNAL TABLE movies (
  movieid      INT,
  title        STRING,
  clean_title  STRING,
  `year`       INT,
  genres       STRING,
  genres_array ARRAY<STRING>,
  num_genres   INT
)
STORED AS PARQUET
LOCATION '/bda_project/movielens/clean/movies';

SHOW TABLES;

-- ------------------------------------------------------- Sanity check
SELECT 'CHECK: Hive must see the same data as Spark' AS step;
SELECT COUNT(*) AS total_ratings FROM ratings;
SELECT COUNT(*) AS total_movies  FROM movies;
SELECT COUNT(DISTINCT rating_year) AS year_partitions FROM ratings;

-- ------------------------------------------------------------------ H1
SELECT 'H1 (RQ1): Do heavy raters rate differently from light raters?' AS query;
WITH user_stats AS (
  SELECT userid, COUNT(*) AS n, AVG(rating) AS avg_r
  FROM ratings
  GROUP BY userid
),
segmented AS (
  SELECT CASE WHEN n < 50   THEN '1. light (20-49)'
              WHEN n < 200  THEN '2. medium (50-199)'
              WHEN n < 1000 THEN '3. heavy (200-999)'
              ELSE               '4. super (1000+)' END AS user_segment,
         n, avg_r
  FROM user_stats
)
SELECT user_segment,
       COUNT(*)                   AS users,
       SUM(n)                     AS ratings,
       ROUND(AVG(avg_r), 3)       AS mean_user_avg_rating,
       ROUND(STDDEV_POP(avg_r), 3) AS spread_between_users
FROM segmented
GROUP BY user_segment
ORDER BY user_segment;

-- ------------------------------------------------------------------ H2
SELECT 'H2 (RQ2): Which two genres get the most ratings in each release decade?' AS query;
WITH movie_genre AS (
  SELECT movieid, CAST(FLOOR(`year` / 10) * 10 AS INT) AS decade, genre
  FROM movies
  LATERAL VIEW explode(genres_array) g AS genre
  WHERE `year` >= 1920
),
genre_decade AS (
  SELECT mg.decade, mg.genre,
         COUNT(*)      AS num_ratings,
         AVG(r.rating) AS avg_rating
  FROM ratings r
  JOIN movie_genre mg ON r.movieid = mg.movieid
  GROUP BY mg.decade, mg.genre
),
ranked AS (
  SELECT decade, genre, num_ratings, ROUND(avg_rating, 3) AS avg_rating,
         ROW_NUMBER() OVER (PARTITION BY decade ORDER BY num_ratings DESC) AS rnk
  FROM genre_decade
)
SELECT decade, rnk, genre, num_ratings, avg_rating
FROM ranked
WHERE rnk <= 2
ORDER BY decade, rnk;

-- ------------------------------------------------------------------ H3
SELECT 'H3 (RQ2): Which popular movies (>= 5000 ratings) divide audiences the most?' AS query;
SELECT m.clean_title                AS title,
       m.`year`                     AS year,
       COUNT(*)                     AS num_ratings,
       ROUND(AVG(r.rating), 2)      AS avg_rating,
       ROUND(STDDEV_POP(r.rating), 3) AS rating_stddev
FROM ratings r
JOIN movies m ON r.movieid = m.movieid
GROUP BY m.movieid, m.clean_title, m.`year`
HAVING COUNT(*) >= 5000
ORDER BY rating_stddev DESC
LIMIT 15;

-- ------------------------------------------------------------------ H4
SELECT 'H4 (RQ3): How much of the catalog is too sparse for a recommender (cold start)?' AS query;
WITH per_movie AS (
  SELECT movieid, COUNT(*) AS n FROM ratings GROUP BY movieid
),
buckets AS (
  SELECT CASE WHEN n < 10   THEN '1. under 10 ratings'
              WHEN n < 100  THEN '2. 10-99 ratings'
              WHEN n < 1000 THEN '3. 100-999 ratings'
              ELSE               '4. 1000+ ratings' END AS bucket,
         n
  FROM per_movie
),
totals AS (
  SELECT COUNT(*) AS total_movies, SUM(n) AS total_ratings FROM per_movie
)
SELECT b.bucket,
       COUNT(*)                                         AS movies,
       ROUND(100.0 * COUNT(*) / MAX(t.total_movies), 2) AS pct_of_movies,
       SUM(b.n)                                         AS ratings,
       ROUND(100.0 * SUM(b.n) / MAX(t.total_ratings), 2) AS pct_of_ratings
FROM buckets b
CROSS JOIN totals t
GROUP BY b.bucket
ORDER BY b.bucket;

SELECT 'PHASE 6 (HIVE) COMPLETE' AS status;
