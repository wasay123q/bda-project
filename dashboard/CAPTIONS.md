# Dashboard: charts and insight captions

Open `dashboard.html` in any browser. It works offline. Hover over any mark for exact
values, and click legend items to show or hide series.

## RQ1: How do users rate movies, and how has activity changed?

| # | Chart | Source | Insight |
|---|-------|--------|---------|
| 1 | Rating distribution | Spark SQL (EDA-1) | 4.0 stars is the most common rating (26.6%) and the mean is 3.53: users rate generously and prefer whole stars (only 29.7% are half stars). |
| 2 | Who rates harshest? | Hive H1 / MongoDB | The more people rate, the harsher they get: users with 1,000+ ratings average 3.26 vs 3.71 for light users. They are only 1.6% of users but give 17% of ratings. |
| 3 | Rating activity over time | Spark SQL (EDA-2) | Activity peaked in 2016 and was lowest in 1998, rebounding strongly from 2015. The average rating stays in a narrow 3.43–3.65 band. |

## RQ2: Which genres and movies are most popular and best rated?

| # | Chart | Source | Insight |
|---|-------|--------|---------|
| 4 | Genre popularity vs quality | Spark SQL S1 | Popularity and quality pull apart: Drama and Comedy get the most ratings, but niche Film-Noir rates highest (3.93) and mass-market Horror lowest (3.29). |
| 5 | Genre share over time | Spark SQL S4 | Action overtook Comedy in 2015 (12.0% vs 11.1% in 2019), while Romance's share fell from 8.2% to 4.9%. |
| 6 | Long tail of popularity | MongoDB | Extreme skew: the top 10% of movies receive 94% of all ratings, the median movie has only 6 ratings, and 3,376 have none. |
| 7 | Best-rated movies (table) | Spark SQL S3 | Documentaries and classics top the quality list (Planet Earth II, The Shawshank Redemption), while the most-rated film is Forrest Gump (81,491 ratings). |
| 8 | Genres that go together | FP-Growth | Three taste clusters: family (Children ↔ Animation, lift 3.95), blockbuster (Action ↔ Adventure/Sci-Fi) and classic (Western → War). Users who over-rate one genre in a cluster are 2–4× more likely to over-rate the others. |

## RQ3: Can we predict and recommend what a user will like?

| # | Chart | Source | Insight |
|---|-------|--------|---------|
| 9 | ALS recommender accuracy | MLlib ALS | ALS predicts ratings within about 0.79 stars (MAE 0.61): 25% lower error than the global mean and 17.5% lower than each movie's average. That gain is personal taste. |
| 10 | Cold start: error by popularity | MLlib ALS | Rarely rated movies are hard to predict: RMSE is 1.065 for movies with fewer than 10 ratings vs 0.788 for 1,000+, so recommendations use only movies with ≥ 500 ratings. |
| 11 | "Will the user like it?" classifiers | MLlib LR / RF | Both models predict a like correctly about 72% of the time, against 50% by chance (AUC ≈ 0.79). The simpler Logistic Regression matches Random Forest and trains 3× faster. |
| 12 | What drives a like? | MLlib RF | Who rates matters more than what is rated: the user's like-rate (0.40) and the movie's like-rate (0.29) dominate, which leaves personal taste to ALS. |
| 13 | What the recommender favours | MongoDB M7 | The recommender favours acclaimed niches: Documentary appears in 26.1% of recommendations but only 1.3% of ratings, and Planet Earth II alone is recommended to 126,756 users. |
| – | Recommendation explorer | MongoDB | Pick a user to see their profile, favourite genres and ALS top-10. |
