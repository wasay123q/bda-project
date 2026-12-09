"""Phase 11a (Stage 8): export dashboard data from MongoDB to results/dashboard_data.json.

Pulls a sample of user profiles with their ALS top-10 recommendations, plus aggregates
(user segments, long-tail curve, recommendation genre mix, most-recommended movies).
Run inside WSL with MongoDB up:
    /home/hadoop/venv311/bin/python code/11_dashboard_export_mongodb.py
"""
import json
from pathlib import Path

from pymongo import MongoClient

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "results" / "dashboard_data.json"
SHOWCASE_USERS = [1, 100, 5000, 72315]
SAMPLE_PER_SEGMENT = 60

db = MongoClient("mongodb://localhost:27017")["movielens"]

# ---------------------------------------------------------------- segments
segments = list(db.users.aggregate([
    {"$group": {"_id": "$segment",
                "users": {"$sum": 1},
                "ratings": {"$sum": "$stats.num_ratings"},
                "mean_user_avg": {"$avg": "$stats.avg_rating"}}},
    {"$sort": {"_id": 1}},
]))
segments = [{"segment": s["_id"], "users": s["users"], "ratings": s["ratings"],
             "mean_user_avg": round(s["mean_user_avg"], 3)} for s in segments]

# --------------------------------------------------------------- long tail
counts = sorted((d["stats"]["num_ratings"] for d in
                 db.movies.find({"stats.num_ratings": {"$gt": 0}}, {"stats.num_ratings": 1})),
                reverse=True)
total = sum(counts)
n = len(counts)
curve, running, step = [], 0, max(1, n // 400)
for i, c in enumerate(counts, start=1):
    running += c
    if i % step == 0 or i == n:
        curve.append([round(100 * i / n, 3), round(100 * running / total, 3)])
long_tail = {"movies_rated": n, "total_ratings": total, "curve": curve}

# ------------------------------------------------- recommendation aggregates
n_recs = next(db.recommendations.aggregate([
    {"$project": {"n": {"$size": "$recs"}}},
    {"$group": {"_id": None, "n": {"$sum": "$n"}}}]))["n"]
rec_genre_mix = [{"genre": g["_id"], "pct_of_recs": round(100 * g["recs"] / n_recs, 2)}
                 for g in db.recommendations.aggregate([
                     {"$unwind": "$recs"}, {"$unwind": "$recs.genres"},
                     {"$group": {"_id": "$recs.genres", "recs": {"$sum": 1}}},
                     {"$sort": {"recs": -1}}])]
most_recommended = [{"title": m["title"], "year": m["year"], "users": m["users"],
                     "avg_pred": round(m["avg_pred"], 3)}
                    for m in db.recommendations.aggregate([
                        {"$unwind": "$recs"},
                        {"$group": {"_id": "$recs.movieId",
                                    "title": {"$first": "$recs.clean_title"},
                                    "year": {"$first": "$recs.year"},
                                    "users": {"$sum": 1},
                                    "avg_pred": {"$avg": "$recs.predicted_rating"}}},
                        {"$sort": {"users": -1}}, {"$limit": 10}])]

# ------------------------------------------------------------ user sample
sample_ids = list(SHOWCASE_USERS)
for seg in segments:
    sample_ids += [d["_id"] for d in db.users.aggregate([
        {"$match": {"segment": seg["segment"]}},
        {"$sample": {"size": SAMPLE_PER_SEGMENT}},
        {"$project": {"_id": 1}}])]
sample_ids = list(dict.fromkeys(sample_ids))  # de-duplicate, keep order

recs_by_user = {d["_id"]: d["recs"] for d in
                db.recommendations.find({"_id": {"$in": sample_ids}}, {"recs": 1})}
users = []
for u in db.users.find({"_id": {"$in": sample_ids}}):
    users.append({
        "userId": u["_id"],
        "segment": u["segment"],
        "num_ratings": u["stats"]["num_ratings"],
        "avg_rating": u["stats"]["avg_rating"],
        "years": f'{u["stats"]["first_year"]}-{u["stats"]["last_year"]}',
        "favourite_genres": u["favourite_genres"],
        "recs": [{"rk": r["rk"], "title": r["clean_title"], "year": r["year"],
                  "genres": r["genres"], "pred": r["predicted_rating"]}
                 for r in recs_by_user.get(u["_id"], [])],
    })
users.sort(key=lambda u: (u["userId"] not in SHOWCASE_USERS, u["segment"], u["userId"]))

data = {
    "totals": {"movies": db.movies.count_documents({}),
               "users": db.users.count_documents({}),
               "users_with_recs": db.recommendations.count_documents({})},
    "segments": segments,
    "long_tail": long_tail,
    "rec_genre_mix": rec_genre_mix,
    "most_recommended": most_recommended,
    "users": users,
}
OUT.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
print(f"Wrote {OUT}  ({OUT.stat().st_size / 1024:.0f} KB, {len(users)} sample users)")
