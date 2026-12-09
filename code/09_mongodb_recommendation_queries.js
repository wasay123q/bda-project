// Phase 9b (Stage 5/6): querying ALS recommendations stored in MongoDB
function header(t) { print("\n" + "=".repeat(70) + "\n" + t + "\n" + "=".repeat(70)); }

header("recommendations collection");
print(`documents: ${db.recommendations.countDocuments()}`);

// ------------------------------------------------------------------ M5
header("M5 (RQ3): Recommendations for user 1, joined with their profile ($lookup)");
db.recommendations.aggregate([
  { $match: { _id: 1 } },
  { $lookup: { from: "users", localField: "_id", foreignField: "_id", as: "profile" } },
  { $project: { recs: 1,
                favourite_genres: { $arrayElemAt: ["$profile.favourite_genres", 0] },
                avg_rating: { $arrayElemAt: ["$profile.stats.avg_rating", 0] } } }
]).forEach(u => {
  print(`user ${u._id}: favourite genres = ${u.favourite_genres.join(", ")}, avg rating = ${u.avg_rating}`);
  u.recs.forEach(r => print(`  ${String(r.rk).padStart(2)}. ${r.predicted_rating.toFixed(2)}  ${r.clean_title} (${r.year})  [${r.genres.join("|")}]`));
});

// ------------------------------------------------------------------ M6
header("M6 (RQ3): Movies recommended to the most users");
db.recommendations.aggregate([
  { $unwind: "$recs" },
  { $group: { _id: "$recs.movieId", title: { $first: "$recs.clean_title" },
              year: { $first: "$recs.year" }, users: { $sum: 1 },
              avg_pred: { $avg: "$recs.predicted_rating" } } },
  { $sort: { users: -1 } },
  { $limit: 10 }
]).forEach(m => print(`  ${String(m.users).padStart(6)} users  pred=${m.avg_pred.toFixed(2)}  ${m.title} (${m.year})`));

// ------------------------------------------------------------------ M7
header("M7 (RQ3): Genre mix of all recommendations (do recommendations diversify?)");
const totalRecs = db.recommendations.aggregate([
  { $project: { n: { $size: "$recs" } } }, { $group: { _id: null, n: { $sum: "$n" } } }
]).next().n;
db.recommendations.aggregate([
  { $unwind: "$recs" }, { $unwind: "$recs.genres" },
  { $group: { _id: "$recs.genres", recs: { $sum: 1 } } },
  { $sort: { recs: -1 } }
]).forEach(g => print(`  ${g._id.padEnd(12)} in ${(100 * g.recs / totalRecs).toFixed(1).padStart(5)}% of recommendations`));

header("PHASE 9b QUERIES COMPLETE");
