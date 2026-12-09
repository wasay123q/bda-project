// Phase 7 (Stage 5): MongoDB queries on the movielens database
function header(t) { print("\n" + "=".repeat(70) + "\n" + t + "\n" + "=".repeat(70)); }

header("Collections and document counts");
print(`movies: ${db.movies.countDocuments()}   users: ${db.users.countDocuments()}`);

// ------------------------------------------------------------------ M1
header("M1 (RQ2): Best-rated popular Sci-Fi movies (>= 10,000 ratings, avg >= 4.0)");
db.movies.find(
  { genres: "Sci-Fi",
    "stats.num_ratings": { $gte: 10000 },
    "stats.avg_rating":  { $gte: 4.0 } },
  { _id: 0, clean_title: 1, year: 1, "stats.avg_rating": 1, "stats.num_ratings": 1 }
).sort({ "stats.avg_rating": -1 }).limit(10).forEach(d =>
  print(`  ${d.stats.avg_rating.toFixed(3)}  ${String(d.stats.num_ratings).padStart(6)}  ${d.clean_title} (${d.year})`));

// ------------------------------------------------------------------ M2
header("M2 (RQ2): Genre ranking by typical movie quality (movies with >= 100 ratings)");
db.movies.aggregate([
  { $match: { "stats.num_ratings": { $gte: 100 } } },
  { $unwind: "$genres" },
  { $group: { _id: "$genres",
              movies: { $sum: 1 },
              avg_movie_rating: { $avg: "$stats.avg_rating" },
              total_ratings: { $sum: "$stats.num_ratings" } } },
  { $sort: { avg_movie_rating: -1 } }
]).forEach(g =>
  print(`  ${g._id.padEnd(12)} movies=${String(g.movies).padStart(5)}  avg_movie_rating=${g.avg_movie_rating.toFixed(3)}  ratings=${g.total_ratings}`));

// ------------------------------------------------------------------ M3
header("M3 (RQ1): Most common favourite genres per user segment");
db.users.aggregate([
  { $match: { "favourite_genres.0": { $exists: true } } },
  { $project: { segment: 1, top_genre: { $arrayElemAt: ["$favourite_genres", 0] } } },
  { $group: { _id: { segment: "$segment", genre: "$top_genre" }, users: { $sum: 1 } } },
  { $group: { _id: "$_id.segment",
              segment_users: { $sum: "$users" },
              top3: { $topN: { n: 3, sortBy: { users: -1 },
                               output: { genre: "$_id.genre", users: "$users" } } } } },
  { $sort: { _id: 1 } }
]).forEach(s =>
  print(`  ${s._id.padEnd(20)} users=${String(s.segment_users).padStart(6)}  ` +
        s.top3.map(t => `${t.genre} ${(100 * t.users / s.segment_users).toFixed(1)}%`).join(", ")));

// ------------------------------------------------------------------ M4
header("M4 (RQ3): Profile lookup of the most active user + index usage check");
printjson(db.users.findOne({ _id: 72315 }));

const ex = db.movies.find({ genres: "Film-Noir", "stats.avg_rating": { $gte: 4.0 } })
                    .explain("executionStats").executionStats;
print(`\nIndex check for { genres: "Film-Noir", avg >= 4.0 }:`);
print(`  returned=${ex.nReturned}  keys_examined=${ex.totalKeysExamined}  ` +
      `docs_examined=${ex.totalDocsExamined}  (collection has ${db.movies.countDocuments()} docs)  ` +
      `time=${ex.executionTimeMillis} ms`);

header("PHASE 7 QUERIES COMPLETE");
