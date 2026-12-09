"""Phase 11b (Stage 8): build the interactive dashboard (dashboard/dashboard.html).

Reads the pipeline's result CSVs (results/*.csv) and the MongoDB export
(results/dashboard_data.json, from 11_dashboard_export_mongodb.py) and writes one HTML
page. Charts are drawn by Plotly.js from dashboard/plotly.min.js, so the page works offline.
Run from WSL or Windows:
    python code/11_dashboard_build.py
"""
import json
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
OUT = ROOT / "dashboard" / "dashboard.html"


def table(name):
    return pd.read_csv(RESULTS / name).to_dict(orient="list")


def keyed(name):
    df = pd.read_csv(RESULTS / name)
    return dict(zip(df.iloc[:, 0], df.iloc[:, 1]))


export_path = RESULTS / "dashboard_data.json"
data = {
    "rating_dist": table("4_1_rating_distribution.csv"),
    "yearly": table("4_2_yearly_volume.csv"),
    "long_tail_summary": keyed("4_3_long_tail.csv"),
    "user_activity": keyed("4_4_user_activity.csv"),
    "genre": table("5_q1_genre_stats.csv"),
    "most_rated": table("5_q2_most_rated.csv"),
    "top_rated": table("5_q3_top_rated.csv"),
    "genre_trend": table("5_q4_genre_share_by_year.csv"),
    "decade": table("5_q5_decade_avg_rating.csv"),
    "clf": table("6a_classification_metrics.csv"),
    "clf_weights": table("6a_feature_weights.csv"),
    "als": table("6b_als_metrics.csv"),
    "als_pop": table("6b_rmse_by_popularity.csv"),
    "rules_taste": pd.read_csv(RESULTS / "7_user_taste_rules.csv").head(12).to_dict(orient="list"),
    "rules_movie": pd.read_csv(RESULTS / "7_movie_genre_rules.csv").head(10).to_dict(orient="list"),
    "mongo": json.loads(export_path.read_text(encoding="utf-8")) if export_path.exists() else None,
}
payload = json.dumps(data, ensure_ascii=False).replace("</", "<\\/")

TEMPLATE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>MovieLens 25M Insights</title>
<script src="plotly.min.js"></script>
<style>
  :root {
    color-scheme: light;
    --bg: #f4f3f0; --surface: #fcfcfb; --border: #e4e3df;
    --text: #0b0b0b; --text2: #52514e; --muted: #7a7974;
    --s1: #2a78d6; --s2: #eb6834; --s3: #1baf7a; --s4: #eda100; --s5: #e87ba4; --s6: #008300;
    --accent-bg: #e8f0fb;
  }
  @media (prefers-color-scheme: dark) {
    :root:not([data-theme="light"]) {
      color-scheme: dark;
      --bg: #121211; --surface: #1a1a19; --border: #2e2d2b;
      --text: #ffffff; --text2: #c3c2b7; --muted: #8f8e86;
      --s1: #3987e5; --s2: #d95926; --s3: #199e70; --s4: #c98500; --s5: #d55181; --s6: #008300;
      --accent-bg: #1d2a3b;
    }
  }
  :root[data-theme="dark"] {
    color-scheme: dark;
    --bg: #121211; --surface: #1a1a19; --border: #2e2d2b;
    --text: #ffffff; --text2: #c3c2b7; --muted: #8f8e86;
    --s1: #3987e5; --s2: #d95926; --s3: #199e70; --s4: #c98500; --s5: #d55181; --s6: #008300;
    --accent-bg: #1d2a3b;
  }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--text);
         font: 15px/1.5 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }
  header { padding: 28px 24px 8px; max-width: 1280px; margin: 0 auto; }
  header h1 { margin: 0 0 4px; font-size: 26px; letter-spacing: -0.01em; }
  header p { margin: 0; color: var(--text2); }
  .theme-btn { float: right; background: var(--surface); color: var(--text2);
               border: 1px solid var(--border); border-radius: 8px; padding: 6px 12px;
               cursor: pointer; font: inherit; }
  main { max-width: 1280px; margin: 0 auto; padding: 8px 24px 48px; }
  .kpis { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr));
          gap: 12px; margin: 16px 0 8px; }
  .kpi { background: var(--surface); border: 1px solid var(--border); border-radius: 12px;
         padding: 14px 16px; }
  .kpi .v { font-size: 26px; font-weight: 650; letter-spacing: -0.02em; }
  .kpi .l { color: var(--text2); font-size: 13px; }
  h2 { font-size: 13px; text-transform: uppercase; letter-spacing: 0.08em; color: var(--muted);
       margin: 32px 0 10px; }
  .grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 16px; }
  .card { background: var(--surface); border: 1px solid var(--border); border-radius: 12px;
          padding: 16px 16px 12px; min-width: 0; }
  .card.wide { grid-column: 1 / -1; }
  .card h3 { margin: 0 0 2px; font-size: 16px; }
  .card .q { color: var(--muted); font-size: 12px; margin-bottom: 6px; }
  .chart { width: 100%; height: 320px; }
  .chart.tall { height: 420px; }
  .insight { margin: 8px 0 0; padding: 8px 10px; background: var(--accent-bg); border-radius: 8px;
             color: var(--text); font-size: 14px; }
  .insight b { font-weight: 650; }
  table { width: 100%; border-collapse: collapse; font-size: 13.5px; }
  th, td { text-align: left; padding: 6px 8px; border-bottom: 1px solid var(--border); }
  th { color: var(--text2); font-weight: 600; }
  td.n, th.n { text-align: right; font-variant-numeric: tabular-nums; }
  .scroll { overflow-x: auto; }
  select { font: inherit; padding: 6px 10px; border-radius: 8px; border: 1px solid var(--border);
           background: var(--surface); color: var(--text); max-width: 100%; }
  .profile { display: flex; flex-wrap: wrap; gap: 8px 18px; margin: 12px 0; color: var(--text2); }
  .profile b { color: var(--text); }
  .chip { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 12.5px;
          background: var(--accent-bg); margin: 0 4px 4px 0; }
  .note { color: var(--muted); font-size: 13px; }
  footer { color: var(--muted); font-size: 13px; text-align: center; padding: 24px; }
  @media (max-width: 860px) {
    .grid { grid-template-columns: 1fr; }
    header, main { padding-left: 16px; padding-right: 16px; }
  }
</style>
</head>
<body>
<header>
  <button class="theme-btn" id="themeBtn" type="button">Toggle theme</button>
  <h1>MovieLens 25M: Rating Behaviour &amp; Recommendations</h1>
  <p>CS-323 Big Data Analytics · Track C · Pipeline: HDFS → Spark → Hive → MongoDB → MLlib → FP-Growth</p>
</header>
<main>
  <div class="kpis" id="kpis"></div>

  <h2>RQ1 · How do users rate movies, and how has activity changed?</h2>
  <div class="grid">
    <div class="card"><h3>Rating distribution</h3><div class="q">Spark SQL · 25,000,095 ratings</div>
      <div class="chart" id="c_dist"></div><p class="insight" id="i_dist"></p></div>
    <div class="card"><h3>Who rates harshest?</h3><div class="q">Hive H1 / MongoDB · users by activity segment</div>
      <div class="chart" id="c_seg"></div><p class="insight" id="i_seg"></p></div>
    <div class="card wide"><h3>Rating activity over time</h3><div class="q">Spark SQL · ratings and average rating per year (1996–2019)</div>
      <div class="chart tall" id="c_year"></div><p class="insight" id="i_year"></p></div>
  </div>

  <h2>RQ2 · Which genres and movies are most popular and best rated?</h2>
  <div class="grid">
    <div class="card"><h3>Genre popularity vs quality</h3><div class="q">Spark SQL Q1 · each dot is a genre (hover for details)</div>
      <div class="chart tall" id="c_genre"></div><p class="insight" id="i_genre"></p></div>
    <div class="card"><h3>Genre share over time</h3><div class="q">Spark SQL Q4 · top 6 genres, % of genre-tagged ratings</div>
      <div class="chart tall" id="c_trend"></div><p class="insight" id="i_trend"></p></div>
    <div class="card"><h3>Long tail of popularity</h3><div class="q">MongoDB export · cumulative share of all ratings</div>
      <div class="chart" id="c_tail"></div><p class="insight" id="i_tail"></p></div>
    <div class="card"><h3>Best-rated movies (≥ 1,000 ratings)</h3><div class="q">Spark SQL Q3</div>
      <div class="scroll" id="t_top"></div><p class="insight" id="i_top"></p></div>
    <div class="card wide"><h3>Genres that go together: FP-Growth rules on user taste</h3>
      <div class="q">Baskets = genres each user rates ≥ 0.25 above their own average · ranked by lift</div>
      <div class="chart" id="c_rules"></div><p class="insight" id="i_rules"></p></div>
  </div>

  <h2>RQ3 · Can we predict and recommend what a user will like?</h2>
  <div class="grid">
    <div class="card"><h3>ALS recommender accuracy</h3><div class="q">MLlib ALS · test RMSE vs baselines (lower is better)</div>
      <div class="chart" id="c_als"></div><p class="insight" id="i_als"></p></div>
    <div class="card"><h3>Cold start: error by movie popularity</h3><div class="q">ALS test RMSE by training ratings per movie</div>
      <div class="chart" id="c_cold"></div><p class="insight" id="i_cold"></p></div>
    <div class="card"><h3>"Will the user like it?" classifiers</h3><div class="q">MLlib Logistic Regression vs Random Forest · test set</div>
      <div class="chart" id="c_clf"></div><p class="insight" id="i_clf"></p></div>
    <div class="card"><h3>What drives a "like"?</h3><div class="q">Random Forest feature importance</div>
      <div class="chart" id="c_imp"></div><p class="insight" id="i_imp"></p></div>
    <div class="card"><h3>What the recommender favours</h3><div class="q">% of ratings vs % of ALS recommendations containing each genre</div>
      <div class="chart tall" id="c_mix"></div><p class="insight" id="i_mix"></p></div>
    <div class="card"><h3>Recommendation explorer</h3><div class="q">MongoDB · pick a user to see their profile and ALS top-10</div>
      <div id="explorer"></div></div>
  </div>
</main>
<footer>Data: MovieLens 25M (GroupLens). Every figure is computed by the project pipeline; see README.md.</footer>

<script>
const D = __DATA__;
const css = n => getComputedStyle(document.documentElement).getPropertyValue(n).trim();
const fmt = n => Number(n).toLocaleString("en-US");
const pct = (n, d = 1) => `${Number(n).toFixed(d)}%`;
const sum = a => a.reduce((x, y) => x + y, 0);
const byId = id => document.getElementById(id);
const setText = (id, html) => { byId(id).innerHTML = html; };
const esc = s => String(s).replace(/[&<>"]/g, c => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const title = s => esc(String(s).replace(/^(.*), (The|A|An)$/, "$2 $1"));  // "Matrix, The" -> "The Matrix"

function baseLayout(extra = {}) {
  return Object.assign({
    paper_bgcolor: "rgba(0,0,0,0)", plot_bgcolor: "rgba(0,0,0,0)",
    font: { family: "system-ui, -apple-system, Segoe UI, Roboto, sans-serif", color: css("--text2"), size: 12 },
    margin: { l: 56, r: 16, t: 10, b: 44 },
    xaxis: { gridcolor: css("--border"), zerolinecolor: css("--border"), linecolor: css("--border") },
    yaxis: { gridcolor: css("--border"), zerolinecolor: css("--border"), linecolor: css("--border") },
    hoverlabel: { bgcolor: css("--surface"), bordercolor: css("--border"), font: { color: css("--text") } },
    legend: { orientation: "h", y: -0.18, font: { color: css("--text2") } },
    bargap: 0.25,
  }, extra);
}
const CFG = { displayModeBar: false, responsive: true };
const axis = extra => Object.assign({ gridcolor: css("--border"), zerolinecolor: css("--border"), linecolor: css("--border") }, extra);

// ---------------------------------------------------------------- KPIs
function renderKpis() {
  const lt = D.long_tail_summary, users = D.user_activity.count;
  const ratings = sum(D.rating_dist.count);
  const sparsity = 100 * (1 - ratings / (users * lt.movies_with_ratings));
  const als = D.als, lr = D.clf.model.indexOf("LogisticRegression");
  const k = [
    [fmt(ratings), "ratings in HDFS (649.7 MB raw)"],
    [fmt(users), "users"],
    [fmt(lt.movies_in_catalog), "movies in catalog"],
    [pct(sparsity, 2), "of the user × movie matrix is empty"],
    [als.test_rmse[0].toFixed(3), "ALS test RMSE (stars)"],
    [D.clf.auc[lr].toFixed(3), "classifier AUC (Logistic Regression)"],
  ];
  byId("kpis").innerHTML = k.map(([v, l]) => `<div class="kpi"><div class="v">${v}</div><div class="l">${l}</div></div>`).join("");
}

// ------------------------------------------------------------------ RQ1
function renderDist() {
  const d = D.rating_dist, total = sum(d.count);
  const iMax = d.count.indexOf(Math.max(...d.count));
  const half = sum(d.count.filter((_, i) => d.rating[i] % 1 !== 0)) / total * 100;
  const mean = sum(d.rating.map((r, i) => r * d.count[i])) / total;
  Plotly.react("c_dist", [{
    type: "bar", x: d.rating.map(String), y: d.count, marker: { color: css("--s1") },
    customdata: d.share_pct, hovertemplate: "%{x} stars<br>%{y:,} ratings (%{customdata}%)<extra></extra>",
  }], baseLayout({ xaxis: axis({ title: "Rating (stars)", type: "category" }), yaxis: axis({ title: "Ratings" }) }), CFG);
  setText("i_dist", `<b>${d.rating[iMax].toFixed(1)} stars is the most common rating (${pct(d.share_pct[iMax])})</b> and the mean is ${mean.toFixed(2)}: users rate generously and prefer whole stars (only ${pct(half)} are half stars).`);
}

function renderSegments() {
  const s = D.mongo ? D.mongo.segments : null;
  if (!s) { setText("c_seg", '<p class="note">Run phase11_export_dashboard_data.py to add this chart.</p>'); return; }
  Plotly.react("c_seg", [{
    type: "bar", x: s.map(r => r.segment.replace(/^\d\. /, "")), y: s.map(r => r.mean_user_avg),
    marker: { color: css("--s1") }, customdata: s.map(r => [r.users, r.ratings]),
    hovertemplate: "%{x}<br>avg rating %{y:.3f}<br>%{customdata[0]:,} users · %{customdata[1]:,} ratings<extra></extra>",
  }], baseLayout({ xaxis: axis({ title: "Ratings per user" }), yaxis: axis({ title: "Mean of users' avg rating", range: [3, 3.8] }) }), CFG);
  const light = s[0], sup = s[s.length - 1], allR = sum(s.map(r => r.ratings));
  setText("i_seg", `<b>The more people rate, the harsher they get:</b> super-raters (1000+) average ${sup.mean_user_avg.toFixed(2)} vs ${light.mean_user_avg.toFixed(2)} for light users. They are only ${pct(100 * sup.users / sum(s.map(r => r.users)))} of users but give ${pct(100 * sup.ratings / allR)} of ratings.`);
}

function renderYearly() {
  const y = D.yearly, idx = y.rating_year.map((v, i) => i).filter(i => y.rating_year[i] >= 1996);
  const yr = idx.map(i => y.rating_year[i]), n = idx.map(i => y.num_ratings[i]), a = idx.map(i => y.avg_rating[i]);
  const peak = yr[n.indexOf(Math.max(...n))], low = yr[n.indexOf(Math.min(...n))];
  Plotly.react("c_year", [
    { type: "bar", x: yr, y: n, name: "Ratings per year", marker: { color: css("--s1") }, xaxis: "x", yaxis: "y",
      hovertemplate: "%{x}: %{y:,} ratings<extra></extra>" },
    { type: "scatter", mode: "lines+markers", x: yr, y: a, name: "Average rating", xaxis: "x", yaxis: "y2",
      line: { color: css("--s1"), width: 2 }, marker: { size: 8, color: css("--s1"), line: { color: css("--surface"), width: 2 } },
      hovertemplate: "%{x}: avg %{y:.3f}<extra></extra>" },
  ], baseLayout({
    showlegend: false, margin: { l: 64, r: 16, t: 10, b: 40 },
    xaxis: axis({ anchor: "y2" }),
    yaxis: axis({ domain: [0.42, 1], title: "Ratings" }),
    yaxis2: axis({ domain: [0, 0.32], title: "Avg rating" }),
  }), CFG);
  setText("i_year", `<b>Activity is uneven:</b> it peaked in ${peak} and fell to its lowest in ${low}, then rebounded strongly from 2015. The average rating stays in a narrow ${Math.min(...a).toFixed(2)}–${Math.max(...a).toFixed(2)} band. (1995 has only ${y.num_ratings[0]} ratings and is omitted.)`);
}

// ------------------------------------------------------------------ RQ2
function renderGenre() {
  const g = D.genre;
  Plotly.react("c_genre", [{
    type: "scatter", mode: "markers+text", x: g.num_ratings, y: g.avg_rating, text: g.genre,
    textposition: "top center", textfont: { size: 11, color: css("--text2") },
    marker: { size: 11, color: css("--s1"), line: { color: css("--surface"), width: 2 } },
    customdata: g.rated_movies,
    hovertemplate: "<b>%{text}</b><br>%{x:,} ratings · avg %{y:.3f}<br>%{customdata:,} rated movies<extra></extra>",
  }], baseLayout({ xaxis: axis({ title: "Ratings (log scale)", type: "log" }), yaxis: axis({ title: "Average rating" }) }), CFG);
  const best = g.genre[g.avg_rating.indexOf(Math.max(...g.avg_rating))];
  const worst = g.genre[g.avg_rating.indexOf(Math.min(...g.avg_rating))];
  setText("i_genre", `<b>Popularity and quality pull apart:</b> ${g.genre[0]} and ${g.genre[1]} get the most ratings, but niche ${best} rates highest (${Math.max(...g.avg_rating).toFixed(2)}) and mass-market ${worst} lowest (${Math.min(...g.avg_rating).toFixed(2)}).`);
}

function renderTrend() {
  const t = D.genre_trend, top = D.genre.genre.slice(0, 6), colors = ["--s1", "--s2", "--s3", "--s4", "--s5", "--s6"];
  const traces = top.map((name, k) => {
    const rows = t.genre.map((g, i) => i).filter(i => t.genre[i] === name);
    return { type: "scatter", mode: "lines", name, x: rows.map(i => t.rating_year[i]), y: rows.map(i => t.share_pct[i]),
             line: { color: css(colors[k]), width: 2 }, hovertemplate: `${name} %{x}: %{y:.2f}%<extra></extra>` };
  });
  Plotly.react("c_trend", traces, baseLayout({ xaxis: axis({ title: "Year rated" }), yaxis: axis({ title: "% of genre-tagged ratings" }), legend: { orientation: "h", y: -0.2 } }), CFG);
  const share = (g, y) => t.share_pct[t.genre.findIndex((x, i) => x === g && t.rating_year[i] === y)];
  setText("i_trend", `<b>Action overtook Comedy in 2015</b> (${share("Action", 2019).toFixed(1)}% vs ${share("Comedy", 2019).toFixed(1)}% in 2019), while Romance's share fell from ${share("Romance", 1996).toFixed(1)}% to ${share("Romance", 2019).toFixed(1)}%.`);
}

function renderTail() {
  const lt = D.long_tail_summary;
  if (D.mongo) {
    const c = D.mongo.long_tail.curve;
    Plotly.react("c_tail", [{ type: "scatter", mode: "lines", x: c.map(p => p[0]), y: c.map(p => p[1]),
      line: { color: css("--s1"), width: 2 }, hovertemplate: "top %{x:.1f}% of movies → %{y:.1f}% of ratings<extra></extra>" }],
      baseLayout({ showlegend: false, xaxis: axis({ title: "% of movies (most-rated first)", range: [0, 100] }), yaxis: axis({ title: "% of all ratings", range: [0, 101] }),
                   shapes: [{ type: "line", x0: 10, x1: 10, y0: 0, y1: 100, line: { color: css("--muted"), width: 1, dash: "dot" } }] }), CFG);
  } else {
    setText("c_tail", '<p class="note">Run phase11_export_dashboard_data.py to add this chart.</p>');
  }
  setText("i_tail", `<b>Extreme skew:</b> the top 10% of movies receive ${pct(lt.top_10pct_movies_share_of_ratings_pct)} of all ratings, while the median movie has only ${lt.median_ratings_per_movie} ratings and ${fmt(lt.movies_never_rated)} have none: a strong cold-start problem.`);
}

function renderTopRated() {
  const t = D.top_rated, n = 10;
  const rows = t.title.slice(0, n).map((_, i) =>
    `<tr><td>${title(t.title[i])} (${t.year[i]})</td><td class="n">${fmt(t.num_ratings[i])}</td><td class="n">${t.avg_rating[i].toFixed(3)}</td></tr>`).join("");
  byId("t_top").innerHTML = `<table><thead><tr><th>Movie</th><th class="n">Ratings</th><th class="n">Avg</th></tr></thead><tbody>${rows}</tbody></table>`;
  const m = D.most_rated;
  setText("i_top", `<b>Documentaries and classics top the quality list</b> (${title(t.title[0])}, ${title(t.title[2])}), while the most-rated film is ${title(m.title[0])} with ${fmt(m.num_ratings[0])} ratings.`);
}

function renderRules() {
  const r = D.rules_taste, n = Math.min(10, r.lift.length);
  const label = r.antecedent.slice(0, n).map((a, i) => `${a} → ${r.consequent[i]}`).reverse();
  Plotly.react("c_rules", [{
    type: "bar", orientation: "h", y: label, x: r.lift.slice(0, n).reverse(), marker: { color: css("--s1") },
    customdata: r.support.slice(0, n).map((s, i) => [s, r.confidence[i]]).reverse(),
    hovertemplate: "%{y}<br>lift %{x:.2f} · support %{customdata[0]:.3f} · confidence %{customdata[1]:.2f}<extra></extra>",
  }], baseLayout({ showlegend: false, margin: { l: 170, r: 16, t: 10, b: 44 }, xaxis: axis({ title: "Lift (× more likely than chance)" }), yaxis: axis({}) }), CFG);
  setText("i_rules", `<b>Three taste clusters emerge:</b> family (Children ↔ Animation, lift ${r.lift[0].toFixed(2)}), blockbuster (Action ↔ Adventure / Sci-Fi) and classic cinema (Western → War). Users who over-rate one genre in a cluster are 2–4× more likely to over-rate the others, which is useful for recommending to new users.`);
}

// ------------------------------------------------------------------ RQ3
function renderAls() {
  const a = D.als;
  const names = ["Predict global mean", "Predict movie average", "ALS (rank 10)"];
  const vals = [a.baseline_global_rmse[0], a.baseline_movie_avg_rmse[0], a.test_rmse[0]];
  Plotly.react("c_als", [{ type: "bar", x: names, y: vals, marker: { color: [css("--muted"), css("--muted"), css("--s1")] },
    text: vals.map(v => v.toFixed(3)), textposition: "outside", hovertemplate: "%{x}: RMSE %{y:.4f}<extra></extra>" }],
    baseLayout({ showlegend: false, yaxis: axis({ title: "Test RMSE (stars)", range: [0, 1.2] }), xaxis: axis({}) }), CFG);
  const g = 100 * (1 - vals[2] / vals[0]), m = 100 * (1 - vals[2] / vals[1]);
  setText("i_als", `<b>ALS predicts ratings within ~${vals[2].toFixed(2)} stars</b> (MAE ${a.test_mae[0].toFixed(2)}): ${g.toFixed(0)}% lower error than the global mean and ${m.toFixed(1)}% lower than each movie's average. That gain is personal taste.`);
}

function renderCold() {
  const p = D.als_pop;
  Plotly.react("c_cold", [{ type: "bar", x: p.bucket.map(b => b.replace(/^\d\. /, "")), y: p.rmse, marker: { color: css("--s1") },
    customdata: p.test_ratings, hovertemplate: "%{x} training ratings<br>RMSE %{y:.4f} on %{customdata:,} test ratings<extra></extra>" }],
    baseLayout({ showlegend: false, xaxis: axis({ title: "Training ratings per movie" }), yaxis: axis({ title: "Test RMSE", range: [0, 1.2] }) }), CFG);
  setText("i_cold", `<b>Rarely rated movies are hard to predict:</b> RMSE is ${p.rmse[0].toFixed(3)} for movies with under 10 ratings vs ${p.rmse[p.rmse.length - 1].toFixed(3)} for 1000+. The serving model therefore recommends only movies with ≥ 500 ratings.`);
}

function renderClf() {
  const c = D.clf, metrics = ["accuracy", "precision", "recall", "f1", "auc"], colors = ["--s1", "--s2"];
  const traces = c.model.map((m, k) => ({ type: "bar", name: m.replace("LogisticRegression", "Logistic Regression").replace("RandomForest", "Random Forest"),
    x: metrics.map(s => s.toUpperCase()), y: metrics.map(s => c[s][k]), marker: { color: css(colors[k]) },
    hovertemplate: "%{x}: %{y:.4f}<extra>" + m + "</extra>" }));
  Plotly.react("c_clf", traces, baseLayout({ barmode: "group", yaxis: axis({ title: "Score (test set)", range: [0.45, 0.85] }), xaxis: axis({}),
    shapes: [{ type: "line", xref: "paper", x0: 0, x1: 1, y0: 0.5022, y1: 0.5022, line: { color: css("--muted"), dash: "dot", width: 1 } }],
    annotations: [{ xref: "paper", x: 1, y: 0.5022, text: "majority baseline 0.502", showarrow: false, yanchor: "bottom", xanchor: "right", font: { size: 11, color: css("--muted") } }] }), CFG);
  setText("i_clf", `<b>Both models predict “like” correctly ~${(100 * c.accuracy[0]).toFixed(0)}% of the time</b> vs 50% by chance (AUC ≈ ${c.auc[0].toFixed(2)}). The simpler Logistic Regression matches Random Forest and trains ${(c.train_seconds[1] / c.train_seconds[0]).toFixed(0)}× faster.`);
}

function renderImportance() {
  const w = D.clf_weights, idx = w.model.map((m, i) => i).filter(i => w.model[i] === "RandomForest");
  const rows = idx.map(i => [w.feature[i], w.value[i]]).sort((a, b) => a[1] - b[1]);
  Plotly.react("c_imp", [{ type: "bar", orientation: "h", y: rows.map(r => r[0]), x: rows.map(r => r[1]), marker: { color: css("--s1") },
    hovertemplate: "%{y}: %{x:.4f}<extra></extra>" }],
    baseLayout({ showlegend: false, margin: { l: 100, r: 16, t: 10, b: 44 }, xaxis: axis({ title: "Importance" }), yaxis: axis({}) }), CFG);
  const top = rows.slice(-2).reverse();
  setText("i_imp", `<b>Who rates matters more than what is rated:</b> the user's general like-rate (${top[0][1].toFixed(2)}) and the movie's like-rate (${top[1][1].toFixed(2)}) dominate; genre match and release year add almost nothing, which leaves personal taste to ALS.`);
}

function renderMix() {
  if (!D.mongo) { setText("c_mix", '<p class="note">Run phase11_export_dashboard_data.py to add this chart.</p>'); return; }
  const total = sum(D.rating_dist.count), g = D.genre;
  const recMap = Object.fromEntries(D.mongo.rec_genre_mix.map(r => [r.genre, r.pct_of_recs]));
  const order = g.genre.slice().sort((a, b) => (recMap[a] || 0) - (recMap[b] || 0));
  const ratePct = name => 100 * g.num_ratings[g.genre.indexOf(name)] / total;
  Plotly.react("c_mix", [
    { type: "bar", orientation: "h", name: "% of ratings", y: order, x: order.map(ratePct), marker: { color: css("--s2") }, hovertemplate: "%{y}: %{x:.1f}% of ratings<extra></extra>" },
    { type: "bar", orientation: "h", name: "% of recommendations", y: order, x: order.map(n => recMap[n] || 0), marker: { color: css("--s1") }, hovertemplate: "%{y}: %{x:.1f}% of recommendations<extra></extra>" },
  ], baseLayout({ barmode: "group", margin: { l: 96, r: 16, t: 10, b: 60 }, xaxis: axis({ title: "% containing the genre" }), yaxis: axis({}), legend: { orientation: "h", y: -0.14 } }), CFG);
  const top = D.mongo.most_recommended[0];
  setText("i_mix", `<b>The recommender favours acclaimed niches:</b> Documentary appears in ${pct(recMap["Documentary"])} of recommendations but only ${pct(ratePct("Documentary"))} of ratings; ${title(top.title)} alone is recommended to ${fmt(top.users)} users.`);
}

function renderExplorer() {
  const host = byId("explorer");
  if (!D.mongo || !D.mongo.users.length) { host.innerHTML = '<p class="note">Run phase11_export_dashboard_data.py (MongoDB) to enable the explorer.</p>'; return; }
  const users = D.mongo.users;
  const opts = users.map((u, i) => `<option value="${i}">User ${u.userId} · ${u.segment.replace(/^\d\. /, "")} · ${u.num_ratings} ratings</option>`).join("");
  host.innerHTML = `<label class="note" for="userSel">User (${users.length} sampled from MongoDB)</label><br><select id="userSel">${opts}</select><div id="userView"></div>`;
  const show = i => {
    const u = users[i];
    const recs = u.recs.map(r => `<tr><td class="n">${r.rk}</td><td>${title(r.title)} (${r.year})<br>${r.genres.map(g => `<span class="chip">${esc(g)}</span>`).join("")}</td><td class="n">${r.pred.toFixed(2)}</td></tr>`).join("");
    byId("userView").innerHTML = `
      <div class="profile"><span>Ratings: <b>${fmt(u.num_ratings)}</b></span><span>Avg rating: <b>${u.avg_rating.toFixed(2)}</b></span><span>Active: <b>${u.years}</b></span></div>
      <div class="note">Favourite genres (most often rated ≥ 4): ${u.favourite_genres.map(g => `<span class="chip">${esc(g)}</span>`).join("") || "none"}</div>
      <div class="scroll"><table><thead><tr><th class="n">#</th><th>ALS recommendation</th><th class="n">Predicted</th></tr></thead><tbody>${recs || '<tr><td colspan="3">No recommendations</td></tr>'}</tbody></table></div>`;
  };
  byId("userSel").addEventListener("change", e => show(+e.target.value));
  show(0);
}

function renderAll() {
  renderKpis(); renderDist(); renderSegments(); renderYearly(); renderGenre(); renderTrend();
  renderTail(); renderTopRated(); renderRules(); renderAls(); renderCold(); renderClf();
  renderImportance(); renderMix();
}

byId("themeBtn").addEventListener("click", () => {
  const root = document.documentElement;
  const dark = root.dataset.theme ? root.dataset.theme === "dark" : matchMedia("(prefers-color-scheme: dark)").matches;
  root.dataset.theme = dark ? "light" : "dark";
  renderAll();
});
matchMedia("(prefers-color-scheme: dark)").addEventListener("change", renderAll);
renderAll();
renderExplorer();
</script>
</body>
</html>
"""

OUT.parent.mkdir(parents=True, exist_ok=True)
OUT.write_text(TEMPLATE.replace("__DATA__", payload), encoding="utf-8")
print(f"Wrote {OUT} ({OUT.stat().st_size / 1024:.0f} KB)"
      + ("" if data["mongo"] else "  [MongoDB export missing: some panels show a note]"))
