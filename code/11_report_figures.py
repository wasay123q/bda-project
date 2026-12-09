"""Phase 11c (Stage 8/9): static figures for the 2-page report (dashboard/png/*.png).

fig1_architecture.png  end-to-end pipeline diagram
fig2_genres.png        RQ2: genre popularity vs average rating (Spark SQL Q1)
fig3_als.png           RQ3: ALS test RMSE vs baselines, and RMSE by movie popularity
Run from WSL or Windows:  python code/11_report_figures.py
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results"
OUT = ROOT / "dashboard" / "png"
OUT.mkdir(parents=True, exist_ok=True)

BLUE, MUTED, INK, INK2, GRID, SURFACE = "#2a78d6", "#a3a29c", "#0b0b0b", "#52514e", "#e4e3df", "#ffffff"
plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "axes.titlecolor": INK,
    "axes.titlesize": 9, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "xtick.color": INK2, "ytick.color": INK2, "axes.grid": True, "axes.axisbelow": True,
    "grid.color": GRID, "grid.linewidth": 0.6, "axes.spines.top": False,
    "axes.spines.right": False, "axes.spines.left": False, "font.size": 7.5,
})


def save(fig, name):
    fig.savefig(OUT / name, dpi=300, bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)
    print(f"  {OUT / name}")


# ------------------------------------------------------- 1. Architecture
def architecture():
    fig, ax = plt.subplots(figsize=(6.6, 1.55))
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 30)
    ax.axis("off")
    boxes = [  # (x, y, label, sublabel)
        (0, 17, "MovieLens 25M", "CSV, 649.7 MB"),
        (17, 17, "HDFS", "raw, repl = 1"),
        (34, 17, "Spark cleaning", "RDD + DataFrame"),
        (51, 17, "HDFS Parquet", "partitioned by year"),
        (68, 17, "Spark SQL + Hive", "9 queries"),
        (85, 17, "MongoDB", "movies, users, recs"),
        (34, 1, "MLlib supervised", "LR / Random Forest"),
        (51, 1, "MLlib ALS", "RMSE + top-10"),
        (68, 1, "FP-Growth", "genre rules"),
        (85, 1, "Dashboard", "Plotly HTML"),
    ]
    w, h = 15, 11
    for x, y, label, sub in boxes:
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.3,rounding_size=1.2",
                                    fc="#e8f0fb", ec=BLUE, lw=0.8))
        ax.text(x + w / 2, y + h * 0.63, label, ha="center", va="center", fontsize=5.9,
                fontweight="bold", color=INK)
        ax.text(x + w / 2, y + h * 0.27, sub, ha="center", va="center", fontsize=5.1, color=INK2)

    def arrow(x0, y0, x1, y1):
        ax.add_patch(FancyArrowPatch((x0, y0), (x1, y1), arrowstyle="-|>", mutation_scale=7,
                                     color=INK2, lw=0.8, shrinkA=0, shrinkB=0))

    for x in (0, 17, 34, 51, 68):                      # top row, left to right
        arrow(x + w + 0.4, 22.5, x + 17 - 0.4, 22.5)
    arrow(58.5, 16.6, 41.5, 12.4)                      # Parquet -> supervised
    arrow(58.5, 16.6, 58.5, 12.4)                      # Parquet -> ALS
    arrow(58.5, 16.6, 75.5, 12.4)                      # Parquet -> FP-Growth
    arrow(83.4, 6.5, 84.6, 6.5)                        # FP-Growth -> dashboard
    arrow(92.5, 16.6, 92.5, 12.4)                      # MongoDB -> dashboard
    arrow(66.4, 9.5, 85.5, 17.0)                       # ALS recs -> MongoDB
    ax.text(79, 11.2, "top-10 recs", fontsize=5, color=INK2, rotation=17, ha="center")
    ax.text(1, 6.5, "All Spark jobs run on YARN\n(pseudo-distributed, WSL2)",
            fontsize=5.8, color=INK2, va="center")
    save(fig, "fig1_architecture.png")


# ------------------------------------------------ 2. Genre popularity/quality
def genres():
    g = pd.read_csv(RESULTS / "5_q1_genre_stats.csv")
    fig, ax = plt.subplots(figsize=(3.25, 2.25))
    ax.scatter(g["num_ratings"], g["avg_rating"], s=22, color=BLUE, edgecolor=SURFACE,
               linewidth=0.8, zorder=3)
    label = {"Drama", "Comedy", "Action", "Film-Noir", "War", "Documentary", "Horror",
             "Crime", "Children", "Sci-Fi"}
    for _, r in g.iterrows():
        if r["genre"] in label:
            ax.annotate(r["genre"], (r["num_ratings"], r["avg_rating"]), xytext=(3, 3),
                        textcoords="offset points", fontsize=6, color=INK2)
    ax.set_xscale("log")
    ax.grid(True, axis="both")
    ax.set_xlabel("Ratings per genre (log scale)")
    ax.set_ylabel("Average rating")
    ax.set_title("Genre popularity vs quality (25M ratings)")
    save(fig, "fig2_genres.png")


# --------------------------------------------------------------- 3. ALS
def als():
    m = pd.read_csv(RESULTS / "6b_als_metrics.csv").iloc[0]
    p = pd.read_csv(RESULTS / "6b_rmse_by_popularity.csv")
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(3.6, 2.25), gridspec_kw={"width_ratios": [1, 1.25]})
    names = ["Global\nmean", "Movie\naverage", "ALS"]
    vals = [m["baseline_global_rmse"], m["baseline_movie_avg_rmse"], m["test_rmse"]]
    bars = a1.bar(names, vals, color=[MUTED, MUTED, BLUE], width=0.65)
    for b, v in zip(bars, vals):
        a1.text(b.get_x() + b.get_width() / 2, v + 0.02, f"{v:.3f}", ha="center", fontsize=6.2, color=INK)
    a1.set_ylim(0, 1.2)
    a1.set_ylabel("Test RMSE (stars)")
    a1.set_title("ALS vs baselines")
    labels = [b.split(". ", 1)[1].replace("under ", "<") for b in p["bucket"]]
    a2.bar(labels, p["rmse"], color=BLUE, width=0.65)
    for i, v in enumerate(p["rmse"]):
        a2.text(i, v + 0.02, f"{v:.2f}", ha="center", fontsize=6.2, color=INK)
    a2.set_ylim(0, 1.2)
    a2.set_title("RMSE by movie popularity")
    a2.set_xlabel("Training ratings per movie")
    a2.tick_params(axis="x", labelsize=5.4)
    a1.tick_params(axis="x", labelsize=6.2)
    fig.tight_layout(w_pad=0.8)
    save(fig, "fig3_als.png")


print("Report figures:")
architecture()
genres()
als()
