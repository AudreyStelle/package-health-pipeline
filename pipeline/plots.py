import duckdb
import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from prefect import task
from prefect.cache_policies import NO_CACHE

from pipeline.config import DB_PATH, ROOT
from pipeline.logs import TaskLog

PLOT_DIR = ROOT / "plots"

# One fixed color per repo, used in every plot
COLORS = {
    "scikit-learn/scikit-learn": "#2a78d6",
    "dask/dask": "#eb6834",
    "plotly/plotly.py": "#1baf7a",
}
DIMENSIONS = ["responsiveness", "throughput", "activity", "backlog", "release_cadence"]

plt.rcParams.update({
    "axes.spines.top": False,
    "axes.spines.right": False,
    "axes.edgecolor": "#c3c2b7",
    "axes.labelcolor": "#52514e",
    "axes.titlesize": 11,
    "axes.titleweight": "bold",
    "axes.grid": True,
    "grid.color": "#e8e7e3",
    "grid.linewidth": 0.8,
    "xtick.color": "#52514e",
    "ytick.color": "#52514e",
    "font.size": 9,
    "figure.facecolor": "white",
})

def color(repo):
    return COLORS.get(repo, "#52514e")

def save(fig, name, log):
    PLOT_DIR.mkdir(parents=True, exist_ok=True)
    path = PLOT_DIR / name
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    log.info(f"Saved {path}")
    return str(path)

def plot_dimension_profile(con, log):
    """Small multiples: one panel per repo in rank order, one bar per scored dimension."""
    scores = con.execute("select * from health_scores order by rank").df()
    labels = [d.replace("_", " ").capitalize() for d in DIMENSIONS]
    limit = max(1.5, scores[DIMENSIONS].abs().to_numpy().max() * 1.15)

    fig, axes = plt.subplots(1, len(scores), figsize=(4 * len(scores), 3.6), sharey=True)
    for ax, (_, row) in zip(axes, scores.iterrows()):
        values = row[DIMENSIONS].astype(float).to_numpy()
        ax.barh(labels, values, color=color(row["repo"]), height=0.6)
        ax.axvline(0, color="#52514e", linewidth=1)
        ax.set_xlim(-limit, limit)
        ax.invert_yaxis()
        ax.grid(axis="y", visible=False)
        ax.set_title(f"#{row['rank']} {row['repo']}\nscore {row['score']:+.3f}", color="#0b0b0b")
        ax.set_xlabel("Subscore (avg z-score, higher = healthier)")
    fig.suptitle("Health dimension profile, ranked healthiest to least healthy", fontweight="bold", y=1.04)
    return save(fig, "1_dimension_profile.png", log)

def plot_monthly_trends(con, log):
    """Small multiples from mart_repo_monthly: one panel per metric, one line per repo."""
    monthly = con.execute("select * from mart_repo_monthly order by repo, month").df()
    panels = [
        ("prs_opened", "PRs opened", "PRs per month", False),
        ("prs_merged", "PRs merged", "PRs per month", False),
        ("prs_closed_unmerged", "PRs closed without merging", "PRs per month", False),
        ("merge_ratio", "Merge ratio", "merged / (merged + closed unmerged)", False),
        ("median_first_review_hours", "Median time to first review", "hours (log scale)", True),
        ("median_merge_hours", "Median time to merge", "hours (log scale)", True),
        ("commits", "Commits", "commits per month", False),
        ("active_contributors", "Active PR authors", "non-bot authors per month", False),
    ]
    partial = monthly.loc[monthly["is_partial_month"], "month"].min()

    fig, axes = plt.subplots(4, 2, figsize=(12, 13), sharex=True)
    for ax, (col, title, unit, log_scale) in zip(axes.flat, panels):
        for repo, group in monthly.groupby("repo"):
            ax.plot(group["month"], group[col], color=color(repo), linewidth=2, label=repo)
        if log_scale:
            ax.set_yscale("log")
        if pd.notna(partial):
            ax.axvspan(partial, partial + pd.Timedelta(days=31), color="#e8e7e3", linewidth=0)
        ax.set_title(title, loc="left")
        ax.set_ylabel(unit)
    for ax in axes[-1]:
        ax.set_xlabel("Month")
    handles, names = axes.flat[0].get_legend_handles_labels()
    fig.tight_layout(rect=(0, 0, 1, 0.96))
    fig.legend(handles, names, loc="upper center", ncol=3, frameon=False, bbox_to_anchor=(0.5, 0.985))
    fig.suptitle("Monthly trends, January 2024 to the run month (shaded = partial month)",
                 fontweight="bold", y=1.0)
    return save(fig, "2_monthly_trends.png", log)

def plot_review_vs_merge(con, log):
    """Bubble chart per repo-month: x = review speed, y = merge ratio, size = contributors, color = repo."""
    monthly = con.execute("""
        select * from mart_repo_monthly
        where not is_partial_month and median_first_review_hours is not null and merge_ratio is not null
    """).df()
    fig, ax = plt.subplots(figsize=(9, 6))
    for repo, group in monthly.groupby("repo"):
        ax.scatter(group["median_first_review_hours"], group["merge_ratio"], s=group["active_contributors"] * 8,
                   color=color(repo), alpha=0.6, edgecolors="white", linewidths=1, label=repo)
    ax.set_xscale("log")
    ax.set_xlabel("Median time to first review that month (hours, log scale)")
    ax.set_ylabel("Merge ratio that month (merged / (merged + closed unmerged))")
    ax.set_title("Review speed vs. merge ratio by month (bubble size = active PR authors)", loc="left")

    repo_legend = fig.legend(*ax.get_legend_handles_labels(), loc="upper left", bbox_to_anchor=(1.0, 0.95),
                             frameon=False, title="Repo")
    for handle in repo_legend.legend_handles:
        handle.set_sizes([60])
    sizes = [10, 30, 60]
    size_handles = [ax.scatter([], [], s=n * 8, color="#c3c2b7", edgecolors="white") for n in sizes]
    fig.legend(size_handles, [f"{n} authors" for n in sizes], loc="upper left", bbox_to_anchor=(1.0, 0.6),
               frameon=False, title="Active PR authors", labelspacing=1.6, borderpad=1)
    return save(fig, "3_review_vs_merge.png", log)

@task(name="task6_plots", cache_policy=NO_CACHE)
def plots():
    log = TaskLog("task6_plots")
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        paths = [plot_dimension_profile(con, log), plot_monthly_trends(con, log), plot_review_vs_merge(con, log)]
    log.info(f"Task 6 finished: saved {len(paths)} plots to {PLOT_DIR}")
    return paths
