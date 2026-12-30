"""Makes the two charts of the whale analysis for the report, from the results of whales_vs_price.py.

Runs on the laptop itself, not in Docker, and only needs matplotlib:
python3 analysis/make_report_charts.py
Results: docs/whale-analysis/*.png
"""
import csv
import statistics
from collections import defaultdict
from datetime import datetime, timedelta

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates
import matplotlib.pyplot as plt

RESULTS = "data/history/results"
CHARTS = "docs/whale-analysis"
BLUE, ORANGE, TEXT, GREY, GRID = "#257de0", "#f47230", "#191919", "#666666", "#e6e6e6"
CRASH = datetime(2026, 12, 3), datetime(2026, 12, 6)

plt.rcParams.update({"font.family": "sans-serif", "font.sans-serif": ["Helvetica", "DejaVu Sans"],
                     "font.size": 10, "text.color": TEXT, "axes.edgecolor": GRID,
                     "axes.labelcolor": GREY, "xtick.color": GREY, "ytick.color": GREY,
                     "axes.spines.top": False, "axes.spines.right": False,
                     "axes.titlelocation": "left", "axes.titlesize": 11})


def read(name):
    with open(f"{RESULTS}/{name}.csv", newline="") as file:
        return list(csv.DictReader(file))


def chart_sizes():
    """Per size: how many more or fewer transactions in unstable hours, with the 95% range."""
    rows = [r for r in read("summary") if r["measure"] == "count"]
    figure, axis = plt.subplots(figsize=(7, 3))
    for position, row in enumerate(rows):
        value, low, high = ((float(row[c]) - 1) * 100
                            for c in ("busy_vs_quiet", "range_low", "range_high"))
        axis.plot([low, high], [position, position], color=BLUE, linewidth=2)
        axis.plot(value, position, "o", color=BLUE, markersize=9, markeredgecolor="white",
                  markeredgewidth=1.5)
        axis.annotate(f"{value:+.0f}%", (value, position), xytext=(0, 9),
                      textcoords="offset points", ha="center", fontweight="bold")
    axis.axvline(0, color=GREY, linewidth=1)
    axis.set_yticks(range(len(rows)), [r["group"] for r in rows], color=TEXT)
    axis.set_ylim(len(rows) - 0.5, -0.7)
    axis.tick_params(length=0)
    axis.xaxis.set_major_formatter(lambda value, _: f"{value:+.0f}%" if value else "0")
    axis.set_xlabel("Transactions per block in unstable hours compared with calm hours "
                    "(line = 95% range)")
    axis.grid(axis="x", color=GRID)
    axis.set_axisbelow(True)
    figure.savefig(f"{CHARTS}/sizes.png", dpi=200, bbox_inches="tight")


def chart_month():
    """The price and, per day, the number of small and large transactions."""
    rows = read("per_hour")
    times = [datetime.fromisoformat(next(iter(r.values()))).replace(tzinfo=None) for r in rows]
    figure, (top, bottom) = plt.subplots(2, 1, figsize=(7, 5), sharex=True)

    top.plot(times, [float(r["close"]) for r in rows], color=GREY, linewidth=1.5)
    top.set_title("Bitcoin price")
    top.yaxis.set_major_formatter(lambda value, _: f"${value:,.0f}")

    for name, color in (("under 1 BTC", BLUE), ("100 BTC and more", ORANGE)):
        days = defaultdict(list)
        for time, row in zip(times, rows):
            days[time.date()].append(float(row[f"{name}: count"]))
        averages = {day: statistics.mean(values) for day, values in days.items()}
        normal = statistics.median(averages.values())
        # Each day's average is drawn at noon of that day
        x = [datetime(d.year, d.month, d.day) + timedelta(hours=12) for d in averages]
        bottom.plot(x, [value / normal * 100 for value in averages.values()], color=color,
                    linewidth=2, label=name)
    bottom.set_title("Transactions per block (median day = 100)")
    bottom.set_ylim(0, 300)   # room for the legend above the lines
    bottom.legend(frameon=False, loc="upper right", ncols=2)

    for axis in (top, bottom):
        axis.axvspan(*CRASH, color="#f0f0f0", zorder=0)
        axis.grid(axis="y", color=GRID)
        axis.set_axisbelow(True)
        axis.tick_params(length=0)
    top.text(CRASH[0] + timedelta(hours=36), 0.97, "crash", color=GREY, ha="center", va="top",
             transform=top.get_xaxis_transform())
    bottom.xaxis.set_major_locator(mdates.DayLocator(bymonthday=[1, 5, 10, 15, 20, 25, 29]))
    bottom.xaxis.set_major_formatter(lambda value, _: f"{mdates.num2date(value).day} Dec")
    figure.tight_layout()
    figure.savefig(f"{CHARTS}/month.png", dpi=200, bbox_inches="tight")


if __name__ == "__main__":
    chart_sizes()
    chart_month()
    print(f"Charts saved in {CHARTS}/")
