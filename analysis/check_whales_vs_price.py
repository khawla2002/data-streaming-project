"""Checks whether the result of whales_vs_price.py has another explanation. Made after seeing it.

- Tiny payments: blocks are full, so in busy hours tiny payments (under 0.001 BTC) get pushed out.
  That lowers "under 1 BTC", so here they are a group of their own.
- The crash: is the result still there without 3 to 5 December?
- Weekends: these are calmer and have fewer large transactions. Is it still there on weekdays?

Run with: docker compose exec app python -I analysis/check_whales_vs_price.py
"""
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import whales_vs_price as main_analysis
from whales_vs_price import ratio_busy_quiet

main_analysis.GROUPS = {"tiny (under 0.001)": (0, 0.001), "small (0.001 to 1)": (0.001, 1),
                        "1 to 10": (1, 10), "10 to 100": (10, 100), "100 and more": (100, np.inf)}
SMALL = "small (0.001 to 1)"


def compared_with_small(data, group):
    return ratio_busy_quiet(data, group) / ratio_busy_quiet(data, SMALL)


def main():
    table, blocks, _ = main_analysis.read_transactions()
    data = table["count"].div(blocks.groupby("hour").size(), axis=0)
    data["range_pct"] = main_analysis.read_prices()["range_pct"]
    data = data.dropna()

    crash = (data.index >= "2026-12-03") & (data.index < "2026-12-06")
    weekday = data.index.dayofweek < 5
    periods = {"all days": data, "without crash": data[~crash],
               "weekdays without crash": data[weekday & ~crash]}
    rows = []
    for period, part in periods.items():
        # The same randomly drawn days for every group, so that the groups can be compared
        random = np.random.default_rng(0)
        days = [day for _, day in part.groupby(part.index.date)]
        draws = [pd.concat([days[i] for i in random.integers(0, len(days), len(days))])
                 for _ in range(1000)]
        for group in main_analysis.GROUPS:
            low, high = np.percentile([compared_with_small(d, group) for d in draws], [2.5, 97.5])
            rows.append({"period": period, "group": group,
                         "busy_vs_quiet": ratio_busy_quiet(part, group),
                         "compared_with_small": compared_with_small(part, group),
                         "range_low": low, "range_high": high})
    result = pd.DataFrame(rows)
    result.to_csv(f"{main_analysis.RESULTS}/checks.csv", index=False)
    print(result.round(2).to_string(index=False))


if __name__ == "__main__":
    main()
