"""Do large Bitcoin transactions react more to an unstable price than small ones?

Compares transactions by size, not by wallet. For every hour it measures how far the price moved
and how much was sent in each size group. Needs the files of analysis/download_history.py.

Run with: docker compose exec app python -I analysis/whales_vs_price.py
Results: data/history/results/ (tables as CSV, charts as HTML)

Choices:
- Amounts are the sum of all outputs, so change that returns to the sender is included.
- Times are block times, on average 10 minutes apart. So we work per hour, and per block, because
  an hour with more blocks would otherwise look like an hour with more transactions.
- Newly mined coins (coinbase) are left out.
"""
import glob
import io
import os
import zlib

import numpy as np
import pandas as pd
import plotly.express as px

FOLDER = "data/history"
RESULTS = f"{FOLDER}/results"
SATOSHI_PER_BTC = 100_000_000
# Fixed sizes, not "the top 5%": a top 5% always holds 5% of the transactions, so it can't grow
GROUPS = {"under 1 BTC": (0, 1), "1 to 10 BTC": (1, 10), "10 to 100 BTC": (10, 100),
          "100 BTC and more": (100, np.inf)}
CRASH = ("2026-12-03", "2026-12-05")
SHIFTS = range(-6, 7)   # hours


def read_prices():
    """Per hour: how far the highest price was above the lowest, in %."""
    files = sorted(glob.glob(f"{FOLDER}/prices/*.zip"))
    minutes = pd.concat([pd.read_csv(f, header=None, usecols=range(5),
                                     names=["time", "open", "high", "low", "close"])
                         for f in files])
    minutes.index = pd.to_datetime(minutes["time"], unit="us", utc=True)
    hours = minutes.resample("1h").agg({"open": "first", "high": "max", "low": "min",
                                        "close": "last"})
    hours["range_pct"] = (hours["high"] / hours["low"] - 1) * 100
    return hours


def unzip(path):
    """Contents of a .gz file. The file of 20 December has junk bytes after its end, which pandas
    refuses. The part before it is complete: zlib checks the size and checksum stored in the file."""
    with open(path, "rb") as file:
        unzipper = zlib.decompressobj(wbits=31)   # 31 = gzip format
        content = unzipper.decompress(file.read())
    if not unzipper.eof:
        raise OSError(f"{path} is incomplete, delete it and download it again")
    if unzipper.unused_data:
        print(f"{path}: ignored {len(unzipper.unused_data)} bytes after the end")
    return io.BytesIO(content)


def read_transactions():
    """Per hour and size group: number of transactions and BTC. Also the blocks and the top 5%."""
    hours, blocks, top = [], [], {}
    for file in sorted(glob.glob(f"{FOLDER}/transactions/*.tsv.gz")):
        tx = pd.read_csv(unzip(file), sep="\t",
                         usecols=["block_id", "hash", "time", "is_coinbase", "output_total"])
        tx = tx.drop_duplicates("hash")
        tx["hour"] = pd.to_datetime(tx["time"], utc=True).dt.floor("h")
        blocks.append(tx.drop_duplicates("block_id")[["block_id", "hour"]])
        tx = tx[tx["is_coinbase"] == 0]
        btc = tx["output_total"] / SATOSHI_PER_BTC
        limit = btc.quantile(0.95)
        top[tx["hour"].iloc[0].date()] = {"top5_from_btc": limit,
                                          "top5_share_of_btc": btc[btc >= limit].sum() / btc.sum()}
        for name, (low, high) in GROUPS.items():
            part = btc[(btc >= low) & (btc < high)].groupby(tx["hour"]).agg(["size", "sum"])
            part.columns = pd.MultiIndex.from_product([[name], ["count", "btc"]])
            hours.append(part.stack(0, future_stack=True))
    blocks = pd.concat(blocks).drop_duplicates("block_id").set_index("block_id").sort_index()
    table = pd.concat(hours).groupby(level=[0, 1]).sum().unstack(fill_value=0)
    return table, blocks, pd.DataFrame(top).T.rename_axis("day")


def check_blocks(blocks):
    """Block numbers are consecutive, so missing ones show where the data is incomplete."""
    numbers = blocks.index.to_series()
    jumps = numbers.diff().fillna(1)
    missing = int((jumps - 1).sum())
    print(f"Blocks: {len(blocks)}, missing in between: {missing}")
    for number in jumps[jumps > 1].index:
        print(f"  {int(jumps[number] - 1)} missing before block {number} ({blocks.hour[number]})")


def ratio_busy_quiet(data, column):
    """Average in hours with a big price move divided by the average in quiet hours."""
    low, high = data["range_pct"].quantile([0.25, 0.75])
    return (data.loc[data["range_pct"] >= high, column].mean()
            / data.loc[data["range_pct"] <= low, column].mean())


def likely_range(data, column, rounds=1000):
    """95% range of the ratio, found by drawing whole days at random (hours in a day are related)."""
    random = np.random.default_rng(0)
    days = [day for _, day in data.groupby(data.index.date)]
    ratios = [ratio_busy_quiet(pd.concat([days[i] for i in random.integers(0, len(days), len(days))]),
                               column) for _ in range(rounds)]
    return np.percentile(ratios, [2.5, 97.5])


def main():
    os.makedirs(RESULTS, exist_ok=True)
    prices = read_prices()
    table, blocks, top = read_transactions()
    check_blocks(blocks)

    # Per block, and only for hours that have both a price and at least one block
    per_hour = blocks.groupby("hour").size()
    data = pd.DataFrame({"range_pct": prices["range_pct"], "close": prices["close"],
                         "blocks": per_hour})
    for name in GROUPS:
        data[f"{name}: count"] = table["count"][name] / per_hour
        data[f"{name}: btc"] = table["btc"][name] / per_hour
    data = data.dropna()
    data.to_csv(f"{RESULTS}/per_hour.csv")
    top.to_csv(f"{RESULTS}/top5_per_day.csv")
    print(f"Hours: {len(data)}. On an average day the top 5% of transactions starts at "
          f"{top.top5_from_btc.mean():.1f} BTC and moves {top.top5_share_of_btc.mean():.0%} of all BTC.")

    rows, shifted = [], []
    phase = np.select([data.index < CRASH[0], data.index < pd.Timestamp(CRASH[1], tz="UTC")
                       + pd.Timedelta(days=1)], ["before", "crash"], "after")
    for name in GROUPS:
        for measure in ("count", "btc"):
            column = f"{name}: {measure}"
            low, high = likely_range(data, column)
            rows.append({"group": name, "measure": measure,
                         "busy_vs_quiet": ratio_busy_quiet(data, column),
                         "range_low": low, "range_high": high,
                         "rank_correlation": data[column].corr(data["range_pct"], "spearman"),
                         **data[column].groupby(phase).mean().to_dict()})
        for shift in SHIFTS:
            # shift = 2: the transactions of 2 hours after the price move
            later = data[f"{name}: count"].shift(-shift, freq="h")
            shifted.append({"group": name, "hours_after_price_move": shift,
                            "rank_correlation": later.corr(data["range_pct"], "spearman")})
    summary, shifted = pd.DataFrame(rows), pd.DataFrame(shifted)
    summary.to_csv(f"{RESULTS}/summary.csv", index=False)
    shifted.to_csv(f"{RESULTS}/before_after.csv", index=False)
    print(summary.round(2).to_string(index=False))
    print(shifted.pivot(index="hours_after_price_move", columns="group",
                        values="rank_correlation")[list(GROUPS)].round(2).to_string())

    counts = data[[f"{name}: count" for name in GROUPS]].rename(columns=lambda c: c.split(":")[0])
    daily = counts.groupby(data.index.floor("D")).mean()
    daily = (daily / daily.median() * 100).rename_axis("day").reset_index()
    px.line(daily, x="day", y=list(GROUPS), labels={"value": "Normal day = 100", "variable": ""},
            title="Transactions per block by size").write_html(f"{RESULTS}/sizes_per_day.html")
    px.line(prices.reset_index(), x="time", y="close", labels={"close": "Dollar", "time": ""},
            title="Bitcoin price").write_html(f"{RESULTS}/price.html")


if __name__ == "__main__":
    main()
