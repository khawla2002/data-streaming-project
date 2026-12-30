"""Tests ml/models.py with made-up data. Needs no Kafka or internet.

Run with: docker compose exec app python scripts/check_models.py
"""
import numpy as np
import pandas as pd

from ml.models import (PRICE_FEATURES, WHALE_FEATURES, WHALE_SIZES, WHALE_WAIT, StepByStepModel,
                       accuracy, price_table, whale_table)

START = pd.Timestamp("2026-01-01", tz="UTC")
MINUTE = pd.Timedelta(minutes=1)


def made_up_trades(count, seed=0):
    """Calm and busy periods of 40 minutes, so the near future can really be predicted."""
    random = np.random.default_rng(seed)
    busy = (np.arange(count) // 40) % 2
    size = np.where(busy, 0.002, 0.0004)
    close = 50_000 * np.exp(np.cumsum(random.normal(0, size)))
    open_ = np.r_[50_000, close[:-1]]
    wick = np.abs(random.normal(0, size)) * close
    return pd.DataFrame({
        "window_start": START + np.arange(count) * MINUTE, "open": open_, "close": close,
        "high": np.maximum(open_, close) + wick, "low": np.minimum(open_, close) - wick,
        "volatility_pct": size * 50 * random.uniform(0.8, 1.2, count),
        "volume_btc": random.uniform(5, 15, count) * (1 + 2 * busy),
        "trade_count": random.integers(300, 900, count),
        "buy_share": random.uniform(0.3, 0.7, count), "source": "binance"})


def check_price():
    trades = made_up_trades(600)
    # A volume spike together with a price move. A plain Isolation Forest is less sure about a
    # minute in which only the volume is extreme (score around 86 instead of 99).
    trades.loc[500, ["volume_btc", "volatility_pct"]] = [5000, 1.0]
    trades.loc[500, "trade_count"] = 90_000
    trades.loc[500, "high"] *= 1.02
    result = StepByStepModel(PRICE_FEATURES).update(price_table(trades))
    assert result.loc[START + 500 * MINUTE, "is_unusual"], "the spike was not found"
    count, model, _ = accuracy(result)
    assert count > 400 and model > 0.7, f"accuracy {model} over {count} minutes"

    # Minute by minute (live) must give the same as all at once: no peeking into the future
    live = StepByStepModel(PRICE_FEATURES)
    for end in range(100, 601, 7):
        step = live.update(price_table(trades[:end]))
    step = live.update(price_table(trades))
    pd.testing.assert_frame_equal(step, result)

    # A gap: the minutes at its edges are incomplete, and nothing is calculated across it
    table = price_table(trades.drop(index=range(300, 310))).dropna()
    minutes = set((table.index - START) // MINUTE)
    assert 298 in minutes and not minutes & set(range(299, 315)) and 315 in minutes


def check_whales():
    random = np.random.default_rng(1)
    amounts = [random.exponential(20, 30) + 1 for _ in range(400)]
    amounts[200] = np.append(amounts[200], 1000.0)
    # The same rows as processing/whale_job.py writes: one per minute and whale size
    frame = pd.DataFrame([
        {"window_start": START + minute * MINUTE, "threshold_btc": size,
         "whale_count": (btc >= size).sum(), "btc_moved": btc[btc >= size].sum()}
        for minute, btc in enumerate(amounts) for size in WHALE_SIZES])

    big = whale_table(frame, 100)
    assert np.expm1(big.loc[START + 200 * MINUTE, "log_btc"]) > 999
    assert (big["log_btc"] == 0).any(), "no whales must count as zero"
    everything = whale_table(frame, 10)
    assert (everything["log_count"].dropna() >= big["log_count"].dropna()).all()

    # A row that Spark wrote twice must not count twice
    pd.testing.assert_frame_equal(whale_table(pd.concat([frame, frame[-50:]]), 10), everything)

    # The producer stops during minutes 250-259: the incomplete minutes around it are left out,
    # and nothing is calculated across the gap
    gap = frame["window_start"].between(START + 250 * MINUTE, START + 259 * MINUTE)
    table = whale_table(frame[~gap], 10)
    minutes = set((table["log_btc"].dropna().index - START) // MINUTE)
    assert 248 in minutes and not minutes & set(range(249, 262)) and 262 in minutes
    minutes = set((table["log_activity"].dropna().index - START) // MINUTE)
    assert 248 in minutes and not minutes & set(range(249, 266)) and 266 in minutes

    result = StepByStepModel(WHALE_FEATURES, wait=WHALE_WAIT).update(everything)
    live = StepByStepModel(WHALE_FEATURES, wait=WHALE_WAIT)
    for end in range(50, 400, 11):
        live.update(whale_table(frame[frame["window_start"] <= START + end * MINUTE], 10))
    pd.testing.assert_frame_equal(live.update(everything), result)
    count, model, simple = accuracy(result)
    # These whales are pure chance, so a much better score would mean the model is cheating
    assert count > 250 and model < 0.62, f"accuracy {model} on random data"


if __name__ == "__main__":
    check_price()
    check_whales()
    print("OK: both models only learn from the past, skip gaps, and find what they should.")
