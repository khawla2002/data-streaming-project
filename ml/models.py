"""The price model and the whale model: tables of features, and learning step by step.

Each model gives two results for every minute:
- How unusual was this minute? (Isolation Forest)
- How likely is more activity than usual in the next 5 minutes? (logistic regression)

"Activity" is how far the price moved (price model) or how much BTC whales moved (whale model).
"Usual" is the median activity in the minutes the model has learned from.
"""
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

MINUTE = pd.Timedelta(minutes=1)
HORIZON = 5          # minutes that a prediction looks ahead
MIN_TRAINING = 60    # minutes needed before a model starts
RETRAIN_EVERY = 30   # minutes
UNUSUAL_FROM = 98    # a minute is unusual if it is stranger than 98% of the minutes learned from

WHALE_SIZES = range(10, 101, 10)   # BTC
# The Spark job writes a minute about 5.5 minutes after it ended, because it waits for late transactions
WHALE_WAIT = 6

PRICE_FEATURES = ["return_pct", "range_pct", "volatility_pct", "log_volume", "log_trades",
                  "buy_share", "activity"]
WHALE_FEATURES = ["log_count", "log_btc", "log_activity"]


def on_every_minute(frame):
    """Add empty rows for missing minutes, so nothing is calculated across a gap."""
    if frame.empty:
        return frame
    return frame.reindex(pd.date_range(frame.index.min(), frame.index.max(), freq=MINUTE))


def price_table(trades):
    """Features per minute, from the rows of /data/trades_per_minute."""
    trades = trades.drop_duplicates("window_start").set_index("window_start").sort_index()
    known = trades.index
    # The first and last minute of a producer run are incomplete. The newest minute is kept,
    # because we can't know yet whether another one follows.
    complete = (known - MINUTE).isin(known) & ((known + MINUTE).isin(known) | (known == known.max()))
    t = on_every_minute(trades[complete & (trades["source"] != "mixed")])
    high, low = t["high"].rolling(HORIZON).max(), t["low"].rolling(HORIZON).min()
    return pd.DataFrame({
        "return_pct": (t["close"] / t["open"] - 1) * 100,
        "range_pct": (t["high"] / t["low"] - 1) * 100,
        "volatility_pct": t["volatility_pct"],
        "log_volume": np.log1p(t["volume_btc"]),
        "log_trades": np.log1p(t["trade_count"]),
        "buy_share": t["buy_share"],
        "activity": (high / low - 1) * 100,
    })


def whale_table(whales, size):
    """Features per minute for one whale size, from the rows of /data/whales_per_minute."""
    w = whales[whales["threshold_btc"] == size]
    w = w.drop_duplicates("window_start").set_index("window_start").sort_index()
    known = w.index
    # A minute without whales has a row with zeros, so a missing row means the producer was not
    # running. Around such a gap the minutes are incomplete: one before it, and two after it because
    # the first transactions after a start carry older times. The newest minute is kept, as for prices.
    complete = ((known - MINUTE).isin(known) & (known - 2 * MINUTE).isin(known)
                & ((known + MINUTE).isin(known) | (known == known.max())))
    w = on_every_minute(w.loc[complete, ["whale_count", "btc_moved"]])
    activity = w["btc_moved"].rolling(HORIZON).sum()
    return pd.DataFrame({
        "log_count": np.log1p(w["whale_count"]),
        "log_btc": np.log1p(w["btc_moved"]),
        "log_activity": np.log1p(activity),
        "activity": activity,
    })


class StepByStepModel:
    """Goes through the minutes in order and only ever learns from minutes before the current one.

    That way old data and live data are treated the same, and the accuracy is honest.
    """

    def __init__(self, features, wait=0):
        self.features = features
        # Minutes between a row and the end of the 5 minutes it predicts. With a waiting time,
        # the prediction skips the minutes that have already passed when it is made.
        self.ahead = wait + HORIZON
        self.done = {}
        self.since_training = 0
        self.unusual_model = self.active_model = None

    def update(self, table):
        """Score the new minutes in `table` and return the results of all minutes so far."""
        rows = table.dropna(subset=self.features)
        # `activity` covers the last 5 minutes, so moved back it is what followed each row
        outcome = table["activity"].shift(-self.ahead, freq=MINUTE).reindex(rows.index)
        last = max(self.done, default=None)
        new = rows if last is None else rows[rows.index > last]
        while len(new):
            if self.unusual_model is None or self.since_training >= RETRAIN_EVERY:
                self._train(rows, outcome, new.index[0])
            trained = self.unusual_model is not None
            batch = new.iloc[:RETRAIN_EVERY - self.since_training if trained else 1]
            self._score(batch)
            self.since_training += len(batch)
            new = new.iloc[len(batch):]
        return self._results(outcome)

    def _train(self, rows, outcome, now):
        past = rows[rows.index < now]
        if len(past) < MIN_TRAINING:
            return
        self.since_training = 0
        self.unusual_model = IsolationForest(random_state=0).fit(past[self.features])
        self.normal_scores = np.sort(-self.unusual_model.score_samples(past[self.features]))

        # Only minutes whose 5 following minutes were already known at this moment
        known = outcome[outcome.index <= now - self.ahead * MINUTE].dropna()
        if len(known) < MIN_TRAINING:
            return
        self.usual = known.median()
        active = known > self.usual
        if active.nunique() == 2:
            self.active_model = make_pipeline(StandardScaler(), LogisticRegression())
            self.active_model.fit(rows.loc[known.index, self.features], active)

    def _score(self, batch):
        x = batch[self.features]
        result = pd.DataFrame(index=batch.index, columns=[
            "unusual_score", "chance_active", "usual_activity", "simple_guess"], dtype=float)
        if self.unusual_model is not None:
            scores = -self.unusual_model.score_samples(x)
            result["unusual_score"] = (np.searchsorted(self.normal_scores, scores)
                                       / len(self.normal_scores) * 100)
        if self.active_model is not None:
            result["chance_active"] = self.active_model.predict_proba(x)[:, 1]
            result["usual_activity"] = self.usual
            # To compare with: "the next minutes will be like the last ones"
            result["simple_guess"] = (batch["activity"] > self.usual).astype(float)
        self.done.update(result.to_dict("index"))

    def _results(self, outcome):
        columns = ["unusual_score", "chance_active", "usual_activity", "simple_guess"]
        result = pd.DataFrame.from_dict(self.done, orient="index", columns=columns, dtype=float)
        result.index = pd.DatetimeIndex(result.index, name="minute")
        result["is_unusual"] = result["unusual_score"] >= UNUSUAL_FROM
        result["actual_activity"] = outcome.reindex(result.index)
        was_active = (result["actual_activity"] > result["usual_activity"]).astype(float)
        checked = result["actual_activity"].notna() & result["chance_active"].notna()
        result["was_active"] = was_active.where(checked)
        return result


def accuracy(result):
    """(minutes checked, share the model had right, share the simple guess had right)"""
    checked = result.dropna(subset=["was_active"])
    if checked.empty:
        return 0, None, None
    model = ((checked["chance_active"] > 0.5) == (checked["was_active"] == 1)).mean()
    simple = (checked["simple_guess"] == checked["was_active"]).mean()
    return len(checked), model, simple
