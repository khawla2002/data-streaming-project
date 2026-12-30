"""Runs the price model and the whale model on the live data, and saves the results.

Needs the Spark job (processing/trades_job.py) to be running. Easiest is to start everything with:
    ./scripts/run.sh predict
Results: /data/predictions/price.parquet and whales.parquet, described in docs/message-formats.md.
"""
import argparse
import glob
import json
import os
import signal
import threading

import pandas as pd
from confluent_kafka import Consumer, TopicPartition

from ml.models import (MIN_TRAINING, PRICE_FEATURES, WHALE_FEATURES, WHALE_SIZES, WHALE_WAIT,
                       StepByStepModel, accuracy, price_table, whale_table)

TRADES = "/data/trades_per_minute"
OUTPUT = "/data/predictions"
CHECK_EVERY = 10   # seconds


class TradeMinutes:
    """Reads the files of the Spark job, each file once."""

    def __init__(self):
        self.files = {}

    def read(self):
        for path in glob.glob(f"{TRADES}/*.parquet"):
            if path not in self.files:
                try:
                    self.files[path] = pd.read_parquet(path)
                except (OSError, ValueError):   # Spark is still writing it: try again next time
                    pass
        filled = [frame for frame in self.files.values() if len(frame)]
        if not filled:
            return None
        rows = pd.concat(filled, ignore_index=True)
        rows["window_start"] = pd.to_datetime(rows["window_start"], utc=True)
        return rows


class WhaleTransactions:
    """Reads the topic `whale_tx`, each message once.

    To be replaced by the per-minute results of the Spark job for whales once that exists.
    """

    def __init__(self):
        self.kafka = Consumer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                               "group.id": "whale-model", "enable.auto.commit": False})
        self.partition = TopicPartition("whale_tx", 0)
        start, _ = self.kafka.get_watermark_offsets(self.partition, timeout=10)
        self.kafka.assign([TopicPartition("whale_tx", 0, start)])
        self.position = start
        self.rows = {}

    def read(self):
        _, end = self.kafka.get_watermark_offsets(self.partition, timeout=10)
        while self.position < end:
            messages = self.kafka.consume(5000, timeout=5)
            if not messages:
                break
            for message in messages:
                if message.error():
                    continue
                self.position = message.offset() + 1
                try:
                    tx = json.loads(message.value())
                    row = (pd.Timestamp(tx["event_time"]).floor("min"),
                           pd.Timestamp(message.timestamp()[1], unit="ms", tz="UTC").floor("min"),
                           float(tx["amount_btc"]))
                    self.rows.setdefault(tx["tx_id"], row)
                except (ValueError, KeyError, TypeError):
                    continue
        if not self.rows:
            return None
        return pd.DataFrame(self.rows.values(), columns=["minute", "arrived", "amount_btc"])


def save(frame, name):
    """Replace the file in one step, so the dashboard never reads a half-written one."""
    os.makedirs(OUTPUT, exist_ok=True)
    frame.reset_index().to_parquet(f"{OUTPUT}/{name}.tmp", index=False)
    os.replace(f"{OUTPUT}/{name}.tmp", f"{OUTPUT}/{name}.parquet")


def describe(name, result, question):
    last = result.iloc[-1]
    text = f"{result.index[-1]:%d %b %H:%M} UTC  {name}: "
    if pd.isna(last["unusual_score"]):
        return text + f"learning, {len(result)} of {MIN_TRAINING} usable minutes"
    text += f"unusual score {last['unusual_score']:.0f}/100{' UNUSUAL' if last['is_unusual'] else ''}"
    if pd.isna(last["chance_active"]):
        return text + ", prediction still learning"
    text += f", {question}: {last['chance_active']:.0%}"
    count, model, simple = accuracy(result)
    if count:
        text += f"  (right so far {model:.0%} of {count}, simple guess {simple:.0%})"
    return text


def main():
    options = argparse.ArgumentParser(description=__doc__)
    options.add_argument("--size", type=int, choices=WHALE_SIZES, default=50, metavar="BTC",
                         help="whale size to print, 10 to 100 in steps of 10; all sizes are saved")
    size_shown = options.parse_args().size

    stopping = threading.Event()
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stopping.set())

    trades, whales = TradeMinutes(), WhaleTransactions()
    price_model = StepByStepModel(PRICE_FEATURES)
    whale_models = {size: StepByStepModel(WHALE_FEATURES, wait=WHALE_WAIT) for size in WHALE_SIZES}
    price_minutes = whale_minutes = 0
    print("Models started. The first results can take a moment if there is much data.")

    while not stopping.is_set():
        rows = trades.read()
        if rows is not None:
            result = price_model.update(price_table(rows))
            if len(result) > price_minutes:
                price_minutes = len(result)
                save(result, "price")
                print(describe("Price", result, "chance of a bigger move than usual in the next 5 min"))
        rows = whales.read()
        if rows is not None:
            results = {size: model.update(whale_table(rows, size))
                       for size, model in whale_models.items()}
            if len(results[size_shown]) > whale_minutes:
                whale_minutes = len(results[size_shown])
                save(pd.concat(results, names=["whale_size", "minute"]), "whales")
                print(describe(f"Whales >= {size_shown} BTC", results[size_shown],
                               "chance of more BTC moved than usual in the next 5 min"))
        stopping.wait(CHECK_EVERY)
    print("Models stopped")


if __name__ == "__main__":
    main()
