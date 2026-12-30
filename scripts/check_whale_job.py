"""Tests the cleaning and per-minute summary of processing/whale_job.py with made-up transactions.

Needs no Kafka or internet, and doesn't touch the real results.
Run with: docker compose exec app python scripts/check_whale_job.py
"""
import json
import math
import os
import tempfile
from datetime import datetime, timedelta

from processing.trades_job import create_spark
from processing.whale_job import THRESHOLDS, parse_whales, summarise_per_minute


def tx(tx_id, time, amount_btc, source="blockchain.info", **other):
    return {"tx_id": tx_id, "event_time": f"2026-01-01T{time}Z", "amount_btc": amount_btc,
            "source": source, **other}


BATCHES = [
    [  # Normal transactions, out of order
        tx("a", "12:00:05.000", 15.0),
        tx("b", "12:00:30.000", 120.0),
        tx("c", "12:00:50.000", 55.0, source="mempool.space"),
        tx("d", "12:00:40.000", 5.0),                 # smaller than every whale size
        tx("a", "12:00:05.000", 15.0),                # duplicate in the same batch
    ],
    [  # Everything here is invalid
        "this is not JSON",
        {"tx_id": "x1"},
        tx("x2", "12:00:10.000", -5.0),
        tx("x3", "12:00:10.000", math.nan),
        tx("x4", "12:00:10.000", "a lot"),
        tx("x5", "12:00:10.000", 50.0, source="unknown"),
        tx("x6", "not a time", 50.0),
        tx("x7", "23:00:00.000", 50.0),               # far in the future
        tx(None, "12:00:10.000", 50.0),
        tx("", "12:00:10.000", 50.0),
    ],
    [tx("e", "12:05:30.000", 30.0)],                  # watermark is now 12:00:30
    [tx("f", "12:00:45.000", 200.0),                  # almost 5 min late: still counts for 12:00
     tx("b", "12:00:30.000", 120.0)],                 # duplicate in a later batch
    [tx("g", "12:06:10.000", 10.0)],                  # exactly 10 BTC; closes 12:00
    [tx("h", "12:00:55.000", 500.0)],                 # too late: must be ignored
    [tx("i", "12:20:00.000", 1.0)],                   # closes 12:05 and 12:06
]


def run(spark, folder):
    os.mkdir(f"{folder}/in")
    messages = spark.readStream.schema("value STRING, timestamp TIMESTAMP").parquet(f"{folder}/in")
    query = (summarise_per_minute(parse_whales(messages)).writeStream
             .format("memory").queryName("result").outputMode("append")
             .option("checkpointLocation", f"{folder}/checkpoint").start())
    arrival = datetime(2026, 1, 1, 12, 30)
    for number, batch in enumerate(BATCHES):
        rows = [(m if isinstance(m, str) else json.dumps(m), arrival + timedelta(seconds=number))
                for m in batch]
        (spark.createDataFrame(rows, "value STRING, timestamp TIMESTAMP")
         .coalesce(1).write.mode("append").parquet(f"{folder}/in"))
        query.processAllAvailable()
    query.stop()
    return {(row.window_start.strftime("%H:%M"), row.threshold_btc): (row.whale_count, row.btc_moved)
            for row in spark.sql("SELECT * FROM result").collect()}


def expected():
    """Minute 12:00 holds a (15), b (120), c (55) and f (200); 12:05 holds e (30); 12:06 holds g (10)."""
    minutes = {"12:00": [15.0, 120.0, 55.0, 200.0], "12:05": [30.0], "12:06": [10.0]}
    return {(minute, size): (sum(a >= size for a in amounts), sum(a for a in amounts if a >= size))
            for minute, amounts in minutes.items() for size in THRESHOLDS}


def main():
    spark = create_spark("check-whale-job")
    try:
        with tempfile.TemporaryDirectory() as folder:
            result = run(spark, folder)
    finally:
        spark.stop()

    wanted = expected()
    problems = []
    if set(result) != set(wanted):
        problems.append(f"expected rows {sorted(wanted)}, got {sorted(result)}")
    for key in sorted(set(result) & set(wanted)):
        (count, btc), (want_count, want_btc) = result[key], wanted[key]
        if count != want_count or not math.isclose(btc, want_btc, abs_tol=1e-9):
            problems.append(f"{key[0]} ≥ {key[1]} BTC: expected {want_count} whales / {want_btc} BTC, "
                            f"got {count} / {btc}")
    if problems:
        raise SystemExit("FAILED\n" + "\n".join(problems))
    print(f"OK: invalid, duplicate and too late transactions are dropped, and the counts for all "
          f"{len(THRESHOLDS)} whale sizes are right.")


if __name__ == "__main__":
    main()
