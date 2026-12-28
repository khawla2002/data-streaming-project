"""Tests the cleaning and per-minute summary of processing/trades_job.py with made-up trades.

Needs no Kafka or internet, and doesn't touch the real results.
Run with: docker compose exec app python scripts/check_trades_job.py
"""
import json
import math
import os
import tempfile
from datetime import datetime, timedelta

from processing.trades_job import create_spark, parse_trades, summarise_per_minute


def trade(number, time, price=100.0, quantity=1.0, side="buy", source="binance", **other):
    return {"trade_id": str(number), "event_time": f"2026-01-01T{time}Z", "price": price,
            "quantity": quantity, "side": side, "source": source, **other}


BATCHES = [
    [  # Normal trades, out of order. Ids 9 and 10 share a time, so the id decides which is last.
        trade(10, "12:00:50.000", price=104.0),
        trade(1, "12:00:05.000", price=100.0),
        trade(9, "12:00:50.000", price=96.0, quantity=2.0, side="sell"),
        trade(1, "12:00:05.000", price=100.0),        # duplicate in the same batch
    ],
    [  # Everything here is invalid
        "this is not JSON",
        {"trade_id": "20"},
        trade(21, "12:00:10.000", price=-5.0),
        trade(22, "12:00:10.000", price=math.nan),
        trade(23, "12:00:10.000", quantity=0),
        trade(24, "12:00:10.000", quantity="a lot"),
        trade(25, "12:00:10.000", side="unknown"),
        trade(26, "12:00:10.000", source="unknown"),
        trade(27, "not a time"),
        trade(28, "23:00:00.000"),                    # far in the future
        trade(None, "12:00:10.000") | {"trade_id": None},
    ],
    [trade(30, "12:01:05.000", price=200.0)],         # watermark is now 12:00:55
    [trade(31, "12:00:58.000", price=100.0),          # a bit late: still counts for 12:00
     trade(10, "12:00:50.000", price=104.0)],         # duplicate in a later batch
    [trade(32, "12:01:40.000", price=200.0, source="coinbase")],   # closes 12:00
    [trade(33, "12:00:30.000", price=999.0)],         # too late: must be ignored
    [trade(34, "12:03:00.000")],                      # closes 12:01
]


def run(spark, folder):
    os.mkdir(f"{folder}/in")
    messages = spark.readStream.schema("value STRING, timestamp TIMESTAMP").parquet(f"{folder}/in")
    query = (summarise_per_minute(parse_trades(messages)).writeStream
             .format("memory").queryName("result").outputMode("append")
             .option("checkpointLocation", f"{folder}/checkpoint").start())
    arrival = datetime(2026, 1, 1, 12, 5)
    for number, batch in enumerate(BATCHES):
        rows = [(m if isinstance(m, str) else json.dumps(m), arrival + timedelta(seconds=number))
                for m in batch]
        (spark.createDataFrame(rows, "value STRING, timestamp TIMESTAMP")
         .coalesce(1).write.mode("append").parquet(f"{folder}/in"))
        query.processAllAvailable()
    query.stop()
    return [row.asDict() for row in
            spark.sql("SELECT * FROM result ORDER BY window_start").collect()]


def main():
    spark = create_spark("check-trades-job")
    try:
        with tempfile.TemporaryDirectory() as folder:
            result = run(spark, folder)
    finally:
        spark.stop()

    # Minute 12:00 holds trades 1, 9, 10 and 31, with prices 100, 96, 104 and 100
    expected = [
        {"open": 100.0, "high": 104.0, "low": 96.0, "close": 100.0, "avg_price": 100.0,
         "trade_count": 4, "volume_btc": 5.0, "buy_share": 0.6,
         "volatility_pct": math.sqrt(8), "source": "binance"},
        {"open": 200.0, "high": 200.0, "low": 200.0, "close": 200.0, "avg_price": 200.0,
         "trade_count": 2, "volume_btc": 2.0, "buy_share": 1.0,
         "volatility_pct": 0.0, "source": "mixed"},
    ]
    problems = []
    if len(result) != len(expected):
        problems.append(f"expected {len(expected)} minutes, got {len(result)}: {result}")
    for row, wanted in zip(result, expected):
        for name, value in wanted.items():
            same = (row[name] == value if isinstance(value, str)
                    else math.isclose(row[name], value, abs_tol=1e-9))
            if not same:
                problems.append(f"{row['window_start']} {name}: expected {value}, got {row[name]}")
    if problems:
        raise SystemExit("FAILED\n" + "\n".join(problems))
    print("OK: invalid, duplicate and too late trades are dropped, and the summary is right.")


if __name__ == "__main__":
    main()
