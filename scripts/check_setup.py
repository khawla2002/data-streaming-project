"""Checks that this machine is ready: live feeds, Kafka, and Spark reading from Kafka.

Run with: docker compose exec app python scripts/check_setup.py
"""
import json
import os
import sys
import tempfile
import uuid

import websocket
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
results = {}


def check(name, function):
    try:
        detail = function()
        results[name] = True
        print(f"[ OK ] {name}: {detail}")
    except Exception as error:
        results[name] = False
        print(f"[FAIL] {name}: {type(error).__name__}: {error}")


def first_message(url, subscribe=None, wanted=lambda message: True):
    """Connect to a live feed and wait for one real data message."""
    ws = websocket.create_connection(url, timeout=20)
    try:
        if subscribe:
            ws.send(json.dumps(subscribe))
        for _ in range(50):
            message = json.loads(ws.recv())
            if wanted(message):
                return message
        raise RuntimeError("connected, but no data message arrived")
    finally:
        ws.close()


def binance():
    message = first_message("wss://stream.binance.com:9443/ws/btcusdt@aggTrade",
                            wanted=lambda m: m.get("e") == "aggTrade")
    return f"BTC price {float(message['p']):,.2f}"


def coinbase():
    message = first_message(
        "wss://ws-feed.exchange.coinbase.com",
        {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["matches"]},
        lambda m: m.get("type") in ("match", "last_match"))
    return f"BTC price {float(message['price']):,.2f}"


def blockchain():
    message = first_message("wss://ws.blockchain.info/inv", {"op": "unconfirmed_sub"},
                            lambda m: m.get("op") == "utx")
    total = sum(output["value"] for output in message["x"]["out"]) / 100_000_000
    return f"received a transaction of {total:.4f} BTC"


def topics():
    found = set(AdminClient({"bootstrap.servers": SERVERS}).list_topics(timeout=10).topics)
    missing = {"trades", "whale_tx", "setup_check"} - found
    if missing:
        raise RuntimeError(f"missing topics: {sorted(missing)}")
    return "topics exist"


def kafka_to_spark():
    """Send 4 test records (1 invalid) and let Spark clean them and sum them per minute."""
    run_id = str(uuid.uuid4())
    records = [
        {"run_id": run_id, "event_time": "2026-01-01T12:00:10.000Z", "quantity": 1.0},
        {"run_id": run_id, "event_time": "2026-01-01T12:00:50.000Z", "quantity": 2.0},
        {"run_id": run_id, "event_time": "2026-01-01T12:01:10.000Z", "quantity": 5.0},
        {"run_id": run_id, "event_time": "2026-01-01T12:01:20.000Z", "quantity": -9.0},
    ]
    errors = []
    producer = Producer({"bootstrap.servers": SERVERS, "message.timeout.ms": 15000})
    for record in records:
        producer.produce("setup_check", json.dumps(record),
                         callback=lambda err, _: errors.append(err) if err else None)
    if producer.flush(20) or errors:
        raise RuntimeError(f"could not write to Kafka: {errors}")

    spark = (SparkSession.builder.master("local[2]").appName("check-setup")
             .config("spark.sql.shuffle.partitions", 2)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        windows = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", SERVERS)
            .option("subscribe", "setup_check")
            .option("startingOffsets", "earliest").load()
            .select(F.from_json(F.col("value").cast("string"),
                                "run_id STRING, event_time TIMESTAMP, quantity DOUBLE").alias("r"))
            .select("r.*")
            .where((F.col("run_id") == run_id) & (F.col("quantity") > 0))
            .withWatermark("event_time", "1 minute")
            .groupBy(F.window("event_time", "1 minute")).agg(F.sum("quantity").alias("total")))
        with tempfile.TemporaryDirectory(dir="/data") as checkpoint:
            query = (windows.writeStream.format("memory").queryName("result")
                     .outputMode("complete").option("checkpointLocation", checkpoint)
                     .trigger(availableNow=True).start())
            if not query.awaitTermination(120):
                query.stop()
                raise RuntimeError("Spark did not finish within 2 minutes")
            totals = [row.total for row in
                      spark.sql("SELECT total FROM result ORDER BY window.start").collect()]
    finally:
        spark.stop()
    if totals != [3.0, 5.0]:
        raise RuntimeError(f"expected per-minute totals [3.0, 5.0], got {totals}")
    return "Spark read, cleaned and summed the test records correctly"


check("Binance feed", binance)
check("Coinbase feed (backup)", coinbase)
check("Blockchain feed", blockchain)
check("Kafka", topics)
check("Kafka to Spark", kafka_to_spark)

# One working exchange is enough: Coinbase is the backup for Binance
exchange_ok = results["Binance feed"] or results["Coinbase feed (backup)"]
ready = exchange_ok and all(results[n] for n in ("Blockchain feed", "Kafka", "Kafka to Spark"))
print("\nREADY: your setup works." if ready else "\nNOT READY: see the FAIL lines above.")
sys.exit(0 if ready else 1)
