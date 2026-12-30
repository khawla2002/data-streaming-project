"""Spark job: cleans the on-chain whale transactions from Kafka and summarises them per minute.

Reads the topic `whale_tx` and writes, for every minute and every whale size (10, 20, ... 100 BTC),
the number of whales and the BTC they moved (Parquet) to /data/whales_per_minute.
The columns are described in docs/message-formats.md.

Run with: docker compose exec app python processing/whale_job.py   (Ctrl+C to stop)
After a restart it continues where it stopped, thanks to the checkpoint.
"""
import os
import signal
import threading

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

from processing.trades_job import create_spark

TOPIC = "whale_tx"
OUTPUT = "/data/whales_per_minute"
CHECKPOINT = "/data/checkpoints/whales_per_minute"

WINDOW = "1 minute"
# How long we wait for late transactions before a minute is final. The feed's times run about
# 100 seconds behind, and not always by the same amount, so we wait well beyond that.
WATERMARK = "5 minutes"
TRIGGER = "10 seconds"

# The whale sizes the dashboard slider offers: a whale is a transaction of at least this many BTC
THRESHOLDS = list(range(10, 101, 10))

SCHEMA = "tx_id STRING, event_time TIMESTAMP, amount_btc DOUBLE, source STRING"


def read_whales(spark):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")     # only used on the very first start
            .option("maxOffsetsPerTrigger", 200_000)   # catch up in pieces after a long stop
            .option("failOnDataLoss", "false")         # Kafka deletes messages after 7 days
            .load())


def parse_whales(messages):
    """Read the JSON of each Kafka message and add a column `valid`."""
    txs = (messages
           .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("tx"),
                   F.col("timestamp").alias("kafka_time"))
           .select("tx.*", "kafka_time"))
    valid = (
        F.col("tx_id").isNotNull() & (F.length("tx_id") > 0)
        # The upper limit also rejects NaN, which Spark treats as larger than any number.
        # No transaction can move more than the 21 million BTC that will ever exist.
        & (F.col("amount_btc") > 0) & (F.col("amount_btc") < 21_000_000)
        & F.col("source").isin("blockchain.info", "mempool.space")
        # One time far in the future would push the watermark forward and make Spark drop all
        # the normal transactions that follow
        & (F.col("event_time") <= F.col("kafka_time") + F.expr("INTERVAL 1 MINUTE"))
    )
    # A missing field makes the check null instead of false
    return txs.withColumn("valid", F.coalesce(valid, F.lit(False)))


def summarise_per_minute(txs):
    """Drop invalid, duplicate and too late transactions; one row per minute and whale size."""
    per_size = []
    for size in THRESHOLDS:
        is_whale = F.col("amount_btc") >= size
        per_size += [F.count(F.when(is_whale, True)).alias(f"count_{size}"),
                     F.coalesce(F.sum(F.when(is_whale, F.col("amount_btc"))), F.lit(0.0))
                      .alias(f"btc_{size}")]
    minutes = (
        txs.where("valid")
        .withWatermark("event_time", WATERMARK)
        # The producer can send a transaction again after it restarts
        .dropDuplicatesWithinWatermark(["tx_id"])
        .groupBy(F.window("event_time", WINDOW))
        .agg(*per_size)
    )
    # Turn the 10 count/BTC column pairs into 10 rows, so the dashboard can just filter on the size
    rows = F.explode(F.array(*[
        F.struct(F.lit(size).alias("threshold_btc"),
                 F.col(f"count_{size}").alias("whale_count"),
                 F.col(f"btc_{size}").alias("btc_moved"))
        for size in THRESHOLDS]))
    return (minutes
            .select(F.col("window.start").alias("window_start"),
                    F.col("window.end").alias("window_end"), rows.alias("row"))
            .select("window_start", "window_end", "row.*"))


class ProgressPrinter(StreamingQueryListener):
    """Prints one line for every batch that contained transactions."""

    def onQueryStarted(self, event):
        print(f"Started. A minute is written about {WATERMARK} after it has ended.")

    def onQueryProgress(self, event):
        counts = event.progress.observedMetrics.get("quality")
        if counts and counts["received"]:
            late = sum(state.numRowsDroppedByWatermark for state in event.progress.stateOperators)
            print(f"{event.progress.timestamp}  received {counts['received']}  "
                  f"invalid {counts['invalid'] or 0}  too late {late}")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def main():
    spark = create_spark("whales-per-minute")
    spark.streams.addListener(ProgressPrinter())
    txs = parse_whales(read_whales(spark)).observe(
        "quality", F.count("*").alias("received"),
        F.sum((~F.col("valid")).cast("int")).alias("invalid"))
    query = (summarise_per_minute(txs).writeStream
             .format("parquet").outputMode("append")
             .option("path", OUTPUT).option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER).start())

    # Only set a flag: Spark's own Ctrl+C handler interrupts the wait below and prints errors
    stopping = threading.Event()
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stopping.set())
    while not stopping.is_set():
        if query.awaitTermination(1):   # raises an error if the query failed
            break
    print("Stopping")
    query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
