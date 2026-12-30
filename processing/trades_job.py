"""Spark job: cleans the live trades from Kafka and summarises them per minute.

Reads the topic `trades` and writes one row per minute (Parquet) to /data/trades_per_minute.
The columns are described in docs/message-formats.md.

Run with: docker compose exec app python processing/trades_job.py   (Ctrl+C to stop)
After a restart it continues where it stopped, thanks to the checkpoint.
"""
import os
import signal
import threading

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

TOPIC = "trades"
OUTPUT = "/data/trades_per_minute"
CHECKPOINT = "/data/checkpoints/trades_per_minute"

WINDOW = "1 minute"
# How long we wait for late trades before a minute is final. Trades normally arrive within 0.5 s.
WATERMARK = "10 seconds"
TRIGGER = "10 seconds"

SCHEMA = """trade_id STRING, event_time TIMESTAMP, price DOUBLE, quantity DOUBLE,
            side STRING, source STRING"""


def read_trades(spark):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP_SERVERS"])
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")     # only used on the very first start
            .option("maxOffsetsPerTrigger", 500_000)   # catch up in pieces after a long stop
            .option("failOnDataLoss", "false")         # Kafka deletes messages after 7 days
            .load())


def parse_trades(messages):
    """Read the JSON of each Kafka message and add a column `valid`."""
    trades = (messages
              .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("trade"),
                      F.col("timestamp").alias("kafka_time"))
              .select("trade.*", "kafka_time"))
    valid = (
        F.col("trade_id").isNotNull()
        # The upper limits also reject NaN, which Spark treats as larger than any number
        & (F.col("price") > 0) & (F.col("price") < 10_000_000)
        & (F.col("quantity") > 0) & (F.col("quantity") < 21_000_000)
        & F.col("side").isin("buy", "sell")
        & F.col("source").isin("binance", "coinbase")
        # One time far in the future would push the watermark forward and make Spark drop all
        # the normal trades that follow
        & (F.col("event_time") <= F.col("kafka_time") + F.expr("INTERVAL 1 MINUTE"))
    )
    # A missing field makes the check null instead of false
    return trades.withColumn("valid", F.coalesce(valid, F.lit(False)))


def summarise_per_minute(trades):
    """Drop invalid, duplicate and too late trades, and make one row per minute."""
    order = F.struct("event_time", F.col("trade_id").cast("long"))
    buy_volume = F.sum(F.when(F.col("side") == "buy", F.col("quantity")).otherwise(0.0))
    return (
        trades.where("valid")
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["source", "trade_id"])
        .groupBy(F.window("event_time", WINDOW))
        .agg(
            F.min_by("price", order).alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", order).alias("close"),
            F.avg("price").alias("avg_price"),
            F.count("*").alias("trade_count"),
            F.sum("quantity").alias("volume_btc"),
            (buy_volume / F.sum("quantity")).alias("buy_share"),
            (F.stddev_pop("price") / F.avg("price") * 100).alias("volatility_pct"),
            # Dollar and USDT prices differ slightly, so a minute with both must be recognisable
            F.when(F.min("source") == F.max("source"), F.min("source"))
             .otherwise("mixed").alias("source"),
        )
        .select(F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"), "*")
        .drop("window")
    )


class ProgressPrinter(StreamingQueryListener):
    """Prints one line for every batch that contained trades."""

    def onQueryStarted(self, event):
        print("Started. A minute is written shortly after it has ended.")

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


def create_spark(name):
    spark = (SparkSession.builder.master("local[2]").appName(name)
             .config("spark.sql.shuffle.partitions", 1)   # little data: more only adds overhead
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def main():
    spark = create_spark("trades-per-minute")
    spark.streams.addListener(ProgressPrinter())
    trades = parse_trades(read_trades(spark)).observe(
        "quality", F.count("*").alias("received"),
        F.sum((~F.col("valid")).cast("int")).alias("invalid"))
    query = (summarise_per_minute(trades).writeStream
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
