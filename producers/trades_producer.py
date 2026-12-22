"""Reads live Bitcoin trades from an exchange and sends them to the Kafka topic `trades`.

Uses Binance, and Coinbase as a backup when Binance can't be reached. If a connection drops, it
reconnects by itself. The message format is described in docs/message-formats.md.
"""
import argparse
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

import websocket
from confluent_kafka import Producer

TOPIC = "trades"
SILENCE_LIMIT = 30   # seconds without any message before we treat the connection as dead
MAX_WAIT = 30        # longest pause between connection attempts, in seconds
REPORT_EVERY = 10    # seconds between progress lines


def to_iso(moment):
    """Format a UTC datetime like 2026-12-20T09:38:09.139Z."""
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def parse_binance(message):
    if message.get("e") != "aggTrade":
        return None
    return {
        "trade_id": str(message["a"]),
        "event_time": to_iso(datetime.fromtimestamp(message["T"] / 1000, timezone.utc)),
        "price": float(message["p"]),
        "quantity": float(message["q"]),
        # m = true: the buyer was waiting in the order book, so the seller started the trade
        "side": "sell" if message["m"] else "buy",
        "source": "binance",
    }


def parse_coinbase(message):
    # "last_match" is an old trade that is repeated on every connect, so only "match" counts
    if message.get("type") != "match":
        return None
    return {
        "trade_id": str(message["trade_id"]),
        "event_time": to_iso(datetime.fromisoformat(message["time"].replace("Z", "+00:00"))),
        "price": float(message["price"]),
        "quantity": float(message["size"]),
        # Coinbase reports the side that was waiting in the order book, so we flip it
        "side": "sell" if message["side"] == "buy" else "buy",
        "source": "coinbase",
    }


# In order of preference: address, subscribe message, function that reads one message
SOURCES = {
    "binance": ("wss://stream.binance.com:9443/ws/btcusdt@aggTrade", None, parse_binance),
    "coinbase": (
        "wss://ws-feed.exchange.coinbase.com",
        {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["matches"]},
        parse_coinbase,
    ),
}


class TradeSender:
    """Sends trades to Kafka and prints a progress line every few seconds."""

    def __init__(self):
        self.kafka = Producer({
            "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            "enable.idempotence": True,  # a retry never writes the same message twice
            "linger.ms": 50,             # group messages briefly, which is more efficient
        })
        self.delivered = self.failed = self.unreadable = 0
        self.last_error = None
        self.last_report = time.monotonic()

    def on_delivery(self, error, _message):
        if error:
            self.failed += 1
            self.last_error = error
        else:
            self.delivered += 1

    def send(self, trade):
        while True:
            try:
                # Same key = same partition, which keeps the trades in order
                self.kafka.produce(TOPIC, key="BTC", value=json.dumps(trade),
                                   on_delivery=self.on_delivery)
                break
            except BufferError:  # Kafka is behind: wait for space
                self.kafka.poll(1)
        self.kafka.poll(0)
        if time.monotonic() - self.last_report >= REPORT_EVERY:
            self.last_report = time.monotonic()
            print(f"{trade['event_time']}  {trade['source']}  price {trade['price']:,.2f}  "
                  f"delivered {self.delivered}  failed {self.failed}  unreadable {self.unreadable}")
            # Reported here and not per trade, so a Kafka problem doesn't flood the log
            if self.last_error:
                print(f"Kafka did not accept some trades, last reason: {self.last_error}")
                self.last_error = None

    def close(self):
        waiting = self.kafka.flush(10)
        print(f"Stopped. Delivered {self.delivered}, failed {self.failed}, not sent {waiting}.")
        if self.last_error:
            print(f"Last reason: {self.last_error}")


def stream(source, sender):
    """Forward trades from one exchange until the connection breaks. Returns how many were read."""
    url, subscribe, parse = SOURCES[source]
    count = 0
    connection = None
    try:
        connection = websocket.create_connection(url, timeout=SILENCE_LIMIT)
        if subscribe:
            connection.send(json.dumps(subscribe))
        print(f"Connected to {source}")
        while True:
            text = connection.recv()
            if not text:
                raise ConnectionError("the exchange closed the connection")
            try:
                trade = parse(json.loads(text))
            except (ValueError, KeyError, TypeError, AttributeError) as error:
                sender.unreadable += 1
                print(f"Skipped an unreadable message ({error!r}): {text[:200]}")
                continue
            if trade:
                sender.send(trade)
                count += 1
    except (OSError, websocket.WebSocketException) as error:
        print(f"Lost {source}: {type(error).__name__}: {error}")
    finally:
        if connection:
            connection.close(timeout=1)
    return count


def main():
    options = argparse.ArgumentParser(description=__doc__)
    options.add_argument("--source", choices=SOURCES, help="use only this exchange")
    only = options.parse_args().source
    sources = [only] if only else list(SOURCES)

    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))  # sent by `docker compose stop`
    sender = TradeSender()
    wait = 1
    try:
        while True:
            for source in sources:
                if stream(source, sender):
                    wait = 1
                    break  # it did work, so start again from the preferred exchange
            print(f"Trying again in {wait} s")
            time.sleep(wait)
            wait = min(wait * 2, MAX_WAIT)
    except KeyboardInterrupt:
        pass
    finally:
        sender.close()


if __name__ == "__main__":
    main()
