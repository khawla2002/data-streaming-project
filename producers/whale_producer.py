"""Streams large Bitcoin transactions from blockchain.info into the Kafka topic `whale_tx`.

Every unconfirmed transaction whose outputs add up to at least MIN_BTC (default 1 BTC) is sent.
The dashboard then lets the user raise the threshold (1-100 BTC) without restarting this producer.

Run with: docker compose up -d whale-producer   (logs: docker compose logs -f whale-producer)
"""
import json
import logging
import os
import time
from collections import OrderedDict
from datetime import datetime, timezone

import websocket
from confluent_kafka import Producer

FEED_URL = "wss://ws.blockchain.info/inv"
TOPIC = "whale_tx"
SATOSHI_PER_BTC = 100_000_000
MIN_BTC = float(os.environ.get("WHALE_MIN_BTC", "1"))
PING_EVERY = 30          # seconds; keeps the connection alive when the feed is quiet
RECV_TIMEOUT = 60        # seconds without any message before we reconnect
SEEN_MAX = 50_000        # remember this many tx ids, so a reconnect sends no duplicates

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("whale-producer")


class SeenIds:
    """A bounded set of recent transaction ids (oldest dropped first)."""

    def __init__(self, size):
        self.size, self.ids = size, OrderedDict()

    def add(self, tx_id):
        """Return True if tx_id is new."""
        if tx_id in self.ids:
            return False
        self.ids[tx_id] = None
        if len(self.ids) > self.size:
            self.ids.popitem(last=False)
        return True


def to_record(message):
    """Turn one feed message into a `whale_tx` record, or None if it is not a valid transaction."""
    if message.get("op") != "utx":
        return None
    tx = message.get("x") or {}
    tx_id, seen_at, outputs = tx.get("hash"), tx.get("time"), tx.get("out")
    if not isinstance(tx_id, str) or not isinstance(seen_at, (int, float)) or not isinstance(outputs, list):
        return None
    values = [o.get("value") for o in outputs if isinstance(o, dict)]
    if not values or not all(isinstance(v, int) and v >= 0 for v in values):
        return None
    amount = sum(values) / SATOSHI_PER_BTC
    if amount <= 0:
        return None
    event_time = datetime.fromtimestamp(seen_at, tz=timezone.utc)
    return {
        "tx_id": tx_id,
        "event_time": event_time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "amount_btc": round(amount, 8),
        "source": "blockchain.info",
    }


def on_delivery(error, message):
    if error:
        log.error("Kafka could not store %s: %s", message.key(), error)


def stream(producer, seen):
    """Read the feed until the connection drops. Raises on connection errors."""
    ws = websocket.create_connection(FEED_URL, timeout=RECV_TIMEOUT)
    try:
        ws.send(json.dumps({"op": "unconfirmed_sub"}))
        log.info("Connected to %s, sending transactions >= %s BTC to '%s'", FEED_URL, MIN_BTC, TOPIC)
        last_ping, counts = time.monotonic(), {"seen": 0, "sent": 0, "skipped": 0}
        while True:
            if time.monotonic() - last_ping > PING_EVERY:
                ws.send(json.dumps({"op": "ping"}))
                last_ping = time.monotonic()
                log.info("Last %ss: %d transactions, %d sent, %d unreadable",
                         PING_EVERY, counts["seen"], counts["sent"], counts["skipped"])
                counts = dict.fromkeys(counts, 0)
            raw = ws.recv()
            try:
                message = json.loads(raw)
            except (TypeError, ValueError):
                counts["skipped"] += 1
                continue
            if message.get("op") == "pong":
                continue
            record = to_record(message)
            if record is None:
                counts["skipped"] += 1
                continue
            counts["seen"] += 1
            if record["amount_btc"] >= MIN_BTC and seen.add(record["tx_id"]):
                producer.produce(TOPIC, key=record["tx_id"], value=json.dumps(record),
                                 on_delivery=on_delivery)
                counts["sent"] += 1
            producer.poll(0)
    finally:
        ws.close()


def main():
    producer = Producer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "enable.idempotence": True,   # no duplicates if Kafka retries a send
        "linger.ms": 50,
    })
    seen, delay = SeenIds(SEEN_MAX), 1
    try:
        while True:
            started = time.monotonic()
            try:
                stream(producer, seen)
            except Exception as error:   # network drop, timeout, feed closed the connection
                log.warning("Feed connection lost (%s: %s)", type(error).__name__, error)
            producer.flush(10)
            # Reset the back-off after a connection that worked for a while
            delay = 1 if time.monotonic() - started > 60 else min(delay * 2, 60)
            log.info("Reconnecting in %ss", delay)
            time.sleep(delay)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
