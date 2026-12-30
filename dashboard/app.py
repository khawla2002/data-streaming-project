"""Live dashboard. For now: the whale feed, with a slider for the whale size (10-100 BTC).

The per-minute chart comes from the Spark job processing/whale_job.py (/data/whales_per_minute);
the numbers at the top and the feed of latest transactions are read straight from Kafka.

Run with: docker compose exec -d app streamlit run dashboard/app.py
Then open http://localhost:8501
"""
import glob
import json
import os
import time
import uuid

import pandas as pd
import plotly.express as px
import streamlit as st
from confluent_kafka import Consumer, TopicPartition

SERVERS = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
TOPIC = "whale_tx"
REFRESH_SECONDS = 5
MAX_MESSAGES = 50_000
SPARK_RESULTS = "/data/whales_per_minute"

st.set_page_config(page_title="Bitcoin whale monitor", layout="wide")


def read_whales(minutes):
    """Read all `whale_tx` records of the last `minutes` minutes straight from Kafka."""
    consumer = Consumer({"bootstrap.servers": SERVERS, "group.id": f"dashboard-{uuid.uuid4()}",
                         "enable.auto.commit": False})
    try:
        since_ms = int((time.time() - minutes * 60) * 1000)
        partitions = consumer.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
        start = consumer.offsets_for_times(
            [TopicPartition(TOPIC, p, since_ms) for p in partitions], timeout=10)
        ends = {p: consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=10)[1]
                for p in partitions}
        todo = {tp.partition for tp in start if 0 <= tp.offset < ends[tp.partition]}
        consumer.assign([tp for tp in start if tp.partition in todo])
        records = []
        while todo and len(records) < MAX_MESSAGES:
            message = consumer.poll(2)
            if message is None:
                break
            if message.error():
                continue
            try:
                records.append(json.loads(message.value()))
            except ValueError:
                pass
            if message.offset() + 1 >= ends[message.partition()]:
                todo.discard(message.partition())
    finally:
        consumer.close()
    frame = pd.DataFrame(records, columns=["tx_id", "event_time", "amount_btc", "source"])
    frame["event_time"] = pd.to_datetime(frame["event_time"], utc=True, errors="coerce")
    frame["amount_btc"] = pd.to_numeric(frame["amount_btc"], errors="coerce")
    return frame.dropna(subset=["event_time", "amount_btc"]).drop_duplicates("tx_id")


def read_minutes(threshold, minutes):
    """Rows of the whale job for one whale size, for the last `minutes` minutes."""
    files = glob.glob(f"{SPARK_RESULTS}/part-*.parquet")
    columns = ["window_start", "whale_count", "btc_moved"]
    if not files:
        return pd.DataFrame(columns=columns)
    since = pd.Timestamp.now(tz="UTC") - pd.Timedelta(minutes=minutes)
    frame = pd.read_parquet(files, filters=[("threshold_btc", "==", threshold)])
    frame["window_start"] = pd.to_datetime(frame["window_start"], utc=True)
    # A batch Spark had to redo can leave the same minute in two files
    return (frame[frame["window_start"] >= since].drop_duplicates("window_start")[columns]
            .sort_values("window_start"))


st.title("Bitcoin whale monitor")

with st.sidebar:
    threshold = st.slider("Whale size (BTC)", min_value=10, max_value=100, value=100, step=10,
                          help="Only transactions moving at least this much BTC count as whales.")
    minutes = st.select_slider("Time range", options=[15, 30, 60, 180, 360], value=60,
                               format_func=lambda m: f"last {m} min" if m < 60 else f"last {m // 60} h")
    st.caption("Amounts are the sum of all outputs, so they include change going back to the sender.")


@st.fragment(run_every=REFRESH_SECONDS)
def whale_panel():
    try:
        all_tx = read_whales(minutes)
    except Exception as error:
        st.error(f"Could not read from Kafka: {error}")
        return
    whales = all_tx[all_tx["amount_btc"] >= threshold].sort_values("event_time", ascending=False)

    c1, c2, c3 = st.columns(3)
    c1.metric(f"Whale transactions (≥ {threshold} BTC)", f"{len(whales):,}")
    c2.metric("BTC moved by whales", f"{whales['amount_btc'].sum():,.1f}")
    c3.metric("Largest transaction", f"{whales['amount_btc'].max():,.1f} BTC" if len(whales) else "–")

    try:
        per_minute = read_minutes(threshold, minutes)
    except Exception as error:
        st.error(f"Could not read the results of the whale job: {error}")
        per_minute = pd.DataFrame()
    if per_minute.empty:
        st.info("No per-minute results yet. Start the whale job "
                "(`docker compose exec app python processing/whale_job.py`): "
                "a minute appears about 6 minutes after it has ended.")
    else:
        # One bar slot per minute over the whole range, so the time axis stays fixed
        now = pd.Timestamp.now(tz="UTC").floor("1min")
        chart = px.bar(per_minute, x="window_start", y="btc_moved", hover_data=["whale_count"],
                       range_x=[now - pd.Timedelta(minutes=minutes), now],
                       labels={"window_start": "Minute (UTC)", "btc_moved": "BTC moved",
                               "whale_count": "Whales"},
                       title=f"BTC moved by whales (≥ {threshold} BTC) per minute, from Spark")
        st.plotly_chart(chart, use_container_width=True)
        st.caption("A minute appears about 6 minutes after it ends: the whale job waits 5 minutes "
                   "for late transactions.")

    if whales.empty:
        st.info(f"No transactions of {threshold} BTC or more in this time range yet. "
                "Lower the whale size or wait a little.")
    else:
        st.subheader("Latest whale transactions")
        feed = whales.head(50).assign(
            time=lambda d: d["event_time"].dt.strftime("%H:%M:%S"),
            link=lambda d: "https://www.blockchain.com/explorer/transactions/btc/" + d["tx_id"])
        st.dataframe(feed[["time", "amount_btc", "tx_id", "link"]], hide_index=True,
                     use_container_width=True,
                     column_config={"amount_btc": st.column_config.NumberColumn("BTC", format="%.2f"),
                                    "time": "Time (UTC)",
                                    "link": st.column_config.LinkColumn("Explorer", display_text="open")})
    st.caption(f"{len(all_tx):,} transactions of ≥ 1 BTC received in this range · "
               f"refreshes every {REFRESH_SECONDS} s")


whale_panel()
