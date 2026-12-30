# Kafka message formats

Both producers must send JSON in exactly these shapes, because the Spark job relies on them.
Change them only after agreeing with each other.

All times are UTC, ISO 8601 with milliseconds. `event_time` is when the trade or
transaction happened (or was first seen), not when Spark processes it.

## `trades` (Ole)

```json
{"trade_id": "4175336347", "event_time": "2026-12-20T09:38:09.139Z", "price": 46600.66, "quantity": 0.00015, "side": "sell", "source": "binance"}
```

| Field | Type | Meaning |
|---|---|---|
| `trade_id` | string | ID given by the exchange |
| `event_time` | string | Time of the trade |
| `price` | number | Dollars per BTC (USDT on Binance, USD on Coinbase) |
| `quantity` | number | Amount in BTC |
| `side` | string | `buy` or `sell`: who started the trade |
| `source` | string | `binance` or `coinbase` |

`side` on Binance: the field `m` says whether the buyer was the passive side, so `m = true` means `sell`
and `m = false` means `buy`. Coinbase also reports the passive side, so the producer flips it.

## `whale_tx` (Khawla)

```json
{"tx_id": "d81654e8c9c6...", "event_time": "2026-12-20T09:38:10.000Z", "amount_btc": 152.4, "source": "blockchain.info"}
```

| Field | Type | Meaning |
|---|---|---|
| `tx_id` | string | Transaction hash |
| `event_time` | string | Time the transaction was first seen |
| `amount_btc` | number | Sum of all outputs, in BTC |
| `source` | string | `blockchain.info` or `mempool.space` |

The producer sends every transaction of **at least 1 BTC** (`WHALE_MIN_BTC` in `docker-compose.yml`).
What counts as a whale (10-100 BTC, in steps of 10) is chosen on the dashboard. The Kafka message key is `tx_id`.
`event_time` comes from the feed's `time` field, which has whole seconds only.

The feeds report amounts in satoshi: 1 BTC = 100,000,000 satoshi. The sum of outputs includes change
going back to the sender, so it can overstate how much really changed hands.

# Spark results

## `/data/trades_per_minute` (Ole)

Parquet files written by `processing/trades_job.py`, with one row per minute. A minute appears once a trade
arrives that is at least 10 seconds past its end, and never changes after that. Minutes without trades have no row.

| Column | Meaning |
|---|---|
| `window_start`, `window_end` | The minute, in UTC |
| `open`, `high`, `low`, `close` | First, highest, lowest and last price |
| `avg_price` | Average price over all trades |
| `trade_count` | Number of trades |
| `volume_btc` | BTC traded |
| `buy_share` | Part of the volume started by buyers, from 0 to 1 |
| `volatility_pct` | Standard deviation of the price within the minute, as % of the average price |
| `source` | `binance`, `coinbase`, or `mixed` if the producer switched during that minute |

The first and last minute of a producer run are usually incomplete, so their volume and trade count are too low.

Trades are dropped when they:

- can't be read, or miss a field
- have a price or quantity that is zero, negative or impossibly large
- have an unknown `side` or `source`
- have a time more than 1 minute after Kafka received them
- are a repeat of an earlier trade (same `source` and `trade_id`)
- arrive too late: their minute was already final

## `/data/whales_per_minute` (Khawla)

Parquet files written by `processing/whale_job.py`, with 10 rows per minute: one for each whale size
(10, 20, ... 100 BTC). The dashboard slider picks one of these sizes. A minute appears once a transaction
arrives that is at least 5 minutes past its end, and never changes after that. Minutes without any
transaction of 1 BTC or more have no rows; a size without whales in that minute has a count of 0.

| Column | Meaning |
|---|---|
| `window_start`, `window_end` | The minute, in UTC |
| `threshold_btc` | Whale size: transactions of at least this many BTC count (10, 20, ... 100) |
| `whale_count` | Number of whale transactions |
| `btc_moved` | Sum of their `amount_btc` (0 if there were none) |

The watermark is 5 minutes, not 10 seconds as for trades, because the feed's `event_time` runs about
100 seconds behind the moment Kafka receives the transaction.

Transactions are dropped when they:

- can't be read, or miss a field
- have an empty `tx_id`
- have an amount that is zero, negative or more than 21 million BTC
- have an unknown `source`
- have a time more than 1 minute after Kafka received them
- are a repeat of an earlier transaction (same `tx_id`)
- arrive too late: their minute was already final

# Model results

`ml/predict.py` writes two Parquet files, with one row per minute: `/data/predictions/price.parquet` (Ole) and
`/data/predictions/whales.parquet`. The whale file also has a column `whale_size` (10, 20, ... 100 BTC), and holds
separate results for each size. Read the file again to refresh: it is always replaced as a whole.

| Column | Meaning |
|---|---|
| `minute` | Start of the minute, in UTC |
| `unusual_score` | 0 to 100: the share of earlier minutes that were less unusual than this one |
| `is_unusual` | True from a score of 98 |
| `chance_active` | Predicted chance (0 to 1) of more activity than usual in the next 5 minutes |
| `usual_activity` | What counted as usual at that moment: the median of the minutes learned from |
| `actual_activity`, `was_active` | What really happened, filled in afterwards |
| `simple_guess` | "It stays like the last 5 minutes", to compare the model with |

Activity is the distance between the highest and lowest price in % (price), or the BTC moved by whales (whales).
Empty values mean that the model was still learning, or that the outcome is not known yet.

- Models: Isolation Forest for the score, logistic regression for the chance. Both start after 60 usable minutes
  and are retrained after every 30 new minutes, only on minutes from the past.
- The whale job writes a minute about 5.5 minutes after it ended. The prediction then covers the first 5 whole minutes
  after that, so minutes 7 to 11 after the row's minute.
- Minutes in which a producer started or stopped are skipped, and nothing is calculated across a gap.
- An Isolation Forest is less sure about a minute in which only one value, such as the volume, is extreme.
- Both models only read the Spark results, not Kafka. A break of the whale feed shorter than a minute leaves no missing
  minute, so the whale model can't see it and uses a count that is a bit too low.
