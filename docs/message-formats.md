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
What counts as a whale (1-100 BTC) is chosen later, on the dashboard. The Kafka message key is `tx_id`.
`event_time` comes from the feed's `time` field, which has whole seconds only.

The feeds report amounts in satoshi: 1 BTC = 100,000,000 satoshi. The sum of outputs includes change
going back to the sender, so it can overstate how much really changed hands.
