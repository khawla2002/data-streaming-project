# Live Bitcoin market and whale monitor

Streams live Bitcoin trades and large on-chain Bitcoin transfers through Kafka and Spark Structured
Streaming, flags unusual minutes with machine learning, and shows the results on a live dashboard.

Work in progress. Working now:

- Two producers that send live trades and on-chain transactions of 1 BTC or more to Kafka
- A Spark job that cleans the trades and summarises them per minute
- A Spark job that counts whale transactions and the BTC they move per minute, for whale sizes of 10 to 100 BTC
- A dashboard that shows the whale transactions, with a slider for the whale size

Still to come: the machine learning model and the full dashboard.

## Setup

You need Git and Docker Desktop. From the project folder:

```bash
docker compose up -d --build --wait
docker compose exec app python scripts/check_setup.py
```

The last line should be `READY: your setup works.` For the full guide, daily commands and fixes for common
problems, see [SETUP.md](SETUP.md). The Kafka messages are described in
[docs/message-formats.md](docs/message-formats.md).
