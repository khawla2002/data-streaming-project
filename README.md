# Live Bitcoin market and whale monitor

Streams live Bitcoin trades and large on-chain Bitcoin transfers through Kafka and Spark Structured
Streaming, flags unusual minutes with machine learning, and shows the results on a live dashboard.

Work in progress: `main` contains the shared setup. The streams, model and dashboard are being built on
our own branches and will be added in small, working pieces.

## Setup

You need Git and Docker Desktop. From the project folder:

```bash
docker compose up -d --build --wait
docker compose exec app python scripts/check_setup.py
```

The last line should be `READY: your setup works.` For the full guide, daily commands and fixes for common
problems, see [SETUP.md](SETUP.md). The Kafka messages are described in
[docs/message-formats.md](docs/message-formats.md).
