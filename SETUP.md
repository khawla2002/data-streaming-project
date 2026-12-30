# Setup guide

Follow this once to get the same environment as your partner. Everything runs inside Docker, so you
don't need to install Python, Java, Kafka or Spark yourself.

**Using Claude Code?** Paste this whole file into it and add: "Follow this setup guide on my laptop.
Stop and ask me if I have uncommitted work or if a step fails. Don't push anything."

## 1. Install these first

- **Git**
- **Docker Desktop** (on Windows, use the default WSL 2 option). Open it and wait until it says it is running.
- About 10 GB of free disk space. In Docker Desktop under Settings > Resources, give Docker at least
  4 GB of memory if that setting is shown.

Check that both commands print a version and no error:

```bash
docker version
docker compose version
```

## 2. Get the code on your own branch

If you don't have the repository yet:

```bash
git clone https://github.com/khawla2002/data-streaming-project.git
```

Then go into the folder. The rest of this guide runs from there:

```bash
cd data-streaming-project
```

Run `git status` first. If you have uncommitted work, commit it before continuing. Then switch to your
branch (`khawla` here; Ole uses `ole`) and bring in the shared setup:

```bash
git fetch origin
git switch khawla
git pull
git merge origin/main
```

Repeat these commands whenever something new has been added to `main`.

## 3. Start everything

```bash
docker compose up -d --build --wait
```

The first time takes several minutes because it downloads Kafka, Java and Spark. Later starts take seconds.
This also starts both producers. Until you stop them, they keep sending live trades and on-chain transactions
of 1 BTC or more to Kafka.
If the build stops with `Read timed out`, a download failed: run the same command again.

## 4. Check that it works

```bash
docker compose exec app python scripts/check_setup.py
```

This tests the live feeds, Kafka, and Spark reading from Kafka. The last line must be:

```
READY: your setup works.
```

Spark also prints a few `WARN` lines. Those are normal. If only one of the two exchange feeds fails, you are
still ready, because Coinbase is the backup for Binance.

## Daily use

| What | Command |
|---|---|
| Start | `docker compose up -d --wait` |
| See whether whale transactions come in | `docker compose logs -f whale-producer` (Ctrl+C to leave) |
| Start the dashboard (then open http://localhost:8501) | `docker compose exec -d app streamlit run dashboard/app.py --server.address 0.0.0.0 --server.headless true` |
| See whether live trades come in | `docker compose logs -f trades-producer` (Ctrl+C to leave) |
| Collect data until you press Ctrl+C (keeps a Mac awake) | `./scripts/run.sh collect` |
| Collect data and run Spark and the models until Ctrl+C | `./scripts/run.sh predict` |
| Test the models with made-up data | `docker compose exec app python scripts/check_models.py` |
| Run the Spark job for trades (Ctrl+C to stop) | `docker compose exec app python processing/trades_job.py` |
| Test the Spark job for trades with made-up data | `docker compose exec app python scripts/check_trades_job.py` |
| Run the Spark job for whale transactions (Ctrl+C to stop) | `docker compose exec app python processing/whale_job.py` |
| Test the Spark job for whale transactions with made-up data | `docker compose exec app python scripts/check_whale_job.py` |
| Restart the trade producer after a code change | `docker compose restart trades-producer` |
| Run a script | `docker compose exec app python path/to/script.py` |
| Watch messages arrive in Kafka | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic trades` |
| Stop (keeps your data) | `docker compose down` |
| Stop and **delete** all Kafka and Spark data | `docker compose down -v` |

Your code edits are visible in the container immediately. After a change to `requirements.txt`,
`constraints.txt` or the `Dockerfile`, start with `docker compose up -d --build --wait`.

## Rules that keep both laptops the same

1. Run project code only through `docker compose`, never with your own Python.
2. Don't `pip install` inside the container. Add the package with an exact version to `requirements.txt`,
   rebuild, and tell your partner.
3. Inside the containers Kafka is at `kafka:9092`, not `localhost`. Read it from the
   `KAFKA_BOOTSTRAP_SERVERS` variable.
4. Save Spark checkpoints and results under `/data`, not in the project folder.
5. Keep to the message formats in [docs/message-formats.md](docs/message-formats.md).
6. Work on your own branch. `main` holds the shared setup, and later only tested pieces that you both agree on.

## Where things go

| Folder | Contents |
|---|---|
| `producers/` | Scripts that read the live feeds and send to Kafka |
| `processing/` | Spark jobs |
| `ml/` | Price model and whale model |
| `dashboard/` | Streamlit app, at http://localhost:8501 once it exists |
| `scripts/` | Helper scripts, such as the setup check |
| `docs/` | Message formats and notes |

## If something goes wrong

| Problem | Fix |
|---|---|
| `failed to connect to the docker API` | Docker Desktop isn't running. Open it, wait, and try again. |
| `port is already allocated` (8501 or 4040) | Another program or container uses that port. Find containers with `docker ps` and stop the one using it, or copy `.env.example` to `.env` and choose another port there. |
| A feed fails but Kafka and Spark are OK | Your network probably blocks it. Try another network, such as a phone hotspot. |
| Kafka or Spark stops unexpectedly | Docker may be out of memory. Close other containers or give Docker more memory. |
| Anything else | Look at `docker compose logs`. |
