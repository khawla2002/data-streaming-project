#!/usr/bin/env bash
# Runs the project until you press Ctrl+C, and keeps a Mac awake meanwhile.
#
#   ./scripts/run.sh collect           only collect data (light)
#   ./scripts/run.sh predict           collect data and run Spark and the models
#   ./scripts/run.sh predict --size 20 same, but print the results for whales of 20 BTC and more
#
# Ctrl+C stops the project's containers. All collected data is kept.
# Docker Desktop itself stays open: close it from its own menu if you need all your memory.
cd "$(dirname "$0")/.." || exit 1

mode=$1
if [ "$mode" != collect ] && [ "$mode" != predict ]; then
  sed -n '2,9s/^# \{0,1\}//p' "$0"
  exit 1
fi
shift

lock=/tmp/crypto-streaming-run.pid
if [ -f "$lock" ] && kill -0 "$(cat "$lock")" 2>/dev/null; then
  echo "This script is already running in another terminal. Stop that one first with Ctrl+C."
  exit 1
fi
echo $$ > "$lock"

# With a time limit, because this command can hang forever when Docker is stuck
docker_works() { perl -e 'alarm 8; exec @ARGV' docker info >/dev/null 2>&1; }

stop() {
  trap '' INT TERM HUP
  printf '\nStopping, this takes a few seconds. Your data is kept...\n'
  if docker_works; then
    # Let Spark finish properly before its container stops
    docker compose exec -T app pkill -TERM -f '^python processing/(trades|whale)_job.py' >/dev/null 2>&1 && sleep 5
    docker compose stop >/dev/null 2>&1 || echo "Could not stop the containers. Check Docker Desktop."
  fi
  rm -f "$lock"
  printf 'Stopped after %02d:%02d:%02d.\n' $((SECONDS/3600)) $((SECONDS/60%60)) $((SECONDS%60))
  echo "To free all memory too, choose Quit Docker Desktop from the whale icon in the menu bar."
  exit 0
}
trap stop INT TERM HUP

if command -v caffeinate >/dev/null; then
  caffeinate -i -s -w $$ &   # no sleep for as long as this script runs; the screen may turn off
else
  echo "Turn off sleep mode yourself: this script can only do that on a Mac."
fi

if ! docker_works; then
  if [ "$(uname)" != Darwin ]; then
    echo "Docker is not running. Open Docker Desktop and try again."
    rm -f "$lock"
    exit 1
  fi
  echo "Opening Docker Desktop..."
  for try in $(seq 0 59); do
    # Ask again now and then: the request is ignored while Docker is still closing
    [ $((try % 10)) -eq 0 ] && open -g -a Docker
    sleep 2
    docker_works && break
  done
  if ! docker_works; then
    echo "Docker is stuck. Run this, then try again:  docker desktop stop --force"
    stop
  fi
fi

echo "Starting the project..."
if ! docker compose up -d --build --wait > /tmp/crypto-streaming-start.log 2>&1; then
  tail -20 /tmp/crypto-streaming-start.log
  echo "Starting failed, see above."
  stop
fi
SECONDS=0

echo "Running. Keep the lid open and the charger connected. Press Ctrl+C to stop."
if [ "$mode" = predict ]; then
  for job in trades_job whale_job; do
    if ! docker compose exec -T app pgrep -f "^python processing/$job.py" >/dev/null; then
      docker compose exec -d app sh -c "exec python processing/$job.py > /data/$job.log 2>&1"
    fi
  done
  docker compose exec -T app python -m ml.predict "$@"
  echo "The models stopped by themselves."
  stop
fi

latest="waiting for the first trades"
while true; do
  if [ $((SECONDS % 15)) -eq 0 ]; then
    line=$(docker compose logs --no-log-prefix --tail 20 trades-producer 2>/dev/null | grep delivered | tail -1)
    [ -n "$line" ] && latest=$line
  fi
  printf '\r\033[K%02d:%02d:%02d  %.90s' $((SECONDS/3600)) $((SECONDS/60%60)) $((SECONDS%60)) "$latest"
  sleep 1
done
