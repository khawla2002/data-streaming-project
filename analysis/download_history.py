"""Downloads past data for the whale analysis: Bitcoin prices and all Bitcoin transactions.

- Binance (data.binance.vision): price per minute, about 0.1 MB per day
- Blockchair (gz.blockchair.com): all confirmed Bitcoin transactions, about 20 to 55 MB per day

Run with: docker compose exec app python -I analysis/download_history.py 2026-12-01 2026-12-29
The files go to data/history/, which is not committed. Run it again to continue after a problem:
finished files are skipped.
"""
import os
import sys
import time
import urllib.request
from datetime import date, timedelta

FOLDER = "data/history"
SOURCES = {
    "prices": ("https://data.binance.vision/data/spot/daily/klines/BTCUSDT/1m/"
               "BTCUSDT-1m-{day:%Y-%m-%d}.zip"),
    "transactions": ("https://gz.blockchair.com/bitcoin/transactions/"
                     "blockchair_bitcoin_transactions_{day:%Y%m%d}.tsv.gz"),
}


def download(url, path):
    started = time.monotonic()
    with urllib.request.urlopen(url, timeout=60) as response, open(path + ".part", "wb") as file:
        expected = int(response.headers["Content-Length"])
        while chunk := response.read(1 << 18):
            file.write(chunk)
    size = os.path.getsize(path + ".part")
    if size != expected:
        raise OSError(f"incomplete: {size} of {expected} bytes")
    os.replace(path + ".part", path)   # only complete files get their final name
    seconds = time.monotonic() - started
    print(f"{path}  {size / 1e6:.1f} MB in {seconds:.0f} s", flush=True)


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    first, last = map(date.fromisoformat, sys.argv[1:])
    failed = 0
    for name, address in SOURCES.items():
        os.makedirs(f"{FOLDER}/{name}", exist_ok=True)
        for number in range((last - first).days + 1):
            url = address.format(day=first + timedelta(days=number))
            path = f"{FOLDER}/{name}/{url.rsplit('/', 1)[1]}"
            if os.path.exists(path):
                continue
            try:
                download(url, path)
            except OSError as error:
                failed += 1
                print(f"FAILED {url}: {error}", flush=True)
            time.sleep(1)   # be polite to a free service
    print("Done" if not failed else f"{failed} files failed. Run the same command again.")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
