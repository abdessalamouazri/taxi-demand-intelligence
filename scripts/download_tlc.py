"""Download NYC TLC yellow taxi trips (Parquet) and the zone lookup into ./data/raw.

History months feed the batch layer; the replay month feeds the live Kafka producer.

    python scripts/download_tlc.py --history 2024-01 2024-06 --replay 2024-07
"""
import argparse
import urllib.request
from pathlib import Path

BASE = "https://d37ci6vzurychx.cloudfront.net"
RAW = Path(__file__).resolve().parent.parent / "data" / "raw"


def month_range(start: str, end: str) -> list[str]:
    y, m = map(int, start.split("-"))
    ey, em = map(int, end.split("-"))
    months = []
    while (y, m) <= (ey, em):
        months.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def download(url: str, dest: Path) -> None:
    if dest.exists():
        print(f"skip  {dest.name} (already there)")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"get   {url}")
    req = urllib.request.Request(url, headers={"User-Agent": "taxi-demand-intelligence"})
    with urllib.request.urlopen(req) as resp, open(dest.with_suffix(".part"), "wb") as out:
        while chunk := resp.read(1 << 20):
            out.write(chunk)
    dest.with_suffix(".part").rename(dest)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--history", nargs=2, metavar=("FROM", "TO"), default=["2024-01", "2024-06"])
    ap.add_argument("--replay", default="2024-07", help="month replayed as the live stream")
    args = ap.parse_args()

    for month in month_range(*args.history):
        name = f"yellow_tripdata_{month}.parquet"
        download(f"{BASE}/trip-data/{name}", RAW / "trips" / name)

    name = f"yellow_tripdata_{args.replay}.parquet"
    download(f"{BASE}/trip-data/{name}", RAW / "replay" / name)
    download(f"{BASE}/misc/taxi_zone_lookup.csv", RAW / "zones" / "taxi_zone_lookup.csv")


if __name__ == "__main__":
    main()
