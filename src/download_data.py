"""Download NYC TLC Yellow Taxi Parquet files and Taxi Zone Lookup CSV."""

import argparse
from pathlib import Path
import requests

BASE_PARQUET_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{year}-{month:02d}.parquet"
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def download_file(url: str, dest: Path) -> None:
    """Stream-download a file to dest if it does not already exist."""
    if dest.exists() and dest.stat().st_size > 0:
        print(f"[skip] {dest.name} already exists ({dest.stat().st_size / 1e6:.1f} MB)")
        return

    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"[download] {url} -> {dest}")
    with requests.get(url, stream=True, timeout=120) as resp:
        resp.raise_for_status()
        with open(dest, "wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)
    print(f"[done] {dest.name} ({dest.stat().st_size / 1e6:.1f} MB)")


def main() -> None:
    parser = argparse.ArgumentParser(description="Download NYC TLC Yellow Taxi data.")
    parser.add_argument("--year", type=int, default=2024, help="Dataset year (default: 2024)")
    parser.add_argument(
        "--months",
        type=int,
        nargs="+",
        default=[1, 2, 3],
        help="Months to download, e.g. --months 1 2 3 (default: 1 2 3)",
    )
    parser.add_argument("--out-dir", type=Path, default=Path("data/raw"), help="Output directory")
    args = parser.parse_args()

    download_file(ZONE_LOOKUP_URL, args.out_dir / "taxi_zone_lookup.csv")
    for m in args.months:
        url = BASE_PARQUET_URL.format(year=args.year, month=m)
        dest = args.out_dir / f"yellow_tripdata_{args.year}-{m:02d}.parquet"
        download_file(url, dest)


if __name__ == "__main__":
    main()
