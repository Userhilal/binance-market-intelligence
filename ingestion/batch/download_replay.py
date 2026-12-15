"""Recover the two public Spot trade archives used for the isolated August replay."""
from pathlib import Path
from shutil import copyfile

from download_historical import SYMBOLS, PROJECT_ROOT, download_file, verify_checksum


def main():
    destination = PROJECT_ROOT / "data/raw/replay"
    destination.mkdir(parents=True, exist_ok=True)
    for symbol in SYMBOLS:
        name = f"{symbol}-trades-2026-08-16.zip"
        archive = destination / name
        check = Path(str(archive) + ".CHECKSUM")
        recorded = PROJECT_ROOT / "evidence" / check.name
        if not archive.exists():
            download_file(f"https://data.binance.vision/data/spot/daily/trades/{symbol}/{name}", archive)
        digest = verify_checksum(archive, recorded)
        copyfile(recorded, check)
        print(name, digest, flush=True)


if __name__ == "__main__":
    main()
