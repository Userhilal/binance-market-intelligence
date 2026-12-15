
import csv
import json
import calendar

from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from itertools import chain
from pathlib import Path


# ==========================================
# CONFIGURATION
# ==========================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_DATE = "2026-12-10"
INTERVAL = "1m"

SYMBOLS = ["BTCUSDT", "ETHUSDT"]

BASE_DIR = (
    PROJECT_ROOT
    / "data"
    / "raw"
    / "binance"
    / "spot"
    / "klines"
    / INTERVAL
    / DATA_DATE
)

EXPECTED_COLUMNS = 12
EXPECTED_ROWS = 1440

MINUTE_US = 60_000_000
DAY_US = 86_400_000_000

NUMERIC_COLUMNS = [1, 2, 3, 4, 5, 7, 9, 10, 11]

START_US = (
    calendar.timegm(
        date.fromisoformat(DATA_DATE).timetuple()
    ) * 1_000_000
)

END_US = START_US + DAY_US


# ==========================================
# TIMESTAMP UTILITIES
# ==========================================

def detect_timestamp_unit(timestamp):

    if timestamp >= 10**15:
        return "microseconds", 1

    if timestamp >= 10**12:
        return "milliseconds", 1000

    return "seconds", 1_000_000


def to_utc(timestamp, factor):

    timestamp_us = timestamp * factor

    return datetime.fromtimestamp(
        timestamp_us / 1_000_000,
        tz=timezone.utc
    ).isoformat()


# ==========================================
# AUDIT ONE SYMBOL
# ==========================================

def audit_symbol(symbol):

    csv_path = (
        BASE_DIR
        / symbol
        / f"{symbol}-{INTERVAL}-{DATA_DATE}.csv"
    )

    if not csv_path.exists():
        raise FileNotFoundError(csv_path)

    counters = {
        "malformed_rows": 0,
        "invalid_numeric_rows": 0,
        "duplicate_open_times": 0,
        "out_of_order_rows": 0,
        "off_grid_timestamps": 0,
        "out_of_range_timestamps": 0,
        "invalid_ohlc_rows": 0,
        "non_positive_price_rows": 0,
        "negative_volume_rows": 0,
        "negative_trade_count_rows": 0,
        "taker_buy_exceeds_total_rows": 0,
        "invalid_close_time_rows": 0,
    }

    seen_timestamps = set()

    previous_timestamp = None
    first_timestamp = None
    last_timestamp = None

    row_count = 0
    parsed_rows = 0

    timestamp_unit = None
    timestamp_factor = None

    with csv_path.open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)

        first_row = next(reader, None)

        if first_row is None:
            raise ValueError(f"Empty CSV: {csv_path}")

        # Support CSV files with or without headers
        try:
            int(first_row[0])
            has_header = False
            rows = chain([first_row], reader)

        except (ValueError, IndexError):
            has_header = True
            rows = reader

        for row in rows:

            row_count += 1

            if len(row) != EXPECTED_COLUMNS:
                counters["malformed_rows"] += 1
                continue

            try:
                open_time = int(row[0])
                close_time = int(row[6])
                trades = int(row[8])

                values = {
                    index: Decimal(row[index])
                    for index in NUMERIC_COLUMNS
                }

                if not all(
                    value.is_finite()
                    for value in values.values()
                ):
                    raise ValueError("Non-finite numeric value")

            except (
                ValueError,
                InvalidOperation,
                IndexError
            ):
                counters["invalid_numeric_rows"] += 1
                continue

            parsed_rows += 1

            # Detect timestamp precision
            if timestamp_factor is None:
                timestamp_unit, timestamp_factor = (
                    detect_timestamp_unit(open_time)
                )

            open_time_us = open_time * timestamp_factor
            close_time_us = close_time * timestamp_factor

            if first_timestamp is None:
                first_timestamp = open_time

            last_timestamp = open_time

            # Chronological order
            if (
                previous_timestamp is not None
                and open_time <= previous_timestamp
            ):
                counters["out_of_order_rows"] += 1

            previous_timestamp = open_time

            # Duplicate detection
            if open_time_us in seen_timestamps:
                counters["duplicate_open_times"] += 1

            seen_timestamps.add(open_time_us)

            # Date boundaries
            if not START_US <= open_time_us < END_US:
                counters["out_of_range_timestamps"] += 1

            # One-minute alignment
            if (
                (open_time_us - START_US) % MINUTE_US != 0
            ):
                counters["off_grid_timestamps"] += 1

            # OHLC validation
            open_price = values[1]
            high_price = values[2]
            low_price = values[3]
            close_price = values[4]

            if min(
                open_price,
                high_price,
                low_price,
                close_price
            ) <= 0:
                counters["non_positive_price_rows"] += 1

            if (
                low_price > high_price
                or low_price > min(open_price, close_price)
                or high_price < max(open_price, close_price)
            ):
                counters["invalid_ohlc_rows"] += 1

            # Volume validation
            if any(
                values[index] < 0
                for index in [5, 7, 9, 10]
            ):
                counters["negative_volume_rows"] += 1

            # Taker buy cannot exceed total volume
            if (
                values[9] > values[5]
                or values[10] > values[7]
            ):
                counters["taker_buy_exceeds_total_rows"] += 1

            # Transaction count
            if trades < 0:
                counters["negative_trade_count_rows"] += 1

            # Close time
            if close_time_us <= open_time_us:
                counters["invalid_close_time_rows"] += 1

    # ======================================
    # EXPECTED MINUTES
    # ======================================

    expected_timestamps = set(
        range(START_US, END_US, MINUTE_US)
    )

    observed_timestamps = {
        timestamp
        for timestamp in seen_timestamps
        if START_US <= timestamp < END_US
        and (timestamp - START_US) % MINUTE_US == 0
    }

    missing_minutes = len(
        expected_timestamps - observed_timestamps
    )

    # ======================================
    # QUALITY STATUS
    # ======================================

    checks = {
        "row_count": row_count == EXPECTED_ROWS,
        "parsed_rows": parsed_rows == EXPECTED_ROWS,
        "columns": counters["malformed_rows"] == 0,
        "numeric_values": counters["invalid_numeric_rows"] == 0,
        "duplicates": counters["duplicate_open_times"] == 0,
        "chronology": counters["out_of_order_rows"] == 0,
        "missing_minutes": missing_minutes == 0,
        "minute_alignment": counters["off_grid_timestamps"] == 0,
        "date_range": counters["out_of_range_timestamps"] == 0,
        "ohlc": counters["invalid_ohlc_rows"] == 0,
        "positive_prices": counters["non_positive_price_rows"] == 0,
        "volumes": counters["negative_volume_rows"] == 0,
        "trade_counts": counters["negative_trade_count_rows"] == 0,
        "taker_volumes": counters["taker_buy_exceeds_total_rows"] == 0,
        "close_times": counters["invalid_close_time_rows"] == 0,
        "timestamp_precision": timestamp_unit == "microseconds",
    }

    status = (
        "PASS"
        if all(checks.values())
        else "REVIEW"
    )

    report = {
        "symbol": symbol,
        "date": DATA_DATE,
        "interval": INTERVAL,
        "csv_size_bytes": csv_path.stat().st_size,
        "has_header": has_header,
        "column_count": EXPECTED_COLUMNS,
        "row_count": row_count,
        "parsed_rows": parsed_rows,
        "expected_rows": EXPECTED_ROWS,
        "unique_timestamps": len(seen_timestamps),
        "timestamp_unit": timestamp_unit,
        "first_timestamp_utc": (
            to_utc(first_timestamp, timestamp_factor)
            if first_timestamp is not None else None
        ),
        "last_timestamp_utc": (
            to_utc(last_timestamp, timestamp_factor)
            if last_timestamp is not None else None
        ),
        "missing_minutes": missing_minutes,
        **counters,
        "checks": checks,
        "quality_status": status,
    }

    return report


# ==========================================
# RUN COMPLETE PILOT AUDIT
# ==========================================

def main():

    reports = {}

    for symbol in SYMBOLS:

        print("\n" + "=" * 50)
        print(f"AUDITING {symbol}")
        print("=" * 50)

        report = audit_symbol(symbol)

        reports[symbol] = report

        for key, value in report.items():

            if key == "checks":
                continue

            print(f"{key}: {value}")

        print("\nQUALITY CHECKS:")

        for name, passed in report["checks"].items():

            print(
                f"{name}: {'PASS' if passed else 'REVIEW'}"
            )

        print(
            f"\n{symbol} STATUS: {report['quality_status']}"
        )

    # Save reproducible audit report
    docs_dir = PROJECT_ROOT / "docs"
    docs_dir.mkdir(exist_ok=True)

    output_path = (
        docs_dir / f"audit_pilot_{DATA_DATE}.json"
    )

    overall_status = (
        "PASS"
        if all(
            report["quality_status"] == "PASS"
            for report in reports.values()
        )
        else "REVIEW"
    )

    final_report = {
        "project": "Binance Market Anomaly Detection",
        "date": DATA_DATE,
        "interval": INTERVAL,
        "symbols": reports,
        "overall_status": overall_status,
    }

    output_path.write_text(
        json.dumps(
            final_report,
            indent=4,
            ensure_ascii=False
        ),
        encoding="utf-8"
    )

    print("\n" + "=" * 50)
    print("OVERALL STATUS:", overall_status)
    print("REPORT:", output_path)
    print("PILOT_AUDIT_COMPLETED")
    print("=" * 50)


if __name__ == "__main__":
    main()
