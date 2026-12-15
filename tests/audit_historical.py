
import calendar
import csv
import json
import sys
import zipfile

from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path


# ==========================================
# CONFIGURATION
# ==========================================

ROOT = Path(__file__).resolve().parents[1]
if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))

from ingestion.batch.download_historical import matches_archive, verify_checksum

DATA_ROOT = (
    ROOT / "data/raw/binance/spot/klines/1m/monthly"
)

SYMBOLS = ["BTCUSDT", "ETHUSDT"]

YEAR = 2025
MONTH = 12
TOTAL_MONTHS = 12

EXPECTED_COLUMNS = 12
MINUTE_US = 60_000_000

NUMERIC_COLUMNS = [1, 2, 3, 4, 5, 7, 9, 10, 11]


# ==========================================
# MONTH GENERATOR
# ==========================================

def generate_months():

    year, month = YEAR, MONTH

    for _ in range(TOTAL_MONTHS):

        yield year, month

        month += 1

        if month > 12:
            month = 1
            year += 1


def month_start_us(year, month):

    dt = datetime(
        year, month, 1,
        tzinfo=timezone.utc
    )

    return calendar.timegm(
        dt.utctimetuple()
    ) * 1_000_000


# ==========================================
# CHECKSUM VERIFICATION
# ==========================================

def verify_archive(zip_path, checksum_path):
    try:
        verify_checksum(zip_path, checksum_path)
        with zipfile.ZipFile(zip_path) as archive:
            return matches_archive(archive, zip_path.with_suffix(".csv"))
    except (OSError, ValueError, zipfile.BadZipFile):
        return False



# ==========================================
# AUDIT ONE MONTH
# ==========================================

def audit_month(symbol, year, month, previous_timestamp):

    period = f"{year}-{month:02d}"

    filename = f"{symbol}-1m-{period}.csv"
    zip_name = f"{symbol}-1m-{period}.zip"

    folder = DATA_ROOT / period / symbol

    csv_path = folder / filename
    zip_path = folder / zip_name
    checksum_path = folder / f"{zip_name}.CHECKSUM"

    expected_rows = (
        calendar.monthrange(year, month)[1] * 1440
    )

    start_us = month_start_us(year, month)

    end_us = (
        start_us
        + expected_rows * MINUTE_US
    )

    counters = {
        "malformed_rows": 0,
        "invalid_numeric_rows": 0,
        "duplicates": 0,
        "out_of_order": 0,
        "missing_minutes": 0,
        "off_grid_timestamps": 0,
        "out_of_range_timestamps": 0,
        "invalid_ohlc": 0,
        "non_positive_prices": 0,
        "negative_volumes": 0,
        "negative_trade_counts": 0,
        "invalid_taker_volumes": 0,
        "invalid_close_times": 0,
    }

    seen = set()

    row_count = 0
    parsed_rows = 0

    first_timestamp = None
    last_timestamp = None

    timestamp_unit = None
    timestamp_factor = None

    checksum_ok = verify_archive(
        zip_path,
        checksum_path
    )

    if not csv_path.exists():

        return {
            "month": period,
            "status": "MISSING_CSV",
            "checksum_verified": checksum_ok,
            "expected_rows": expected_rows,
            "row_count": 0,
            "missing_file": True,
        }, previous_timestamp

    with csv_path.open(
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.reader(file)

        for row in reader:

            row_count += 1

            if len(row) != EXPECTED_COLUMNS:
                counters["malformed_rows"] += 1
                continue

            try:

                open_time = int(row[0])
                close_time = int(row[6])
                trades = int(row[8])

                values = {
                    i: Decimal(row[i])
                    for i in NUMERIC_COLUMNS
                }

                if not all(
                    value.is_finite()
                    for value in values.values()
                ):
                    raise ValueError("Non-finite value")

            except (ValueError, ArithmeticError):
                counters["invalid_numeric_rows"] += 1
                continue

            parsed_rows += 1

            if timestamp_factor is None:

                if open_time >= 10**15:
                    timestamp_unit = "microseconds"
                    timestamp_factor = 1

                elif open_time >= 10**12:
                    timestamp_unit = "milliseconds"
                    timestamp_factor = 1000

                else:
                    timestamp_unit = "seconds"
                    timestamp_factor = 1_000_000

            open_us = open_time * timestamp_factor
            close_us = close_time * timestamp_factor

            if first_timestamp is None:
                first_timestamp = open_us

            last_timestamp = open_us

            # Range validation
            if not start_us <= open_us < end_us:
                counters["out_of_range_timestamps"] += 1

            # Minute alignment
            if (open_us - start_us) % MINUTE_US != 0:
                counters["off_grid_timestamps"] += 1

            # Duplicate detection
            if open_us in seen:
                counters["duplicates"] += 1

            seen.add(open_us)

            # Global chronology and missing minutes
            if previous_timestamp is not None:

                delta = open_us - previous_timestamp

                if delta < 0:
                    counters["out_of_order"] += 1

                elif delta == 0:
                    pass

                elif delta % MINUTE_US != 0:
                    counters["off_grid_timestamps"] += 1

                elif delta > MINUTE_US:

                    counters["missing_minutes"] += (
                        delta // MINUTE_US - 1
                    )

            previous_timestamp = open_us

            # OHLC
            o, h, l, c = (
                values[1],
                values[2],
                values[3],
                values[4]
            )

            if min(o, h, l, c) <= 0:
                counters["non_positive_prices"] += 1

            if (
                l > h
                or l > min(o, c)
                or h < max(o, c)
            ):
                counters["invalid_ohlc"] += 1

            # Volumes
            if any(
                values[i] < 0
                for i in [5, 7, 9, 10]
            ):
                counters["negative_volumes"] += 1

            if values[9] > values[5] or values[10] > values[7]:
                counters["invalid_taker_volumes"] += 1

            # Trades
            if trades < 0:
                counters["negative_trade_counts"] += 1

            # Close time must belong to its minute
            if not (
                open_us <= close_us < open_us + MINUTE_US
            ):
                counters["invalid_close_times"] += 1

    # ======================================
    # MONTH VALIDATION
    # ======================================

    expected_first = start_us
    expected_last = end_us - MINUTE_US

    checks = {
        "archive_sha256": checksum_ok,
        "row_count": row_count == expected_rows,
        "parsed_rows": parsed_rows == expected_rows,
        "first_timestamp": first_timestamp == expected_first,
        "last_timestamp": last_timestamp == expected_last,
        "duplicates": counters["duplicates"] == 0,
        "chronology": counters["out_of_order"] == 0,
        "missing_minutes": counters["missing_minutes"] == 0,
        "minute_alignment": counters["off_grid_timestamps"] == 0,
        "date_range": counters["out_of_range_timestamps"] == 0,
        "ohlc": counters["invalid_ohlc"] == 0,
        "positive_prices": counters["non_positive_prices"] == 0,
        "volumes": counters["negative_volumes"] == 0,
        "trade_counts": counters["negative_trade_counts"] == 0,
        "taker_volumes": counters["invalid_taker_volumes"] == 0,
        "close_times": counters["invalid_close_times"] == 0,
        "numeric_values": counters["invalid_numeric_rows"] == 0,
        "columns": counters["malformed_rows"] == 0,
        "timestamp_precision": timestamp_unit == "microseconds",
    }

    status = (
        "PASS"
        if all(checks.values())
        else "REVIEW"
    )

    report = {
        "month": period,
        "expected_rows": expected_rows,
        "row_count": row_count,
        "parsed_rows": parsed_rows,
        "unique_timestamps": len(seen),
        "timestamp_unit": timestamp_unit,
        "csv_bytes": csv_path.stat().st_size,
        "checksum_verified": checksum_ok,
        "checks": checks,
        "counters": counters,
        "status": status,
    }

    return report, previous_timestamp


# ==========================================
# MAIN AUDIT
# ==========================================

def main():

    final_reports = {}

    for symbol in SYMBOLS:

        print("\n" + "=" * 60)
        print(f"HISTORICAL AUDIT: {symbol}")
        print("=" * 60)

        monthly_reports = []

        previous_timestamp = None

        for year, month in generate_months():

            report, previous_timestamp = audit_month(
                symbol,
                year,
                month,
                previous_timestamp
            )

            monthly_reports.append(report)

            print(
                f"{report['month']}: "
                f"{report['row_count']}/"
                f"{report['expected_rows']} "
                f"| {report['status']}"
            )

        total_rows = sum(
            report.get("row_count", 0)
            for report in monthly_reports
        )

        expected_total = sum(
            report["expected_rows"]
            for report in monthly_reports
        )

        symbol_status = (
            "PASS"
            if all(
                report["status"] == "PASS"
                for report in monthly_reports
            )
            else "REVIEW"
        )

        final_reports[symbol] = {
            "total_rows": total_rows,
            "expected_rows": expected_total,
            "monthly_reports": monthly_reports,
            "status": symbol_status,
        }

        print(f"\n{symbol} TOTAL: {total_rows:,}")
        print(f"{symbol} EXPECTED: {expected_total:,}")
        print(f"{symbol} STATUS: {symbol_status}")

    overall_status = (
        "PASS"
        if all(
            report["status"] == "PASS"
            for report in final_reports.values()
        )
        else "REVIEW"
    )

    result = {
        "project": "Binance Market Anomaly Detection",
        "period": "2025-12 to 2026-11",
        "interval": "1m",
        "symbols": final_reports,
        "overall_status": overall_status,
    }

    output = ROOT / "docs" / "audit_historical_2025-12_2026-11.json"

    output.parent.mkdir(exist_ok=True)

    output.write_text(
        json.dumps(result, indent=4),
        encoding="utf-8"
    )

    print("\n" + "=" * 60)
    print("GLOBAL HISTORICAL AUDIT")
    print("=" * 60)

    for symbol, report in final_reports.items():
        print(
            f"{symbol}: "
            f"{report['total_rows']:,}/"
            f"{report['expected_rows']:,}"
        )

    print("OVERALL STATUS:", overall_status)
    print("REPORT:", output)
    print("HISTORICAL_AUDIT_COMPLETED")
    if overall_status != "PASS":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
