import csv
import json
import math
import calendar
from pathlib import Path
from datetime import datetime, timezone

root = Path("docs/profiling")
symbols = {"BTCUSDT", "ETHUSDT"}

def load_csv(folder):
    files = list(folder.glob("*.csv"))
    assert len(files) == 1, str(folder)
    with files[0].open(encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))

desc = load_csv(root / "descriptive_statistics")
returns = load_csv(root / "returns_volatility")

volume_root = root / "volume_activity"

with (volume_root / "volume_activity_summary.csv").open() as f:
    volume = list(csv.DictReader(f))

with (volume_root / "monthly_volume_activity.csv").open() as f:
    monthly = list(csv.DictReader(f))

audit = json.loads(
    (volume_root / "volume_activity_audit.json").read_text()
)

checks = {}

for name, rows, column in [
    ("descriptive", desc, "row_count"),
    ("returns", returns, "candle_count"),
    ("volume", volume, "candle_count")
]:
    checks[name + "_counts"] = (
        len(rows) == 2
        and {r["symbol"] for r in rows} == symbols
        and all(int(r[column]) == 525600 for r in rows)
    )

checks["valid_returns"] = all(
    int(r["valid_returns"]) == 525599 for r in returns
)

months = ["2025-12"] + [
    f"2026-{m:02d}" for m in range(1, 12)
]

checks["monthly_coverage"] = (
    len(monthly) == 24
    and {(r["symbol"], r["month"]) for r in monthly}
    == {(s, m) for s in symbols for m in months}
)

checks["monthly_counts"] = all(
    int(r["candle_count"]) ==
    calendar.monthrange(*map(int, r["month"].split("-")))[1] * 1440
    for r in monthly
)

checks["volume_reconciliation"] = all(
    math.isclose(
        sum(float(m["total_quote_volume_usdt"])
            for m in monthly if m["symbol"] == r["symbol"]),
        float(r["total_quote_volume_usdt"]),
        rel_tol=1e-9
    )
    for r in volume
)

checks["trade_reconciliation"] = all(
    sum(int(m["total_trades"])
        for m in monthly if m["symbol"] == r["symbol"])
    == int(r["total_trades"])
    for r in volume
)

checks["volume_quality"] = (
    audit["quality_status"] == "PASS"
    and audit["analysis_status"] == "PASS"
    and all(audit["checks"].values())
)

checks["delta_rows"] = audit["delta_rows_verified"] == 1051200

for name, passed in checks.items():
    print(f"{name}: {'PASS' if passed else 'FAIL'}")

status = all(checks.values())

report = {
    "phase": 2,
    "verified_at": datetime.now(timezone.utc).isoformat(),
    "checks": checks,
    "status": "PASS" if status else "FAIL",
    "open_points": [
        "Z-score numerical stability: Phase 4"
    ]
}

path = root / "phase2_validation.json"
path.write_text(json.dumps(report, indent=2))

print(f"\nChecks passed: {sum(checks.values())}/{len(checks)}")
print(f"Report: {path}")

assert status, "PHASE_2_FAILED"
print("PHASE_2_VALIDATED")
