"""Summarise one recorded live session from its own evidence files (read-only, no Spark).

python diagnostics/summarize_live_session.py .delivery/evidence/<session> [--since HH:MM]
"""
import argparse
import json
import re
import statistics as st
from datetime import datetime, timezone
from pathlib import Path


def epoch(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def spread(values, digits=1):
    values = sorted(values)
    if not values:
        return None
    return dict(n=len(values), median=round(st.median(values), digits),
                p90=round(values[min(len(values) - 1, int(0.9 * len(values)))], digits), max=round(values[-1], digits))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("session", type=Path)
    p.add_argument("--since", default="00:00", help="Ignore earlier records (UTC)")
    args = p.parse_args()
    day = datetime.strptime(args.session.name[:8], "%Y%m%d").strftime("%Y-%m-%d")
    since = epoch(f"{day}T{args.since}:00+00:00")
    log = (args.session / "stream.log").read_text(encoding="utf-8", errors="replace")

    def lines(pattern):
        for match in re.finditer(r"^(\S+ \d\d:\d\d:\d\d),(\d+) \| \w+ \| " + pattern, log, re.M):
            when = epoch(match[1].replace(" ", "T") + "+00:00") + int(match[2]) / 1000
            if when >= since:
                yield when, match.groups()[2:]

    silver = list(lines(r"Silver micro-batch=(\d+) \| valid candidates=(\d+) \| inserted=(\w+)"))
    stages, totals = {}, {}
    for _, (batch, stage, seconds) in lines(r"GOLD_STAGE_TIMING batch=(\d+) stage=(\S+) seconds=([\d.]+)"):
        stages.setdefault(stage, []).append(float(seconds))
        totals[batch] = totals.get(batch, 0) + float(seconds)
    leads, seen = [], set()
    for _, (symbol, candle, lead) in lines(r"FORECAST_LEAD symbol=(\w+) candle=(\S+ \S+) recorded_lead_seconds=([\d.]+)"):
        if (symbol, candle) not in seen:
            seen.add((symbol, candle)); leads.append(float(lead))
    age, display_lead, gates, candles = [], [], [], {}
    for path in args.session.glob("publication-*.json"):
        item = json.loads(path.read_text(encoding="utf-8")); when = epoch(item["published_at_utc"])
        if when < since:
            continue
        gates.append((when, item["gate_exit_code"] == 0))
        for symbol, opened in item["latest_live"]["candles"].items():
            if opened:
                age.append(when - epoch(opened) - 60); candles.setdefault(symbol, set()).add(opened)
        for forecast in item.get("forecasts", []):
            key = forecast["symbol"], forecast["open_time"], "shown"
            if key not in seen:
                seen.add(key); display_lead.append(epoch(forecast["outcome_due_at"]) - when)
    gates.sort()
    cpu, memory = [], []
    for line in (args.session / "docker-stats.jsonl").read_text(encoding="utf-8").splitlines():
        sample = json.loads(line)
        if epoch(sample["timestamp"]) >= since:
            spark = next(c for c in sample["containers"] if c["Name"].endswith("-spark-1"))
            cpu.append(float(spark["CPUPerc"].rstrip("%")))
            value = re.match(r"([\d.]+)(\w+)", spark["MemUsage"])
            memory.append(float(value[1]) / (1024 if value[2] == "MiB" else 1))
    print(json.dumps(dict(
        session=args.session.name, since_utc=args.since,
        silver_seconds_between_batches=spread([b[0] - a[0] for a, b in zip(silver, silver[1:])]),
        silver_rows=sum(int(x[1][2]) for x in silver if x[1][2].isdigit()),
        gold_seconds_per_batch=spread(totals.values()),
        gold_stage_seconds={k: spread(v) for k, v in stages.items()},
        candle_age_at_publication_seconds=spread(age),
        seconds_between_publications=spread([b[0] - a[0] for a, b in zip(gates, gates[1:])]),
        forecast_lead_at_recording_seconds=spread(leads), forecast_lead_min=min(leads, default=None),
        forecast_lead_when_published_seconds=spread(display_lead), forecast_published_lead_min=round(min(display_lead), 1) if display_lead else None,
        gate=dict(checks=len(gates), passed=sum(ok for _, ok in gates),
                  first_pass_utc=next((datetime.fromtimestamp(t, timezone.utc).strftime("%H:%M:%S") for t, ok in gates if ok), None),
                  failed_after_first_pass=sum(not ok for t, ok in gates if any(o and u < t for u, o in gates))),
        spark_cpu_percent=spread(cpu), spark_memory_gib=spread(memory, 2)), indent=1))


if __name__ == "__main__":
    main()
