"""Where does a published candle's age come from? Read-only, from one session folder.

For each publication, follow its newest live candle (close C = open + 60 s):
  imposed       C -> C + watermark (no Gold batch may close the minute earlier)
  until_gold    C + watermark -> start of the Gold batch that emitted it
                (Kafka/Bronze/Silver catch-up plus waiting for the previous Gold batch)
  gold_compute  Gold batch start -> dashboard snapshot written, split by stage
  publication   snapshot written -> PostgreSQL publication recorded by the controller
Usage: python diagnostics/decompose_candle_latency.py .delivery/evidence/<session> [--since ISO] [--watermark 120]
"""
import argparse
import json
import re
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path

LINE = re.compile(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3}) .*GOLD_STAGE_TIMING batch=(\d+) stage=(\S+) seconds=([\d.]+)')


def when(stamp):
    return datetime.fromisoformat(stamp.replace('Z', '+00:00'))


def gold_batches(log):
    batches = {}
    for line in log.open(encoding='utf-8', errors='replace'):
        m = LINE.search(line)
        if not m:
            continue
        end = datetime.strptime(m[1], '%Y-%m-%d %H:%M:%S,%f').replace(tzinfo=timezone.utc)
        b = batches.setdefault(int(m[2]), dict(stages={}))
        b['stages'][m[3]] = float(m[4])
        if m[3] == 'coverage_and_quarantine':
            b['start'] = end - timedelta(seconds=float(m[4]))
        if m[3] == 'inline_snapshot':
            b['snapshot'] = end
    return [b for b in batches.values() if 'start' in b and 'snapshot' in b]


def spread(values):
    values = sorted(values)
    return dict(median=round(statistics.median(values), 1), p95=round(values[int(.95 * (len(values) - 1))], 1),
                max=round(values[-1], 1)) if values else None


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('folder', type=Path)
    p.add_argument('--since')
    p.add_argument('--until')
    p.add_argument('--watermark', type=float, default=120)
    a = p.parse_args()
    batches = sorted(gold_batches(a.folder / 'stream.log'), key=lambda b: b['snapshot'])
    pubs = sorted((json.loads(x.read_text(encoding='utf-8')) for x in a.folder.glob('publication-*.json')),
                  key=lambda x: x['published_at_utc'])
    pubs = [x for x in pubs if (not a.since or x['published_at_utc'] >= a.since) and (not a.until or x['published_at_utc'] <= a.until)]
    rows, seen = [], set()
    for pub in pubs:
        opened = pub['latest_live']['candles']['BTCUSDT']
        if not opened or opened in seen:
            continue
        seen.add(opened)
        close = when(opened) + timedelta(minutes=1)
        published = when(pub['published_at_utc'])
        # The Gold batch that emitted this candle wrote the snapshot of its first publication.
        generated = when(pub['generated_at_utc'])
        batch = min(batches, key=lambda b: abs((b['snapshot'] - generated).total_seconds()), default=None)
        if batch is None or abs((batch['snapshot'] - generated).total_seconds()) > 5:
            continue
        rows.append(dict(candle=opened[11:16], age_at_publication=(published - close).total_seconds(),
                         imposed=a.watermark, until_gold=(batch['start'] - close).total_seconds() - a.watermark,
                         gold_compute=(batch['snapshot'] - batch['start']).total_seconds(),
                         publication=(published - batch['snapshot']).total_seconds(), stages=batch['stages']))
    stages = sorted({s for r in rows for s in r['stages']})
    out = dict(candles=len(rows), **{k: spread([r[k] for r in rows]) for k in ('age_at_publication', 'until_gold', 'gold_compute', 'publication')},
               imposed_watermark_s=a.watermark,
               gold_stage_seconds={s: spread([r['stages'][s] for r in rows if s in r['stages']]) for s in stages},
               sample=[{k: (round(v, 1) if isinstance(v, float) else v) for k, v in r.items() if k != 'stages'} for r in rows[-6:]])
    print(json.dumps(out, indent=1))


if __name__ == '__main__':
    main()
