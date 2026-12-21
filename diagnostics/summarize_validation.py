"""Summarize one Live session from its evidence folder only (read-only, no Spark).

Usage: python diagnostics/summarize_validation.py .delivery/evidence/<session> [--since ISO]
Reports, per symbol: publications, candle age at publication and between them
(periodic checks), forecast lead at recording, time without a currently valid
forecast, passed/failed checks with their causes, and persisted Spark storage.
"""
import argparse
import json
import statistics
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

SYMBOLS = ('BTCUSDT', 'ETHUSDT')


def when(stamp):
    return datetime.fromisoformat(stamp.replace('Z', '+00:00'))


def spread(values):
    values = sorted(v for v in values if v is not None)
    if not values:
        return None
    return dict(n=len(values), median=round(statistics.median(values), 1),
                p95=round(values[int(0.95 * (len(values) - 1))], 1), max=round(values[-1], 1))


def load(folder, pattern, key, since):
    rows = []
    for path in folder.glob(pattern):
        row = json.loads(path.read_text(encoding='utf-8'))
        if not since or row.get(key, '') >= since:
            rows.append(row)
    return sorted(rows, key=lambda r: r[key])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('folder', type=Path)
    p.add_argument('--since', help='ISO UTC start of the established regime window')
    p.add_argument('--until', help='ISO UTC end of the window')
    a = p.parse_args()
    pubs = load(a.folder, 'publication-*.json', 'published_at_utc', a.since)
    checks = load(a.folder, 'check-*.json', 'observed_at_utc', a.since) + load(a.folder, 'gate-*.json', 'observed_at_utc', a.since)
    if a.until:
        pubs = [x for x in pubs if x['published_at_utc'] <= a.until]
        checks = [x for x in checks if x['observed_at_utc'] <= a.until]
    checks.sort(key=lambda r: r['observed_at_utc'])
    out = dict(window=[pubs[0]['published_at_utc'] if pubs else None, pubs[-1]['published_at_utc'] if pubs else None],
               publications=len(pubs),
               interval_between_publications_s=spread([(when(b['published_at_utc']) - when(a_['published_at_utc'])).total_seconds()
                                                       for a_, b in zip(pubs, pubs[1:])]))
    for symbol in SYMBOLS:
        at_pub, leads = [], []
        for pub in pubs:
            candle = pub['latest_live']['candles'][symbol]
            if candle:
                at_pub.append((when(pub['published_at_utc']) - when(candle) - timedelta(minutes=1)).total_seconds())
            for f in pub['forecasts']:
                if f['symbol'] == symbol and f.get('recorded_at_utc'):
                    leads.append((when(f['outcome_due_at']) - when(f['recorded_at_utc'])).total_seconds())
        # Exact intervals (second resolution) from the publication timeline: between two
        # publications the dashboards show the earlier one. Display refresh (30 s) not included.
        stale, missing = [], []
        for cur, nxt in zip(pubs, pubs[1:]):
            start, end = when(cur['published_at_utc']), when(nxt['published_at_utc'])
            candle = cur['latest_live']['candles'][symbol]
            limit = when(candle) + timedelta(minutes=6) if candle else start
            if max(start, limit) < end:
                stale.append((max(start, limit), end))
            due = max([when(f['outcome_due_at']) for f in cur['forecasts'] if f['symbol'] == symbol], default=start)
            if max(start, due) < end:
                missing.append((max(start, due), end))
        span = (when(pubs[-1]['published_at_utc']) - when(pubs[0]['published_at_utc'])).total_seconds() if pubs else 0
        periodic = [c for c in checks if c.get('kind') == 'periodic' and c.get('measures', {}).get(symbol)]
        ages = [c['measures'][symbol]['candle_age_seconds'] for c in periodic]
        invalid = [c for c in periodic if not c['measures'][symbol]['forecast_valid_now']]
        out[symbol] = dict(candle_age_at_publication_s=spread(at_pub),
                           candle_age_periodic_checks_s=spread(ages),
                           periodic_checks_with_candle_over_300s=sum(1 for v in ages if v is not None and v > 300),
                           forecast_lead_at_recording_s=spread(sorted(set(leads))),
                           periodic_checks_without_valid_forecast=f'{len(invalid)} / {len(periodic)}',
                           without_valid_forecast_at=[c['observed_at_utc'][11:19] for c in invalid],
                           exact_seconds_observed=round(span),
                           exact_candle_over_300s=dict(periods=len(stale), seconds=round(sum((e - b).total_seconds() for b, e in stale)),
                                                       longest=round(max([(e - b).total_seconds() for b, e in stale], default=0))),
                           exact_without_valid_forecast=dict(periods=len(missing), seconds=round(sum((e - b).total_seconds() for b, e in missing)),
                                                             longest=round(max([(e - b).total_seconds() for b, e in missing], default=0)),
                                                             list=[f"{b:%H:%M:%S}-{e:%H:%M:%S}" for b, e in missing]))
    tally = Counter((c.get('kind'), c.get('phase'), c['passed']) for c in checks)
    out['checks'] = {f'{k}/{ph}': dict(passed=tally[(k, ph, True)], failed=tally[(k, ph, False)])
                     for k, ph in sorted({(k, ph) for k, ph, _ in tally}, key=str)}
    out['failure_causes'] = Counter(f for c in checks for f in c['failures'])
    storage = a.folder / 'spark-storage.jsonl'
    if storage.exists():
        samples = [json.loads(x) for x in storage.read_text(encoding='utf-8').splitlines() if x.strip()]
        out['spark_persisted'] = dict(samples=len(samples), first=samples[0]['t'], last=samples[-1]['t'],
                                      map_partitions=[s['map_partitions'] for s in samples],
                                      total=spread([s['total'] for s in samples]), bytes=spread([s['bytes'] for s in samples]))
    print(json.dumps(out, indent=1, ensure_ascii=False))


if __name__ == '__main__':
    main()
