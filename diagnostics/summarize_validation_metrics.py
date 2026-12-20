"""Summarize recorded Windows observations; never equate Spark rereads with unique trades."""
import argparse
import json
import math
import re
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

OWN_PREFIXES = ('binance-consolide-', 'binance-superset-', 'grafana-')


def memory_mib(text):
    match = re.match(r'([\d.]+)(GiB|MiB|KiB|B)', text.strip())
    if not match:
        raise ValueError('Unsupported Docker memory unit')
    return float(match[1]) * {'GiB': 1024, 'MiB': 1, 'KiB': 1/1024, 'B': 1/1048576}[match[2]]


def percentile(values, fraction):
    values = sorted(values)
    at = (len(values)-1)*fraction
    return values[math.floor(at)]*(math.ceil(at)-at) + values[math.ceil(at)]*(at-math.floor(at)) if at % 1 else values[int(at)]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('session', type=Path)
    args = parser.parse_args()
    root = args.session.resolve()
    groups = defaultdict(dict)
    identities = defaultdict(lambda: {'query_ids': set(), 'run_ids': set()})
    peaks = defaultdict(lambda: {'sampled_max_memory_mib': 0, 'sampled_max_docker_cpu_percent': 0})
    stamps = []
    maximum_total = 0
    sources = sorted(root.glob('*observations.jsonl'))
    for path in sources:
        for line in path.read_text(encoding='utf-8-sig').splitlines():
            row = json.loads(line)
            stamps.append(row['observed_utc'])
            health = row.get('health') or {}
            for name, q in health.get('queries', {}).items():
                identities[name]['query_ids'].add(q.get('query_id'))
                identities[name]['run_ids'].add(q.get('run_id'))
                if q.get('batch_id') is not None and q.get('batch_ms') is not None:
                    groups[(name, q.get('run_id'))][q['batch_id']] = float(q['batch_ms'])
            total = 0
            for sample in row.get('resources', []):
                if isinstance(sample, str):
                    fields = sample.split()
                    name, memory, cpu = fields[0], fields[1], fields[-1]
                else:
                    name, memory, cpu = sample['Name'], sample['MemUsage'], sample['CPUPerc']
                if not name.startswith(OWN_PREFIXES):
                    continue
                mib = memory_mib(memory)
                peaks[name]['sampled_max_memory_mib'] = max(peaks[name]['sampled_max_memory_mib'], mib)
                peaks[name]['sampled_max_docker_cpu_percent'] = max(peaks[name]['sampled_max_docker_cpu_percent'], float(cpu.rstrip('%')))
                total += mib
            maximum_total = max(maximum_total, total)
    durations = []
    for (name, run), batches in sorted(groups.items()):
        values = list(batches.values())
        durations.append(dict(query=name, run_id=run, observed_distinct_batches=len(values),
                              min_ms=min(values), median_ms=percentile(values,.5), p95_ms=percentile(values,.95), max_ms=max(values)))
    producers = []
    for path in [root/'producer-200.txt', *sorted(root.glob('live-*-producer.txt'))]:
        text = path.read_text(encoding='utf-8')
        matches = re.findall(r'Producer stopped \| enqueued=(\d+) \| delivered=(\d+) \| failed=(\d+) \| remaining=(\d+)', text)
        if matches:
            item = dict(file=path.name, **dict(zip(('enqueued','delivered','failed','remaining'), map(int,matches[-1]))))
            start = re.search(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d).*Bounded observation: (\d+) seconds', text, re.M)
            end = re.search(r'^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d).*Producer stopped', text, re.M)
            if start and end:
                elapsed = (datetime.fromisoformat(end[1])-datetime.fromisoformat(start[1])).total_seconds()
                if elapsed > 0:
                    item.update(requested_seconds=int(start[2]), logged_observation_to_flush_seconds=elapsed,
                                mean_delivered_per_logged_second=item['delivered']/elapsed)
            producers.append(item)
    result = dict(generated_at_utc=datetime.now(timezone.utc).isoformat(),
                  observation_sources=[p.name for p in sources], observation_count=len(stamps),
                  observed_from=min(stamps) if stamps else None, observed_until=max(stamps) if stamps else None,
                  note='Sampled maxima are not measured true peaks. Docker CPU percent is reported as-is. Spark numInputRows can count rereads and is not a unique trade count. Concurrent work and different backlogs prevent a controlled A/B claim.',
                  producer_runs=producers, producer_delivered_total=sum(p['delivered'] for p in producers),
                  direct_websocket_probe_excluded=True, batch_durations=durations,
                  query_identities={k:{f:sorted(x for x in v if x) for f,v in value.items()} for k,value in identities.items()},
                  container_sampled_maxima=dict(peaks), sampled_max_sum_own_container_memory_mib=maximum_total)
    output=root/'live-measurements-summary.json'
    output.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')
    print('OBSERVATIONS_SUMMARIZED',len(stamps),'PRODUCER_DELIVERED',result['producer_delivered_total'])


if __name__ == '__main__':
    main()
