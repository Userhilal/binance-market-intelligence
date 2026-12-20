"""Quantify archived detector discrepancies without altering bundles or references."""
import argparse
import json
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import numpy as np
from tests import verify_history as audit


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--output', type=Path, required=True)
    args = p.parse_args()
    config = audit.load(audit.ROOT / 'config/anomaly_detection.json')
    prep = audit.load(audit.DETECTION / 'phase4_preparation_audit.json')
    drift = audit.records(audit.DETECTION / 'monthly_test_score_drift.csv')
    results = []
    overlaps = []
    stability = []
    for symbol in ('BTCUSDT', 'ETHUSDT'):
        candles = audit.read_history(symbol)
        cols = audit.engineer(candles)
        audit.verify_features(symbol, cols)
        test, rule, flags = audit.verify_splits(symbol, candles[0], cols, config, prep)
        threshold, = [r for r in audit.load(audit.DETECTION / 'model_thresholds.json') if r['symbol'] == symbol]
        scores = audit.rescore(symbol, cols, test, threshold, audit.ROOT / 'models/anomaly_detection' / f'{symbol.lower()}_anomaly_models.joblib')
        months = candles[0, test].astype('datetime64[us]').astype('datetime64[M]')
        for width in (5, 15, 60):
            std = cols[f'volatility_{width}m']
            z = cols[f'return_zscore_{width}m']
            stability.append(dict(symbol=symbol, window_minutes=width,
                insufficient_history_rows=int(np.isnan(std).sum()), zero_std_windows=int((std == 0).sum()),
                positive_std_below_1e_minus6=int(((std > 0) & (std < 1e-6)).sum()),
                maximum_absolute_zscore=float(np.nanmax(np.abs(z)))))
        for row in (r for r in drift if r['symbol'] == symbol):
            mask = months == np.datetime64(row['month'], 'M')
            hits = {'rules': flags[test][mask],
                    'isolation_forest': scores['isolation_forest'][mask] >= threshold['iforest_threshold'],
                    'minibatch_kmeans': scores['minibatch_kmeans'][mask] >= threshold['kmeans_distance_threshold']}
            unions = np.logical_or.reduce(list(hits.values()))
            pairs = {}
            for left, right in (('rules','isolation_forest'), ('rules','minibatch_kmeans'), ('isolation_forest','minibatch_kmeans')):
                joint = int((hits[left] & hits[right]).sum())
                either = int((hits[left] | hits[right]).sum())
                pairs[left+'__'+right] = dict(intersection=joint, union=either, jaccard=joint/either if either else None)
            overlaps.append(dict(symbol=symbol, month=row['month'], rows=int(mask.sum()),
                alert_counts={k:int(v.sum()) for k,v in hits.items()},
                alert_rates={k:float(v.mean()) for k,v in hits.items()},
                union_count=int(unions.sum()), all_three_count=int(np.logical_and.reduce(list(hits.values())).sum()), pairs=pairs))
            for name, prefix, key in [('isolation_forest', 'iforest', 'iforest_threshold'), ('minibatch_kmeans', 'kmeans', 'kmeans_distance_threshold')]:
                values = scores[name][mask]
                cutoff = threshold[key]
                actual = int((values >= cutoff).sum())
                archived = round(float(row[f'{prefix}_alert_rate']) * int(row['row_count']))
                results.append(dict(symbol=symbol, month=row['month'], detector=name, rows=len(values), actual_alerts=actual,
                    archived_alerts=archived, count_difference=actual-archived, threshold=cutoff,
                    closest_threshold_distance=float(np.min(np.abs(values-cutoff))),
                    scores_within_1e_minus7=int((np.abs(values-cutoff) < 1e-7).sum()),
                    actual_quantiles={str(q): float(np.quantile(values,q)) for q in (.5,.95,.99,.995,.999)}))
    report = dict(scope='Independent NumPy feature reconstruction and trusted Git bundles; not Spark feature parity or live validation',
                  mismatching_month_detector_groups=sum(r['count_difference'] != 0 for r in results), results=results,
                  monthly_overlaps=overlaps, current_zscore_stability=stability,
                  label_note='Rates, overlap and stability only; no supervised anomaly accuracy or ground-truth labels')
    args.output.write_text(json.dumps(report, indent=2)+'\n', encoding='utf-8')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
