"""Read-only detector audit of an existing, single-commit Delta feature table.
No training, Spark driver, Delta write or reference report modification.
Only version zero without checkpoints is supported, to avoid guessing Delta state.
"""
import argparse,csv,gzip,json,sys,hashlib
from pathlib import Path
from datetime import datetime,timezone
import numpy as np
import pyarrow.parquet as pq
import joblib
from threadpoolctl import threadpool_limits
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from streaming.common.phase6_contract import BASE_FEATURES,ML_FEATURES,SIGNED_LOG_FEATURES

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--features',type=Path,required=True)
    p.add_argument('--output',type=Path,required=True)
    p.add_argument('--feature-export',type=Path,required=True)
    a=p.parse_args()
    logs=sorted((a.features/'_delta_log').glob('*.json'))
    if [x.name for x in logs]!=['00000000000000000000.json'] or list((a.features/'_delta_log').glob('*.parquet')):
        raise ValueError('Only verified single-commit version zero is supported; use a Delta reader for other versions')
    entries=[json.loads(x) for x in logs[0].read_text(encoding='utf-8').splitlines()]
    if any('remove' in x for x in entries):raise ValueError('Unexpected removed files; preserved')
    files=[(a.features/x['add']['path'],x['add'].get('partitionValues',{})) for x in entries if 'add' in x]
    prep=json.loads((ROOT/'docs/anomaly_detection/phase4_preparation_audit.json').read_text(encoding='utf-8'))
    bounds={r['symbol']:int(datetime.strptime(r['first_timestamp'],'%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc).timestamp()*1e6) for r in prep['split_summary'] if r['split']=='test'}
    # Bundles are the previously identified trusted release artefacts, never user-supplied paths.
    manifest=json.loads((ROOT/'delivery/package-manifest.json').read_text(encoding='utf-8'))
    expected={x['path']:x['sha256'] for x in manifest['files']}
    model_hashes={}
    for symbol in bounds:
        path=ROOT/'models/anomaly_detection'/f'{symbol.lower()}_anomaly_models.joblib'
        digest=hashlib.sha256(path.read_bytes()).hexdigest()
        if digest!=expected['anomaly/'+path.name]:raise ValueError('Untrusted or changed anomaly bundle; loading refused')
        model_hashes[symbol]=digest
    models={s:joblib.load(ROOT/'models/anomaly_detection'/f'{s.lower()}_anomaly_models.joblib') for s in bounds}
    for s,m in models.items():
        if m['feature_columns']!=ML_FEATURES:raise ValueError('Unexpected feature order')
    counts={}
    a.feature_export.parent.mkdir(parents=True,exist_ok=True)
    with gzip.open(a.feature_export,'wt',encoding='utf-8',newline='') as target,threadpool_limits(limits=1):
        writer=csv.writer(target);writer.writerow(['symbol','open_time_us',*BASE_FEATURES])
        for file,partitions in files:
            for batch in pq.ParquetFile(file).iter_batches(batch_size=4096,columns=['symbol','open_time_us',*BASE_FEATURES]):
                values=batch.to_pydict()
                if "symbol" not in values:
                    if partitions.get("symbol") not in bounds:raise ValueError("Unexpected partition symbol")
                    values["symbol"]=[partitions["symbol"]]*batch.num_rows
                for symbol in bounds:
                    idx=[i for i,s in enumerate(values['symbol']) if s==symbol and values['open_time_us'][i]>=bounds[symbol]]
                    if not idx:continue
                    raw=np.array([[values[k][i] for k in BASE_FEATURES] for i in idx],dtype=np.float64)
                    if not np.isfinite(raw).all():raise ValueError('Non-finite retained test features')
                    matrix=raw.copy()
                    for j,k in enumerate(BASE_FEATURES):
                        if k in SIGNED_LOG_FEATURES:matrix[:,j]=np.sign(matrix[:,j])*np.log1p(np.abs(matrix[:,j]))
                    m=models[symbol];scaled=m['scaler'].transform(matrix)
                    scores=(-m['isolation_forest'].score_samples(scaled),m['kmeans'].transform(scaled).min(axis=1))
                    for j,i in enumerate(idx):
                        ts=values['open_time_us'][i]
                        month=datetime.fromtimestamp(ts/1e6,timezone.utc).strftime('%Y-%m')
                        key=(symbol,month)
                        if key not in counts:counts[key]=dict(symbol=symbol,month=month,rows=0,iforest_alerts=0,kmeans_alerts=0)
                        c=counts[key];c['rows']+=1
                        c['iforest_alerts']+=int(scores[0][j]>=m['iforest_threshold'])
                        c['kmeans_alerts']+=int(scores[1][j]>=m['kmeans_threshold'])
                        writer.writerow([symbol,ts,*raw[j]])
    with (ROOT/'docs/anomaly_detection/monthly_test_score_drift.csv').open(encoding='utf-8-sig',newline='') as stream:
        archived={(r['symbol'],r['month']):r for r in csv.DictReader(stream)}
    for key,c in counts.items():
        ref=archived[key]
        if c['rows']!=int(ref['row_count']):raise ValueError('Test coverage mismatch')
        for model in ('iforest','kmeans'):
            c[model+'_archived_alerts']=round(float(ref[model+'_alert_rate'])*c['rows'])
            c[model+'_difference']=c[model+'_alerts']-c[model+'_archived_alerts']
    report=dict(timestamp=datetime.now(timezone.utc).isoformat(),source='Rebuilt Spark Delta version 0; same trusted bundles; inference only',model_sha256=model_hashes,delta_transaction_sha256=hashlib.sha256(logs[0].read_bytes()).hexdigest(),groups=list(counts.values()))
    a.output.write_text(json.dumps(report,indent=2)+'\n',encoding='utf-8')
    print(json.dumps(report,indent=2))
if __name__=='__main__':main()
