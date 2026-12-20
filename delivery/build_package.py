"""Build the RC package from verified official ZIPs and explicitly named stable tables/models."""
import json,hashlib,zipfile
from pathlib import Path
ROOT=Path('/home/jovyan/work')
LAKE=Path('/home/jovyan/lakehouse')
TARGET=ROOT/'delivery/artifacts/bmi-rc1-data-models.zip'
if TARGET.exists():raise SystemExit('Refusing to overwrite an existing release package')
entries=[]
for p in sorted((ROOT/'data/raw/binance/spot/klines/1m/monthly').rglob('*')):
    if p.is_file() and (p.suffix=='.zip' or p.name.endswith('.CHECKSUM')):
        entries.append((p,'historical/'+p.relative_to(ROOT/'data/raw/binance/spot/klines/1m/monthly').as_posix()))
for relative in ('models/volatility-rf-return-1pct-v1','gold/binance_volatility_holdout_return-1pct-v1'):
    for p in sorted((LAKE/relative).rglob('*')):
        if p.is_file():entries.append((p,'lakehouse/'+p.relative_to(LAKE).as_posix()))
for p in sorted((ROOT/'models/anomaly_detection').glob('*.joblib')):
    entries.append((p,'anomaly/'+p.name))
metrics=ROOT/'monitoring/forecast-metrics-return-1pct-v1.json'
entries.append((metrics,'reports/'+metrics.name))
assert len([p for p,n in entries if n.endswith('.zip')])==24
for p,n in entries:
    if n.endswith('.zip'):
        expected=p.with_suffix('.zip.CHECKSUM').read_text().split()[0].lower()
        assert hashlib.sha256(p.read_bytes()).hexdigest()==expected
files=[dict(path=n,size=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest()) for p,n in entries]
meta=dict(format=1,package_file=TARGET.name,period='2025-12-01/2026-11-30',symbols=['BTCUSDT','ETHUSDT'],rows_per_symbol=525600,
          target='return-1pct',rf_uid=json.loads(metrics.read_text())['model_uid'],spark='4.0.0',delta='4.0.0',files=files,
          excluded=['live trades','live candles/scores/alerts','live snapshots','Kafka data','streaming checkpoints','Python environments','secrets'])
with zipfile.ZipFile(TARGET,'x',compression=zipfile.ZIP_DEFLATED,compresslevel=6) as z:
    for p,n in entries:z.write(p,n)
    z.writestr('MANIFEST.json',json.dumps(meta,indent=2)+'\n')
meta['package_sha256']=hashlib.sha256(TARGET.read_bytes()).hexdigest();meta['package_bytes']=TARGET.stat().st_size
(ROOT/'delivery/package-manifest.json').write_text(json.dumps(meta,indent=2)+'\n')
(ROOT/'delivery/artifacts/SHA256SUMS').write_text(meta['package_sha256']+'  '+TARGET.name+'\n')
print('PACKAGE_BUILT',meta['package_bytes'],meta['package_sha256'],len(files))
