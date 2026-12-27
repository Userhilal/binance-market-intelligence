"""Install the versioned 21-variable RF and rebuild its held-out predictions in the isolated lakehouse."""
import argparse,json,shutil,hashlib,sys,uuid
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from delta.tables import DeltaTable
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
from machine_learning.forecast.verify_holdout import replay
p=argparse.ArgumentParser(description=__doc__);p.add_argument('--lake',default='/home/jovyan/lakehouse');p.add_argument('--features-path')
p.add_argument('--report',type=Path,default=ROOT/'.delivery/evidence/import.json');args=p.parse_args()
LAKE=Path(args.lake);SOURCE=ROOT/'models/volatility_risk/model'
MODEL=LAKE/'models/volatility-rf-return-1pct-v2';HOLDOUT=LAKE/'gold/binance_volatility_holdout_return-1pct-v2'
meta=json.loads((ROOT/'models/volatility_risk/metrics.json').read_text(encoding='utf-8'))
spark=SparkSession.builder.appName('RC1TrustedAssetImport').getOrCreate();spark.sparkContext.setLogLevel('WARN')
def validate_model(path):
    stages=list((path/'stages').glob('*RandomForest*'))
    if len(stages)!=1 or not list((stages[0]/'data').glob('*.parquet')) or not list((stages[0]/'treesMetadata').glob('*.parquet')):raise ValueError('RF tree data missing')
    model=PipelineModel.load(str(path))
    if model.uid!=meta['model_uid'] or model.stages[0].getInputCols()!=meta['features'] or model.stages[1].numFeatures!=21 or len(meta['features'])!=21:raise ValueError('RF UID/features mismatch')
    return model.uid
try:
    uid=validate_model(SOURCE)
    if MODEL.exists():
        for file in SOURCE.rglob('*'):
            other=MODEL/file.relative_to(SOURCE)
            if file.is_file() and (not other.is_file() or hashlib.sha256(file.read_bytes()).digest()!=hashlib.sha256(other.read_bytes()).digest()):raise ValueError('Existing imported asset differs; preserved: '+str(MODEL))
    else:
        MODEL.parent.mkdir(parents=True,exist_ok=True);stage=MODEL.with_name(MODEL.name+'.staging-'+uuid.uuid4().hex)
        shutil.copytree(SOURCE,stage);validate_model(stage);stage.rename(MODEL)
    if not DeltaTable.isDeltaTable(spark,str(HOLDOUT)):
        # Scored here from the rebuilt features; verify_holdout.py then compares the metrics with the training report.
        source=argparse.Namespace(model_path=str(MODEL),historical_path=args.features_path or str(LAKE/'gold/market_features'))
        replay(spark,source,meta)[0].drop('features','rawPrediction','probability','prediction').write.format('delta').save(str(HOLDOUT))
    count=spark.read.format('delta').load(str(HOLDOUT)).count()
    if count!=meta['split_rows']['test']:raise ValueError('Incomplete held-out data')
    report=dict(model_uid=uid,tree_data_present=True,features=meta['features'],holdout_rows=count,target_kind=meta['target_kind'],note='Held-out rows scored by the saved model on the rebuilt features; comparison with the training metrics is a separate check')
    args.report.parent.mkdir(parents=True,exist_ok=True);args.report.write_text(json.dumps(report,indent=2)+'\n');print('RC1_MODEL_LOADED',uid,count)
finally:spark.stop()
