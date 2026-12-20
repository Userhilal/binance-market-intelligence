"""Load the supplied complete RF and validate its holdout in the isolated lakehouse."""
import json,shutil,hashlib,uuid
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from delta.tables import DeltaTable
ROOT=Path('/home/jovyan/work');SOURCE=ROOT/'.delivery/package/lakehouse';LAKE=Path('/home/jovyan/lakehouse')
meta=json.loads((ROOT/'monitoring/forecast-metrics-return-1pct-v1.json').read_text())
spark=SparkSession.builder.appName('RC1TrustedAssetImport').getOrCreate();spark.sparkContext.setLogLevel('WARN')
def validate_model(path):
    stages=list((path/'stages').glob('*RandomForest*'))
    if len(stages)!=1 or not list((stages[0]/'data').glob('*.parquet')) or not list((stages[0]/'treesMetadata').glob('*.parquet')):raise ValueError('RF tree data missing')
    model=PipelineModel.load(str(path))
    if model.uid!=meta['model_uid'] or model.stages[0].getInputCols()!=meta['features'] or model.stages[1].numFeatures!=10:raise ValueError('RF UID/features mismatch')
    return model.uid
try:
    model_source=SOURCE/'models/volatility-rf-return-1pct-v1';uid=validate_model(model_source)
    for relative in ('models/volatility-rf-return-1pct-v1','gold/binance_volatility_holdout_return-1pct-v1'):
        source=SOURCE/relative;target=LAKE/relative
        if target.exists():
            for file in source.rglob('*'):
                if file.is_file():
                    other=target/file.relative_to(source)
                    if not other.is_file() or hashlib.sha256(file.read_bytes()).digest()!=hashlib.sha256(other.read_bytes()).digest():raise ValueError('Existing imported asset differs; preserved: '+str(target))
        else:
            target.parent.mkdir(parents=True,exist_ok=True);stage=target.with_name(target.name+'.staging-'+uuid.uuid4().hex)
            shutil.copytree(source,stage)
            if relative.startswith('models/'):validate_model(stage)
            elif not DeltaTable.isDeltaTable(spark,str(stage)):raise ValueError('Holdout is not Delta')
            stage.rename(target)
    loaded=validate_model(LAKE/'models/volatility-rf-return-1pct-v1')
    holdout=spark.read.format('delta').load(str(LAKE/'gold/binance_volatility_holdout_return-1pct-v1'))
    count=holdout.count()
    if count!=meta['split_rows']['test']:raise ValueError('Incomplete held-out data')
    report=dict(model_uid=loaded,tree_data_present=True,features=meta['features'],holdout_rows=count,target_kind=meta['target_kind'],note='Import verified through PipelineModel.load; full prediction replay is a separate check')
    (ROOT/'.delivery/evidence/import.json').write_text(json.dumps(report,indent=2)+'\n');print('RC1_MODEL_LOADED',uid,count)
finally:spark.stop()
