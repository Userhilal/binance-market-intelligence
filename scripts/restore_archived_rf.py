"""Validate an archived Spark RF before publishing it to a fresh destination."""
import argparse
import hashlib
import json
import shutil
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def validate_archive(source):
    stages = list((source / 'stages').glob('*RandomForest*'))
    if len(stages) != 1 or not any((stages[0] / 'data').glob('*.parquet')) or not any((stages[0] / 'treesMetadata').glob('*.parquet')):
        raise ValueError('Incomplete archived RF: missing tree data/treesMetadata Parquet. Supply a complete trusted PipelineModel; no destination was published.')


def restore(source, original, destination, report_path):
    if destination.exists() or report_path.exists():
        raise ValueError('Refusing to overwrite an existing model/report. Choose fresh paths.')
    validate_archive(source)
    from pyspark.ml import PipelineModel
    model = PipelineModel.load(str(source))
    uid = model.uid
    report = json.loads(original.read_text(encoding='utf-8'))
    if report.get('model_uid') not in (None, uid):
        raise ValueError('Archived model identity mismatch')
    report.update(model_uid=uid, target_kind=report.get('target_kind', 'realized-p90'),
                  archive_association='Loaded PipelineModel UID; original metrics without UID remain unverified; run VerifyHoldout',
                  archived_report_sha256=hashlib.sha256(original.read_bytes()).hexdigest())
    destination.parent.mkdir(parents=True, exist_ok=True)
    report_path.parent.mkdir(parents=True, exist_ok=True)
    stage = destination.with_name(destination.name + '.staging-' + uuid.uuid4().hex)
    shutil.copytree(source, stage)
    # Keep a failed staging copy for diagnosis; never publish a partially loaded model.
    loaded = PipelineModel.load(str(stage))
    if loaded.uid != uid:
        raise ValueError(f'Copied model UID mismatch; staging preserved at {stage}')
    stage.rename(destination)
    temporary = report_path.with_name(report_path.name + '.pending-' + uuid.uuid4().hex)
    temporary.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    temporary.rename(report_path)
    print('ARCHIVED_MODEL_LOADED_AND_RESTORED; VerifyHoldout still required')


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--model-path', type=Path, required=True)
    p.add_argument('--report', type=Path, required=True)
    args = p.parse_args()
    source = ROOT / 'evidence/models/volatility-rf'
    validate_archive(source)
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName('ValidateArchivedRF').getOrCreate()
    try:
        restore(source, ROOT / 'evidence/forecast-metrics.json', args.model_path, args.report)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
