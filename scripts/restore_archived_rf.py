"""Restore the supplied real model without silently replacing an existing run."""
import argparse
import hashlib
import json
import shutil
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--model-path',type=Path,required=True)
    p.add_argument('--report',type=Path,required=True)
    args=p.parse_args()
    source=ROOT/'evidence/models/volatility-rf'
    original=ROOT/'evidence/forecast-metrics.json'
    if args.model_path.exists() or args.report.exists():
        raise SystemExit('Refusing to overwrite an existing model/report. Train or choose a new path.')
    metadata=next((source/'metadata').glob('part-*.txt'))
    uid=json.loads(metadata.read_text(encoding='utf-8'))['uid']
    report=json.loads(original.read_text(encoding='utf-8'))
    if report.get('model_uid') not in (None,uid):
        raise ValueError('Archived model identity mismatch')
    report.update(model_uid=uid, target_kind=report.get('target_kind','realized-p90'),
                  archive_association='UID read from supplied model metadata; original metrics did not record UID; not a new holdout verification',
                  archived_report_sha256=hashlib.sha256(original.read_bytes()).hexdigest())
    args.model_path.parent.mkdir(parents=True,exist_ok=True)
    args.report.parent.mkdir(parents=True,exist_ok=True)
    shutil.copytree(source,args.model_path)
    temp=args.report.with_suffix('.tmp');temp.write_text(json.dumps(report,indent=2)+'\n',encoding='utf-8');temp.replace(args.report)
    print('ARCHIVED_MODEL_RESTORED; fresh Train + VerifyHoldout required for acceptance')

if __name__=='__main__':
    main()
