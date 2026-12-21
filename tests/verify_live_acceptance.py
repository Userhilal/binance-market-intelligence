"""Fail-closed live acceptance: never substitutes archived evidence for actual runtime."""
import argparse
import json
import math
from datetime import datetime, timezone
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
SYMBOLS=('BTCUSDT','ETHUSDT')


def utc(value):
    t=datetime.fromisoformat(value.replace('Z','+00:00'))
    if t.utcoffset() is None or t.utcoffset().total_seconds()!=0:
        raise ValueError('Expected UTC')
    return t.timestamp()


def verify(snapshot, health, now):
    failures=[]
    def require(ok,message):
        if not ok: failures.append(message)
    def latest(table,symbol,field):
        candidates=[r for r in (snapshot.get(table) or {}).get('rows',[]) if r.get('symbol')==symbol and r.get('data_origin')=='live_stream']
        return max(candidates,key=lambda r:utc(r[field]),default=None)
    require(0<=now-utc(snapshot['generated_at'])<=300,'Snapshot is absent or stale')
    require(0<=now-utc(health['timestamp'])<=90,'Spark heartbeat is stale')
    require(health.get('state')=='running' and len(health.get('queries',{}))==3 and all(q.get('active') for q in health['queries'].values()),'Three active streaming queries required')
    meta=snapshot.get('metrics') or {}
    require(bool(meta.get('model_uid')),'Active forecast model identity is missing')
    audit=snapshot.get('convergence') or {}
    require(audit.get('replay_enabled') is False,'Live convergence provenance is not verified')
    for symbol in SYMBOLS:
        c=latest('candles',symbol,'open_time'); s=latest('scores',symbol,'open_time'); f=latest('forecasts',symbol,'decision_time'); o=latest('outcomes',symbol,'outcome_observed_at')
        require(c is not None and 0<=now-(utc(c['open_time'])+60)<=300,f'{symbol}: no fresh trade-derived candle')
        require(s is not None and 0<=now-(utc(s['open_time'])+60)<=300,f'{symbol}: no fresh anomaly score')
        if f:
            decision, issued, recorded, due, end=(utc(f[k]) for k in ('decision_time','issued_at_utc','recorded_at_utc','outcome_due_at','target_end_time'))
            require(decision<=issued<=recorded<=now<due and due-decision==300 and due-end==60 and f.get('model_uid')==meta.get('model_uid') and 0<=f['probability_high_volatility']<=1 and f['predict_high_volatility']==(f['probability_high_volatility']>=meta['prediction_threshold_selected_on_validation']),f'{symbol}: invalid or expired prediction')
        else: require(False,f'{symbol}: no genuine forecast')
        if o:
            require(utc(o['recorded_at_utc'])<utc(o['outcome_due_at'])<=utc(o['outcome_observed_at'])<=now and 0<=now-utc(o['outcome_due_at'])<=1200 and o.get('model_uid')==meta.get('model_uid') and math.isfinite(o['future_rv_5m']) and o['label'] in (0,1),f'{symbol}: invalid or stale observed outcome')
        else: require(False,f'{symbol}: no matched actual outcome yet')
    return failures


def measures(snapshot, health, now):
    """Observed values only, for evidence; they never change the verdict above."""
    def age(stamp, offset=0):
        try: return round(now-(utc(stamp)+offset),1)
        except (TypeError, ValueError, AttributeError): return None
    def latest(table,symbol,field):
        rows=[r for r in (snapshot.get(table) or {}).get('rows',[]) if r.get('symbol')==symbol and r.get('data_origin')=='live_stream']
        return max(rows,key=lambda r:utc(r[field]),default=None)
    out=dict(snapshot_age_seconds=age(snapshot.get('generated_at')),heartbeat_age_seconds=age(health.get('timestamp')))
    for symbol in SYMBOLS:
        c=latest('candles',symbol,'open_time'); f=latest('forecasts',symbol,'decision_time')
        due=utc(f['outcome_due_at']) if f else None
        out[symbol]=dict(candle_age_seconds=age(c['open_time'],60) if c else None,
            forecast_valid_now=bool(f) and due>now, forecast_seconds_to_due=round(due-now,1) if f else None,
            forecast_lead_at_recording_seconds=round(due-utc(f['recorded_at_utc']),1) if f and f.get('recorded_at_utc') else None)
    return out


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--snapshot',type=Path,default=ROOT/'monitoring/snapshot.json')
    p.add_argument('--health',type=Path,default=ROOT/'monitoring/stream-health.json')
    p.add_argument('--report',type=Path,help='Write the current gate result, without reusing previous logs')
    p.add_argument('--kind',choices=('publication','periodic','final'),help='Why this check ran (recorded only)')
    p.add_argument('--phase',choices=('startup','established'),help='Before or after the first passed check (recorded only)')
    args=p.parse_args()
    observed={}
    try:
        snapshot=json.loads(args.snapshot.read_text(encoding='utf-8')); health=json.loads(args.health.read_text(encoding='utf-8'))
        now=datetime.now(timezone.utc).timestamp()
        errors=verify(snapshot,health,now)
        try: observed=measures(snapshot,health,now)
        except (ValueError, KeyError, TypeError) as e: observed=dict(error=str(e))
    except (OSError, ValueError, KeyError, TypeError) as e:
        errors=[str(e)]
    if args.report:
        args.report.parent.mkdir(parents=True,exist_ok=True)
        args.report.write_text(json.dumps(dict(observed_at_utc=datetime.now(timezone.utc).isoformat(),
            passed=not errors,failures=errors,kind=args.kind,phase=args.phase,measures=observed,
            snapshot=str(args.snapshot),health=str(args.health)),indent=2)+'\n',encoding='utf-8')
    if errors:
        print('LIVE_ACCEPTANCE_NOT_PASSED')
        for e in errors: print('-',e)
        raise SystemExit(1)
    print('LIVE_SNAPSHOT_ACCEPTANCE_PASSED (both markets; fresh candles, scores, forecasts and matched outcomes)')

if __name__=='__main__': main()
