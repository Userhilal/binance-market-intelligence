"""Freshness between publications, from publication-N.json only (read-only)."""
import json,sys,statistics as st
from pathlib import Path
from datetime import datetime,timedelta
d=Path(sys.argv[1]); since=sys.argv[2] if len(sys.argv)>2 else None
T=lambda s:datetime.fromisoformat(s.replace('Z','+00:00'))
pubs=sorted((json.loads(p.read_text()) for p in d.glob('publication-*.json')),key=lambda x:x['published_at_utc'])
if since:pubs=[p for p in pubs if p['published_at_utc']>=since]
gaps=[(T(b['published_at_utc'])-T(a['published_at_utc'])).total_seconds() for a,b in zip(pubs,pubs[1:])]
print('publications',len(pubs),pubs[0]['published_at_utc'][:19],'->',pubs[-1]['published_at_utc'][:19])
q=lambda v:(round(st.median(v)),round(sorted(v)[int(.95*(len(v)-1))]),round(max(v)))
print('interval between publications s (median,p95,max)',q(gaps))
end=T(pubs[-1]['published_at_utc'])
for sym in ('BTCUSDT','ETHUSDT'):
    at_pub=[];stale=0.;nofc=0.;leads=[];expired_at_pub=0
    for a,b in zip(pubs,pubs[1:]+[None]):
        p=T(a['published_at_utc']); nxt=T(b['published_at_utc']) if b else end
        c=a['latest_live']['candles'][sym]
        if c:
            close=T(c)+timedelta(minutes=1);at_pub.append((p-close).total_seconds())
            stale+=max(0,(nxt-max(p,close+timedelta(seconds=300))).total_seconds())
        fc=[f for f in a['forecasts'] if f['symbol']==sym]
        due=max([T(f['outcome_due_at']) for f in fc],default=None)
        for f in fc:
            if f.get('recorded_at_utc'):leads.append((T(f['outcome_due_at'])-T(f['recorded_at_utc'])).total_seconds())
        if due is None or due<=p:expired_at_pub+=1;nofc+=(nxt-p).total_seconds()
        else:nofc+=max(0,(nxt-due).total_seconds())
    total=(end-T(pubs[0]['published_at_utc'])).total_seconds()
    print(sym,'candle age at publication s (median,p95,max)',q(at_pub),'| time with candle >300s between publications',round(stale),'s of',round(total),
          '| time without valid forecast',round(nofc),'s | publications without valid forecast',expired_at_pub,'| lead at recording (min,median)',(round(min(leads)),round(st.median(leads))) if leads else None)
