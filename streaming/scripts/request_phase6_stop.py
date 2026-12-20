"""Request shutdown of exactly one Phase 6 driver in this Linux project container."""
import argparse
import json
import os
import signal
import time
from pathlib import Path
from datetime import datetime

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--allow-legacy-termination',action='store_true',help='Explicit interruption of a pre-protocol driver; not claimed graceful')
    p.add_argument('--require-idle',action='store_true',help='Read-only startup guard; refuse an already-running Phase 6 driver')
    p.add_argument('--wait-seconds',type=int,default=180)
    args=p.parse_args()
    if not 1 <= args.wait_seconds <= 600:
        p.error('--wait-seconds must be between 1 and 600')
    matches=[]
    for entry in Path('/proc').iterdir():
        if not entry.name.isdigit():continue
        try:
            command=(entry/'cmdline').read_bytes().decode().split('\0')
            if Path(command[0]).name.startswith('python') and any(x.endswith('streaming/spark/03_run_phase6_pipeline.py') for x in command):
                matches.append(int(entry.name))
        except (OSError,UnicodeError,IndexError):pass
    if not matches:
        print('NO_RUNNING_PHASE6_DRIVER');raise SystemExit(0)
    if args.require_idle:raise SystemExit('Phase 6 driver already running in this project; inspect Status and stop it cleanly before another launch')
    if len(matches)!=1:raise SystemExit('Refusing to signal multiple matching drivers')
    health_path=Path('/home/jovyan/work/monitoring/stream-health.json')
    health=json.loads(health_path.read_text()) if health_path.is_file() else {}
    legacy=health.get('stop_protocol')!='signal-flag-v1'
    if legacy and not args.allow_legacy_termination:
        raise SystemExit('Driver predates the graceful signal protocol. Existing checkpoints are preserved; explicit legacy interruption is required.')
    pid=matches[0]
    boot_epoch=time.time()-float(Path('/proc/uptime').read_text().split()[0])
    process_start=boot_epoch+int(Path(f'/proc/{pid}/stat').read_text().split()[21])/os.sysconf('SC_CLK_TCK')
    heartbeat_epoch=datetime.fromisoformat(health.get('timestamp','').replace('Z','+00:00')).timestamp() if health.get('timestamp') else 0
    if not legacy and heartbeat_epoch < process_start:
        raise SystemExit('Heartbeat predates this driver. Wait for its three queries to start before requesting a graceful stop.')
    started=time.monotonic()
    os.kill(pid,signal.SIGTERM)
    while Path(f'/proc/{pid}').exists() and time.monotonic()-started<args.wait_seconds:time.sleep(1)
    if Path(f'/proc/{pid}').exists():raise SystemExit('Driver has not exited within the observation bound; no force kill or checkpoint deletion performed')
    print(json.dumps({'pid':pid,'elapsed_seconds':round(time.monotonic()-started,3),'method':'legacy process interruption' if legacy else 'signal flag and normal shutdown','checkpoints_deleted':False}))
    if not legacy:
        health=json.loads(health_path.read_text())
        if health.get('state')!='stopped' or any(q.get('active') for q in health.get('queries',{}).values()):
            raise SystemExit('Process exited but clean stopped heartbeat was not confirmed')
        print('PHASE6_STOPPED_CHECKPOINTS_RETAINED')


if __name__ == "__main__":
    main()
