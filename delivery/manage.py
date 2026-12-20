"""Isolated release controller. No legacy Compose launcher is invoked."""
import argparse, json, os, re, secrets, shutil, socket, subprocess, sys, time
from datetime import datetime, timezone
from pathlib import Path
import assets
ROOT=Path(__file__).resolve().parents[1]
LOCAL=ROOT/'.delivery'; EVIDENCE=LOCAL/'evidence'
LAKE='/home/jovyan/lakehouse'; WORK='/home/jovyan/work'

def utc():return datetime.now(timezone.utc).isoformat()
def save(path,value):
    path.parent.mkdir(parents=True,exist_ok=True)
    pending=path.with_suffix(path.suffix+'.pending')
    pending.write_text(json.dumps(value,indent=2)+'\n',encoding='utf-8')
    pending.replace(path)

def run(argv,label,allow=False):
    print(utc(),label,flush=True)
    started=utc(); path=EVIDENCE/(label+'.log'); path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('ab') as log:result=subprocess.run([str(x) for x in argv],cwd=ROOT,stdout=log,stderr=subprocess.STDOUT)
    with (EVIDENCE/'commands.jsonl').open('a',encoding='utf-8') as log:
        log.write(json.dumps(dict(start=started,end=utc(),argv=[str(x) for x in argv],exit_code=result.returncode,log=path.name))+'\n')
    print(label,'exit',result.returncode,flush=True)
    if result.returncode and not allow:raise RuntimeError(f'{label} failed (exit {result.returncode}); inspect {path}')
    return result.returncode

def compose(*args):return ['docker','compose','--project-directory',str(ROOT),'--env-file',str(LOCAL/'.env'),'-f',str(ROOT/'compose.release.yml'),'-p',STATE['project'],*args]
def dc(label,*args,allow=False):return run(compose(*args),label,allow)
def spark(label,script,*args,allow=False):return dc(label,'exec','-T','spark','bash','scripts/spark_batch.sh',script,*args,allow=allow)
def host(label,script,*args,allow=False):return run([sys.executable,script,*args],label,allow)
def capture(argv):return subprocess.check_output(argv,cwd=ROOT,text=True,encoding='utf-8').strip()

def configure(args):
    if (LOCAL/'state.json').exists():
        state=json.loads((LOCAL/'state.json').read_text())
        if (args.project and args.project!=state['project']) or (args.port_base and args.port_base!=state['port_base']):
            raise ValueError('Existing release state differs; preserved. Use a distinct clean clone.')
        if not (LOCAL/'.env').exists():raise ValueError('Local secrets missing; existing volumes preserved. Restore your local .delivery/.env.')
        return state
    if args.action!='Install':raise ValueError('Run Install first.')
    name=args.project or 'bmi-rc1'; base=args.port_base or 19090
    if not re.fullmatch(r'bmi-rc1(?:-[a-z0-9-]+)?',name):raise ValueError('Namespace must start with bmi-rc1; legacy projects are forbidden.')
    if not 10000<=base<=65000:raise ValueError('Port base out of range')
    ports=dict(zip(('KAFKA','NOTEBOOK','SPARK_UI','GRAFANA','SUPERSET'),range(base+2,base+7)))
    for port in ports.values():
        with socket.socket() as sock:
            try:sock.bind(('127.0.0.1',port))
            except OSError:raise ValueError(f'Port {port} is occupied; select a different -PortBase.')
    existing=capture(['docker','volume','ls','--filter',f'label=com.docker.compose.project={name}','-q'])
    if existing:raise ValueError('This namespace already owns volumes but no local state exists; preserved. Choose another namespace.')
    LOCAL.mkdir(exist_ok=True);EVIDENCE.mkdir(exist_ok=True)
    env=[f'BMI_PROJECT_NAME={name}']+[f'BMI_{key}_PORT={value}' for key,value in ports.items()]
    env += [key+'='+secrets.token_hex(32) for key in ('MARKET_DB_PASSWORD','MARKET_READER_PASSWORD','SUPERSET_ADMIN_PASSWORD','SUPERSET_SECRET_KEY')]
    (LOCAL/'.env').write_text('\n'.join(env)+'\n',encoding='utf-8')
    (LOCAL/'producer.env').write_text(f'KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:{ports["KAFKA"]}\nKAFKA_TOPIC_REALTIME=binance.trades.realtime.v1\nBINANCE_SYMBOLS=BTCUSDT,ETHUSDT\nBINANCE_WS_BASE_URL=wss://stream.binance.com:443\n',encoding='utf-8')
    state=dict(project=name,port_base=base,ports=ports,created_at=utc(),installed=False)
    save(LOCAL/'state.json',state);return state

def preflight():
    info=json.loads(capture(['docker','info','--format','{{json .}}']))
    if info['OSType']!='linux' or info['NCPU']<3 or info['MemTotal']<7.5*1024**3:raise RuntimeError('Docker Linux needs at least the tested allocation: 3 CPU and 7.76 GiB (minimum check 7.5 GiB).')
    save(EVIDENCE/'environment.json',dict(timestamp=utc(),commit=capture(['git','rev-parse','HEAD']),branch=capture(['git','branch','--show-current']),root=str(ROOT),python=sys.version,docker=dict(version=info['ServerVersion'],cpus=info['NCPU'],memory_bytes=info['MemTotal']),compose=capture(['docker','compose','version']),project=STATE['project'],ports=STATE['ports'],free_disk_bytes=shutil.disk_usage(ROOT).free))
    # Parse configuration without exposing interpolated credentials.
    config=json.loads(capture(compose('config','--format','json')))
    for name,volume in config.get('volumes',{}).items():
        if not volume['name'].startswith(STATE['project']+'_'):raise ValueError('Foreign volume forbidden: '+name)
    save(EVIDENCE/'compose-sanitized.json',dict(project=config['name'],services=list(config['services']),volumes={k:v['name'] for k,v in config.get('volumes',{}).items()}))

def install(args):
    preflight()
    package=Path(args.package) if args.package else ROOT/'delivery/artifacts/bmi-rc1-data-models.zip'
    meta=assets.unpack(package,ROOT/'delivery/package-manifest.json',LOCAL/'package')
    assets.install_history(LOCAL/'package',ROOT)
    for symbol in ('btcusdt','ethusdt'):
        source=LOCAL/'package/anomaly'/f'{symbol}_anomaly_models.joblib'
        if assets.digest(source)!=assets.digest(ROOT/'models/anomaly_detection'/source.name):raise ValueError('Tracked anomaly bundle differs from trusted package')
    report=LOCAL/'package/reports/forecast-metrics-return-1pct-v1.json'
    assets.copy_identical_or_new(report,ROOT/'monitoring/forecast-metrics-return-1pct-v1.json')
    save(EVIDENCE/'package.json',dict(sha256=meta['package_sha256'],bytes=meta['package_bytes'],members=len(meta['files']),verified_at=utc()))
    dc('install-core','up','-d','--wait','kafka','spark')
    dc('volume-permissions','exec','-T','--user','root','spark','sh','-c','chown jovyan:users /home/jovyan/lakehouse /home/jovyan/.ivy2')
    dc('install-runtime','exec','-T','spark','bash','-c',
       'set -euo pipefail; target=/home/jovyan/lakehouse/runtime/python-locked; if [ ! -d "$target" ]; then mkdir -p /home/jovyan/lakehouse/runtime; stage=$(mktemp -d /home/jovyan/lakehouse/runtime/rc1-stage-XXXXXX); python -m pip install --disable-pip-version-check --no-deps --ignore-installed --target "$stage" -r /home/jovyan/work/delivery/locks/runtime-py313.txt; mv "$stage" "$target"; fi')
    spark('runtime-driver-workers','scripts/verify_runtime_spark.py')
    if not STATE.get('history_built'):
        dc('historical-target-check','exec','-T','spark','python','-c',
           "from pathlib import Path; p=Path('/home/jovyan/lakehouse'); assert not any((p/x).exists() for x in ('bronze/binance_historical_klines_1m','silver/market_features')), 'Partial historical data preserved; inspect before a new build'")
        spark('historical-build','machine_learning/features/01_build_market_features.py','--materialize-layers')
        STATE['history_built']=True;save(LOCAL/'state.json',STATE)
    spark('import-model','delivery/import_spark.py')
    spark('holdout-replay','machine_learning/forecast/verify_holdout.py','--model-path',LAKE+'/models/volatility-rf-return-1pct-v1','--predictions-path',LAKE+'/gold/binance_volatility_holdout_return-1pct-v1','--metrics',WORK+'/monitoring/forecast-metrics-return-1pct-v1.json','--report',WORK+'/.delivery/evidence/holdout.json')
    host('unit-main','-m','unittest','discover','-s','tests','-p','test_*.py')
    host('unit-streaming','-m','unittest','discover','-s','streaming/tests','-p','test_*.py')
    STATE.update(installed=True,package_sha256=meta['package_sha256']);save(LOCAL/'state.json',STATE)
    dc('install-idle','stop','spark','kafka')
    print('INSTALL_VERIFIED: historical build, full RF load and held-out prediction replay; services stopped.',flush=True)

def http_wait(url,seconds=180):
    import requests
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        try:
            response=requests.get(url,timeout=5)
            if response.status_code==200:return
        except requests.RequestException:pass
        time.sleep(3)
    raise RuntimeError('Service unavailable: '+url)

def start():
    if not STATE.get('installed'):raise RuntimeError('Installation not verified yet')
    dc('start-core','up','-d','--wait','kafka','spark','market-db')
    dc('build-superset','build','superset')
    dc('init-superset','run','--rm','-T','superset','sh','-c','superset db upgrade && python /app/pythonpath/release_init.py && superset init')
    dc('start-ui','up','-d','superset','binance-exporter','prometheus','grafana')
    http_wait(f'http://127.0.0.1:{STATE["ports"]["SUPERSET"]}/health')
    http_wait(f'http://127.0.0.1:{STATE["ports"]["GRAFANA"]}/api/health')
    host('superset-bootstrap','monitoring/superset/bootstrap_market.py','--env-file',str(LOCAL/'.env'),'--port',str(STATE['ports']['SUPERSET']),'--report',str(EVIDENCE/'superset-bootstrap.json'))
    print('Grafana:',f'http://127.0.0.1:{STATE["ports"]["GRAFANA"]}/','Superset:',f'http://127.0.0.1:{STATE["ports"]["SUPERSET"]}/',flush=True)

def paths(checkpoints=False):
    result=['--bronze-path',LAKE+'/bronze/binance_trades_realtime_v3','--silver-path',LAKE+'/silver/binance_trades_realtime_v3','--gold-candles-path',LAKE+'/gold/binance_candles_1m_v3','--gold-scores-path',LAKE+'/gold/binance_anomaly_scores_v3','--gold-alerts-path',LAKE+'/gold/binance_anomaly_alerts_v3']
    if checkpoints:
        for flag,path in [('bronze','binance_trades_realtime_v3'),('silver','binance_silver_realtime_v3'),('gold','binance_gold_realtime_v3')]:result+=['--'+flag+'-checkpoint',LAKE+'/checkpoints/'+path]
        result+=['--historical-feature-path',LAKE+'/silver/market_features','--health-file',WORK+'/monitoring/stream-health.json','--disable-sql-codegen','--recovery-file',WORK+'/data/raw/recovery.jsonl']
    return result

def recover(label):host(label,'ingestion/batch/recover_minutes.py','--minutes','1200')
def publish(label):
    pinned=EVIDENCE/'publish-current-snapshot.json'
    shutil.copyfile(ROOT/'monitoring/snapshot.json',pinned)
    host(label+'-csv','monitoring/superset/market.py','export',str(pinned),'monitoring/superset/output/market.csv','--allow-empty')
    dc(label+'-postgres','exec','-T','market-db','psql','-U','binance_admin','-d','binance','-v','ON_ERROR_STOP=1','-f','/scripts/publish.sql')
    host(label+'-status','monitoring/superset/bootstrap_market.py','--env-file',str(LOCAL/'.env'),'--port',str(STATE['ports']['SUPERSET']),'--snapshot',str(pinned),'--status-only','--report',str(EVIDENCE/(label+'-status.json')))
    return pinned

def refresh(label,skip_forecast=False):
    spark(label,'scripts/run_live_cycle.py','--recovery-file',WORK+'/data/raw/recovery.jsonl','--artifact-tag','return-1pct-v1',*(['--skip-forecast','--live-gold-view'] if skip_forecast else []))
    publish(label)

def stop_driver():dc('stop-driver','exec','-T','spark','python','streaming/scripts/request_phase6_stop.py','--wait-seconds','180')

def request_live_stop():
    state_file=LOCAL/'live-session.json'
    if not state_file.exists():
        print('No continuous session has been recorded.');return
    session=json.loads(state_file.read_text())
    if session.get('state')=='stopped':
        print('Continuous session already stopped; dashboards remain available.');return
    (LOCAL/'live-stop.request').touch()
    deadline=time.monotonic()+1800
    while time.monotonic()<deadline:
        session=json.loads(state_file.read_text())
        if session.get('state') in ('stopped','failed'):
            print('Continuous session:',session['state'],'; data/checkpoints retained.')
            if session['state']=='failed':raise RuntimeError('Inspect continuous session evidence')
            return
        time.sleep(2)
    raise RuntimeError('Stop requested but not completed in 1800s; processes preserved for diagnosis.')

def cycle_due(now, next_cycle, end, continuous, stopping):
    return not stopping and now >= next_cycle and (continuous or end-now > 120)

def demo(args):
    continuous=args.action=='Live'
    stop_file=LOCAL/'live-stop.request'
    stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ');events=EVIDENCE/stamp;events.mkdir()
    if not continuous:stop_file=events/'stop.request'
    save(events/'runtime.json',dict(started_at_utc=utc(),mode='continuous' if continuous else 'bounded',
        commit=capture(['git','rev-parse','HEAD']),branch=capture(['git','branch','--show-current']),
        working_tree_status=capture(['git','status','--short']),python=sys.version,project=STATE['project'],
        ports=STATE['ports'],producer_duration_seconds=0 if continuous else args.seconds,
        driver_run_seconds=0 if continuous else args.seconds+1800))
    dc('assert-stream-idle','exec','-T','spark','python','streaming/scripts/request_phase6_stop.py','--require-idle')
    for topic in ('binance.trades.realtime.v1','binance.anomalies.realtime.v1'):
        dc('topic-'+topic,'exec','-T','kafka','/opt/kafka/bin/kafka-topics.sh','--bootstrap-server','kafka:19092','--create','--if-not-exists','--topic',topic,'--partitions','2','--replication-factor','1')
    recover('recovery-start')
    health=ROOT/'monitoring/stream-health.json'; launched=time.time()
    driver_log=(events/'stream.log').open('wb'); producer_log=(events/'producer.log').open('wb')
    driver=subprocess.Popen(compose('exec','-T','spark','bash','scripts/spark_batch.sh','streaming/spark/03_run_phase6_pipeline.py',*paths(True),'--forecast-inline','--inline-snapshot','--run-seconds',str(0 if continuous else args.seconds+1800)),cwd=ROOT,stdout=driver_log,stderr=subprocess.STDOUT)
    producer=None; auxiliary=None; auxiliary_log=None
    try:
        deadline=time.monotonic()+600
        while time.monotonic()<deadline:
            if driver.poll() is not None:raise RuntimeError('Streaming driver exited before startup; inspect '+str(events/'stream.log'))
            try:
                h=json.loads(health.read_text())
                if health.stat().st_mtime>=launched and h.get('state')=='running' and len(h.get('queries',{}))==3 and all(q.get('active') for q in h['queries'].values()):break
            except (OSError,ValueError):pass
            time.sleep(5)
        else:raise RuntimeError('Three streaming queries did not start within 600 seconds')
        save(events/'started-health.json',h)
        producer=subprocess.Popen([sys.executable,'streaming/producer/binance_trade_producer.py','--env-file',str(LOCAL/'producer.env'),'--duration-seconds',str(0 if continuous else args.seconds),'--log-every','2000','--stop-file',str(stop_file),'--health-file',str(ROOT/'monitoring/producer-health.json')],cwd=ROOT,stdout=producer_log,stderr=subprocess.STDOUT)
        save(events/'processes.json',dict(recorded_at=utc(),driver=dict(launcher_pid=driver.pid,argv=driver.args),producer=dict(launcher_pid=producer.pid,argv=producer.args)))
        if continuous:save(LOCAL/'live-session.json',dict(state='running',timestamp=utc(),controller_pid=os.getpid(),evidence=str(events.relative_to(ROOT))))
        last_gate=None;last_published_mtime=None;publication=0
        snapshot_path=ROOT/'monitoring/snapshot.json'
        end=float('inf') if continuous else time.monotonic()+args.seconds;next_recovery=0;next_stats=0;next_cycle=time.monotonic()+180;cycle=0
        while producer.poll() is None:
            now=time.monotonic()
            if driver.poll() is not None:raise RuntimeError('Streaming driver stopped during observation')
            if now>=next_recovery:recover('recovery-periodic');next_recovery=time.monotonic()+60
            if auxiliary is not None and auxiliary.poll() is not None:
                if auxiliary.returncode:raise RuntimeError('Active live cycle failed; inspect cycle log')
                save(events/f'cycle-{cycle}-process.json',dict(ended_at_utc=utc(),launcher_pid=auxiliary.pid,argv=auxiliary.args,exit_code=auxiliary.returncode))
                timing=ROOT/'monitoring/live-cycle-timing.json'
                if timing.exists():shutil.copyfile(timing,events/f'cycle-{cycle}-timing.json')
                auxiliary_log.close();auxiliary=None
                next_cycle=time.monotonic()+(300 if continuous else 30)
            if snapshot_path.exists():
                observed_mtime=snapshot_path.stat().st_mtime_ns
                if snapshot_path.stat().st_mtime>=launched and observed_mtime!=last_published_mtime:
                    pinned=publish('live-gold-publication')
                    last_published_mtime=observed_mtime;publication+=1
                    if producer.poll() is None and not stop_file.exists() and time.monotonic()<end:
                        last_gate=host('live-acceptance-periodic','tests/verify_live_acceptance.py','--snapshot',str(pinned),'--report',str(events/f'gate-{publication}.json'),allow=True)
                        save(events/f'health-{publication}.json',json.loads(health.read_text()))
                        save(events/f'producer-health-{publication}.json',json.loads((ROOT/'monitoring/producer-health.json').read_text(encoding='utf-8')))
                        view=json.loads(pinned.read_text(encoding='utf-8'))
                        save(events/f'publication-{publication}.json',dict(published_at_utc=utc(),generated_at_utc=view['generated_at'],
                            candle_view=view.get('candle_view'),gate_exit_code=last_gate,
                            rows={k:len((view.get(k) or {}).get('rows',[])) for k in ('candles','scores','alerts','forecasts','outcomes')},
                            latest_live={k:{symbol:max([r.get('decision_time',r['open_time']) for r in (view.get(k) or {}).get('rows',[]) if r['symbol']==symbol and r['data_origin']=='live_stream'],default=None) for symbol in ('BTCUSDT','ETHUSDT')} for k in ('candles','scores','forecasts','outcomes')}))
                        if last_gate==0 and not (events/'first-passed-snapshot.json').exists():shutil.copyfile(pinned,events/'first-passed-snapshot.json')
            if auxiliary is None and cycle_due(now,next_cycle,end,continuous,continuous and stop_file.exists()):
                cycle+=1;auxiliary_log=(events/f'cycle-{cycle}.log').open('wb')
                auxiliary=subprocess.Popen(compose('exec','-T','spark','bash','scripts/spark_batch.sh','scripts/run_live_cycle.py','--recovery-file',WORK+'/data/raw/recovery.jsonl','--artifact-tag','return-1pct-v1','--skip-forecast','--skip-export'),cwd=ROOT,stdout=auxiliary_log,stderr=subprocess.STDOUT)
                save(events/f'cycle-{cycle}-process.json',dict(started_at_utc=utc(),launcher_pid=auxiliary.pid,argv=auxiliary.args,exit_code=None))
            if now>=next_stats:
                result=capture(['docker','stats','--no-stream','--format','{{json .}}'])
                with (events/'docker-stats.jsonl').open('a',encoding='utf-8') as out:out.write(json.dumps(dict(timestamp=utc(),containers=[json.loads(x) for x in result.splitlines()]))+'\n')
                next_stats=time.monotonic()+30
                print(utc(),'Live observation remaining seconds:','continuous' if continuous else max(0,round(end-now)),flush=True)
            time.sleep(5)
        if producer.returncode:raise RuntimeError('WebSocket producer failed; inspect producer.log')
        completed_cycle=auxiliary is not None
        if auxiliary is not None:
            auxiliary.wait(timeout=900)
            if auxiliary.returncode:raise RuntimeError('Active live cycle failed; inspect cycle log')
            auxiliary_log.close();auxiliary=None
        if continuous:
            publish('continuous-last-publish')
            stop_gate=host('live-acceptance-continuous-final','tests/verify_live_acceptance.py','--snapshot',str(EVIDENCE/'publish-current-snapshot.json'),'--report',str(events/'post-collection-gate.json'),allow=True)
            stop_driver();driver.wait(timeout=60)
            save(EVIDENCE/'live-latest.json',dict(timestamp=utc(),operating_gate_exit_code=last_gate,post_collection_gate_exit_code=stop_gate,fully_compliant=False,evidence=str(events.relative_to(ROOT))))
            save(LOCAL/'live-session.json',dict(state='stopped',timestamp=utc(),controller_pid=os.getpid(),operating_gate_exit_code=last_gate,evidence=str(events.relative_to(ROOT))))
            return 0
        # Build a real snapshot while the three queries are still active.
        if snapshot_path.exists() and snapshot_path.stat().st_mtime>=launched:publish('live-cycle-active')
        else:refresh('live-cycle-active',skip_forecast=True)
        post_collection_gate=host('live-acceptance-active','tests/verify_live_acceptance.py','--snapshot',str(EVIDENCE/'publish-current-snapshot.json'),'--report',str(events/'active-gate.json'),allow=True)
        gate=last_gate if last_gate is not None else 1
        shutil.copyfile(EVIDENCE/'live-acceptance-active.log',events/'live-gate.log')
        save(events/'active-health.json',json.loads(health.read_text()))
        stop_driver();driver.wait(timeout=60)
        recover('recovery-drain')
        spark('drain','streaming/spark/03_run_phase6_pipeline.py',*paths(True),'--available-now')
        spark('persisted-verifier','streaming/spark/04_verify_phase6_pipeline.py',*paths(),'--kafka-bootstrap-servers','kafka:19092','--recovery-file',WORK+'/data/raw/recovery.jsonl')
        recover('recovery-final');refresh('live-cycle-final')
        summary=dict(timestamp=utc(),seconds=args.seconds,project=STATE['project'],source='Binance Spot WebSocket; REST context separately labelled',gate_exit_code=gate,post_collection_gate_exit_code=post_collection_gate,operating_gate_verified=last_gate is not None,live_snapshot_gate_passed=last_gate==0,fully_compliant=False,independent_validation="Hind pending",checkpoints_retained=True,evidence=str(events.relative_to(ROOT)))
        save(events/'summary.json',summary)
        save(EVIDENCE/'demo-latest.json',summary)
        print(json.dumps(summary,indent=2),flush=True)
        return 0 if gate==0 else 2
    finally:
        if producer is not None and producer.poll() is None:
            # No broad process termination: request this owned Python producer only.
            stop_file.touch();producer.wait(timeout=60)
        if auxiliary is not None:
            auxiliary.wait(timeout=900);auxiliary_log.close()
        # A closed docker exec launcher does not prove its Linux driver has stopped.
        if continuous or driver.poll() is None:stop_driver();driver.wait(timeout=60)
        save(events/'processes.json',dict(recorded_at=utc(),driver=dict(launcher_pid=driver.pid,argv=driver.args,exit_code=driver.returncode),producer=None if producer is None else dict(launcher_pid=producer.pid,argv=producer.args,exit_code=producer.returncode)))
        if continuous:
            session=json.loads((LOCAL/'live-session.json').read_text())
            if session.get('state')!='stopped':
                session.update(state='failed',timestamp=utc());save(LOCAL/'live-session.json',session)
        driver_log.close();producer_log.close()

def stop():
    running=capture(compose('ps','--services','--status','running')).splitlines()
    if 'spark' in running:stop_driver()
    dc('stop-services','stop')
    print('Only this release project stopped; volumes, topics, data and checkpoints retained.',flush=True)

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('action',choices=['Install','Start','Live','StopLive','Demo','Stop','Resume','Verify','Status'])
    p.add_argument('--project');p.add_argument('--port-base',type=int);p.add_argument('--seconds',type=int,default=600);p.add_argument('--package');args=p.parse_args()
    if not 180<=args.seconds<=3600:p.error('Observation must be 180–3600 seconds')
    global STATE;STATE=configure(args)
    if args.action=='StopLive':
        request_live_stop()
        return 0
    if args.action=='Status':
        print(json.dumps(STATE,indent=2))
        if (LOCAL/'live-session.json').exists():print((LOCAL/'live-session.json').read_text(encoding='utf-8'))
        dc('status','ps')
        return 0
    if args.action=='Stop' and (LOCAL/'live-session.json').exists():
        if json.loads((LOCAL/'live-session.json').read_text(encoding='utf-8')).get('state') in ('starting','running'):
            request_live_stop()
    # Cross-process lock, automatically released on exit; stale lock files are harmless.
    import msvcrt
    lock=(LOCAL/'controller.lock').open('a+b');lock.seek(0);lock.write(b'0');lock.flush();lock.seek(0)
    lock_deadline=time.monotonic()+(15 if args.action=='Stop' else 0)
    while True:
        try:
            msvcrt.locking(lock.fileno(),msvcrt.LK_NBLCK,1)
            break
        except OSError:
            if time.monotonic()>=lock_deadline:raise RuntimeError('Another release action is running; wait for it to finish')
            time.sleep(0.2)
    try:
        if args.action=='Install':install(args)
        elif args.action=='Start':start()
        elif args.action=='Live':
            stop_file=LOCAL/'live-stop.request'
            if stop_file.exists():
                stop_file.rename(LOCAL/('live-stop-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')+'.completed'))
            save(LOCAL/'live-session.json',dict(state='starting',timestamp=utc(),controller_pid=os.getpid()))
            try:
                start()
                return demo(args)
            except BaseException:
                save(LOCAL/'live-session.json',dict(state='failed',timestamp=utc(),controller_pid=os.getpid()))
                raise
        elif args.action=='Demo':return demo(args)
        elif args.action=='Resume':start();return demo(args)
        elif args.action=='Stop':stop()
        elif args.action=='Verify':
            assets.verify(ROOT/'delivery/artifacts/bmi-rc1-data-models.zip',ROOT/'delivery/package-manifest.json')
            spark('persisted-verifier','streaming/spark/04_verify_phase6_pipeline.py',*paths(),'--kafka-bootstrap-servers','kafka:19092','--recovery-file',WORK+'/data/raw/recovery.jsonl')
            latest=json.loads((EVIDENCE/'demo-latest.json').read_text());print(json.dumps(latest,indent=2));return 0 if latest.get('live_snapshot_gate_passed',latest['gate_exit_code']==0) else 2
        else:
            print(json.dumps({k:v for k,v in STATE.items() if k!='secrets'},indent=2));dc('status','ps')
        return 0
    finally:lock.close()

if __name__=='__main__':
    try:sys.exit(main())
    except Exception as error:print('RELEASE_BLOCKED:',error,file=sys.stderr);sys.exit(1)
