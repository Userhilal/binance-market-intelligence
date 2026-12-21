"""Which session does Verify judge? Always the most recent one, never an older success.

Demo writes demo-latest.json when it ends. Live writes live-latest.json only on a clean
stop, while live-session.json records every state change, failures included. Verify
must therefore compare all three by date instead of reading the Demo file alone.
"""
from datetime import datetime

RESULTS = {'passed': 'réussie', 'failed': 'échouée', 'interrupted': 'interrompue',
           'unfinished': 'non terminée', 'none': 'aucune preuve'}


def _when(stamp):
    return datetime.fromisoformat(str(stamp).replace('Z', '+00:00'))


def _demo(record):
    gate = record.get('gate_exit_code')
    passed = record.get('live_snapshot_gate_passed', gate == 0) is True
    return dict(mode='Demo', timestamp=record['timestamp'], evidence=record.get('evidence'),
                outcome='passed' if passed else 'failed', gate_exit_code=gate,
                post_collection_gate_exit_code=record.get('post_collection_gate_exit_code'))


def _live(session, latest):
    state = session.get('state')
    evidence = session.get('evidence')
    report = latest if latest and evidence and latest.get('evidence') == evidence else None
    if state == 'stopped':
        gate = (report or session).get('operating_gate_exit_code')
        final = report.get('post_collection_gate_exit_code') if report else None
        # Both the last check while running and the check at stop must pass.
        outcome = 'passed' if gate == 0 and (report is None or final == 0) else 'failed'
    elif state == 'failed':
        outcome, gate = 'failed', session.get('operating_gate_exit_code')
    elif state == 'interrupted':
        outcome, gate = 'interrupted', session.get('operating_gate_exit_code')
    else:  # starting/running while Verify holds the lock: its controller is gone.
        outcome, gate = 'unfinished', session.get('operating_gate_exit_code')
    found = dict(mode='Live', timestamp=session['timestamp'], evidence=evidence, outcome=outcome,
                 session_state=state, gate_exit_code=gate,
                 basis='last check while running and check at stop; every check is listed in gate_counts and the session folder')
    if report:
        found.update(post_collection_gate_exit_code=report.get('post_collection_gate_exit_code'),
                     gate_counts=report.get('gate_counts'))
    return found


def latest_session(demo=None, live_latest=None, live_session=None):
    """Return the most recent recorded session with an explicit result."""
    candidates = []
    if demo and demo.get('timestamp'):
        candidates.append(_demo(demo))
    if live_session and live_session.get('timestamp') and live_session.get('state'):
        candidates.append(_live(live_session, live_latest))
    elif live_latest and live_latest.get('timestamp'):
        # Session state lost: only the clean-stop report remains.
        candidates.append(_live(dict(live_latest, state='stopped'), live_latest))
    if not candidates:
        return dict(mode=None, timestamp=None, evidence=None, outcome='none', result=RESULTS['none'], passed=False,
                    note='Aucune session Demo ou Live enregistrée : rien ne prouve un fonctionnement live.')
    chosen = max(candidates, key=lambda c: _when(c['timestamp']))
    chosen.update(result=RESULTS[chosen['outcome']], passed=chosen['outcome'] == 'passed',
                  older_sessions_ignored=[dict(mode=c['mode'], timestamp=c['timestamp'], result=RESULTS[c['outcome']])
                                          for c in candidates if c is not chosen])
    return chosen
