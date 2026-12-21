import unittest

from delivery.session_evidence import latest_session

DEMO_OK = dict(timestamp='2026-12-19T10:00:00+00:00', gate_exit_code=0, live_snapshot_gate_passed=True,
               evidence='.delivery/evidence/20261219T094000Z')
DEMO_KO = dict(DEMO_OK, gate_exit_code=2, live_snapshot_gate_passed=False)
LIVE_DIR = '.delivery/evidence/20261220T192126Z'
LIVE_STOPPED = dict(state='stopped', timestamp='2026-12-20T22:00:00+00:00', operating_gate_exit_code=0, evidence=LIVE_DIR)
LIVE_LATEST = dict(timestamp='2026-12-20T22:00:00+00:00', operating_gate_exit_code=0,
                   post_collection_gate_exit_code=0, evidence=LIVE_DIR)


class VerifySessionTests(unittest.TestCase):
    def test_successful_live_without_any_demo(self):
        found = latest_session(None, LIVE_LATEST, LIVE_STOPPED)
        self.assertEqual((found['mode'], found['result'], found['passed']), ('Live', 'réussie', True))
        self.assertEqual(found['evidence'], LIVE_DIR)

    def test_successful_live_after_failed_demo(self):
        found = latest_session(DEMO_KO, LIVE_LATEST, LIVE_STOPPED)
        self.assertEqual((found['mode'], found['passed']), ('Live', True))
        self.assertEqual(found['older_sessions_ignored'][0]['result'], 'échouée')

    def test_failed_live_after_successful_demo_is_not_hidden(self):
        failed = dict(state='failed', timestamp='2026-12-20T22:00:00+00:00', evidence=LIVE_DIR)
        found = latest_session(DEMO_OK, None, failed)
        self.assertEqual((found['mode'], found['result'], found['passed']), ('Live', 'échouée', False))

    def test_no_evidence(self):
        found = latest_session(None, None, None)
        self.assertEqual((found['result'], found['passed'], found['mode']), ('aucune preuve', False, None))

    def test_stale_live_report_is_not_reused_for_a_newer_session(self):
        newer = dict(state='stopped', timestamp='2026-12-21T09:00:00+00:00', operating_gate_exit_code=1,
                     evidence='.delivery/evidence/20261221T080000Z')
        found = latest_session(None, LIVE_LATEST, newer)
        self.assertEqual((found['passed'], found['gate_exit_code']), (False, 1))

    def test_failed_check_at_stop_fails_the_live(self):
        found = latest_session(None, dict(LIVE_LATEST, post_collection_gate_exit_code=1), LIVE_STOPPED)
        self.assertEqual((found['result'], found['passed']), ('échouée', False))

    def test_interrupted_and_unfinished_live_never_pass(self):
        for state, result in (('interrupted', 'interrompue'), ('running', 'non terminée')):
            found = latest_session(DEMO_OK, LIVE_LATEST, dict(LIVE_STOPPED, state=state))
            self.assertEqual((found['result'], found['passed']), (result, False))

    def test_demo_newer_than_live_is_the_one_judged(self):
        demo = dict(DEMO_KO, timestamp='2026-12-21T10:00:00+00:00')
        found = latest_session(demo, LIVE_LATEST, LIVE_STOPPED)
        self.assertEqual((found['mode'], found['passed']), ('Demo', False))


if __name__ == '__main__':
    unittest.main()
