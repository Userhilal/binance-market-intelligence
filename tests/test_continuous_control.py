"""Regression tests for cooperative stop without contending on the live lock."""
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/"delivery"))
spec=importlib.util.spec_from_file_location("release_manage",ROOT/"delivery/manage.py")
manage=importlib.util.module_from_spec(spec)
spec.loader.exec_module(manage)

class ContinuousStopTests(unittest.TestCase):
    def test_stop_is_cooperative_and_waits_for_acknowledgment(self):
        with tempfile.TemporaryDirectory() as folder:
            local=Path(folder)
            state=local/"live-session.json"
            state.write_text(json.dumps(dict(state="running")))
            def acknowledge(_):
                self.assertTrue((local/"live-stop.request").exists())
                state.write_text(json.dumps(dict(state="stopped")))
            with patch.object(manage,"LOCAL",local), patch.object(manage.time,"sleep",side_effect=acknowledge):
                manage.request_live_stop()
            self.assertEqual(json.loads(state.read_text())["state"],"stopped")

    def test_stopped_session_is_not_relaunched_or_signalled(self):
        with tempfile.TemporaryDirectory() as folder:
            local=Path(folder)
            (local/"live-session.json").write_text(json.dumps(dict(state="stopped")))
            with patch.object(manage,"LOCAL",local):
                manage.request_live_stop()
            self.assertFalse((local/"live-stop.request").exists())

    def test_failed_stop_does_not_report_success(self):
        with tempfile.TemporaryDirectory() as folder:
            local=Path(folder)
            state=local/"live-session.json"
            state.write_text(json.dumps(dict(state="running")))
            def fail(_):state.write_text(json.dumps(dict(state="failed")))
            with patch.object(manage,"LOCAL",local),patch.object(manage.time,"sleep",side_effect=fail):
                with self.assertRaises(RuntimeError):manage.request_live_stop()

class CycleSchedulingTests(unittest.TestCase):
    def test_no_new_cycle_at_end_of_bounded_demo(self):
        self.assertFalse(manage.cycle_due(180,180,180,False,False))
        self.assertFalse(manage.cycle_due(500,180,600,False,False))
        self.assertTrue(manage.cycle_due(180,180,600,False,False))

    def test_continuous_has_no_automatic_deadline_but_honors_stop(self):
        self.assertTrue(manage.cycle_due(10000,180,float("inf"),True,False))
        self.assertFalse(manage.cycle_due(10000,180,float("inf"),True,True))

if __name__=="__main__":unittest.main()
