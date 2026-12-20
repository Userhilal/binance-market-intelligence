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
            with patch.object(manage,"LOCAL",local), patch.object(manage,"try_lock",return_value=None), patch.object(manage.time,"sleep",side_effect=acknowledge):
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
            with patch.object(manage,"LOCAL",local),patch.object(manage,"try_lock",return_value=None),patch.object(manage.time,"sleep",side_effect=fail):
                with self.assertRaises(RuntimeError):manage.request_live_stop()

class StaleSessionTests(unittest.TestCase):
    def test_killed_controller_does_not_block_stop(self):
        with tempfile.TemporaryDirectory() as folder:
            local=Path(folder)
            (local/"live-session.json").write_text(json.dumps(dict(state="running")))
            with patch.object(manage,"LOCAL",local),patch.object(manage,"ROOT",local), \
                 patch.object(manage,"running_services",return_value=["spark"]),patch.object(manage,"stop_driver") as driver:
                manage.request_live_stop()
            driver.assert_called_once()
            self.assertEqual(json.loads((local/"live-session.json").read_text())["state"],"interrupted")

    def test_live_controller_lock_is_exclusive_then_released(self):
        with tempfile.TemporaryDirectory() as folder,patch.object(manage,"LOCAL",Path(folder)):
            owner=manage.try_lock()
            self.assertIsNotNone(owner);self.assertIsNone(manage.try_lock())
            owner.close()
            again=manage.try_lock();self.assertIsNotNone(again);again.close()


class Attempt:
    def __init__(self,code):self.code=code;self.killed=False
    def poll(self):return self.code
    def kill(self):self.killed=True
    def wait(self,timeout=None):return self.code


class ContextRecoveryTests(unittest.TestCase):
    def test_outage_backs_off_is_visible_and_recovers(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);context=root/"recovery.jsonl";context.write_text("{}")
            now=[0.0];codes=[1,1,1,1,0];starts=[];states=[]
            def launch():starts.append(now[0]);return Attempt(codes[len(starts)-1])
            task=manage.ContextRecovery(root/"log",root/"status.json",context,launch,lambda:now[0])
            while len(states)<5:
                if task.poll():states.append(json.loads((root/"status.json").read_text())["state"])
                now[0]+=1
            self.assertEqual(states,["degraded"]*4+["current"])
            gaps=[b-a for a,b in zip(starts,starts[1:])]
            self.assertTrue(gaps[0]<gaps[1]<gaps[2]<=gaps[3]<=305,gaps)

    def test_hung_attempt_is_bounded(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);now=[0.0];hung=Attempt(None)
            task=manage.ContextRecovery(root/"log",root/"status.json",root/"absent",lambda:hung,lambda:now[0])
            self.assertFalse(task.poll());now[0]=91
            self.assertTrue(task.poll());self.assertTrue(hung.killed);self.assertEqual(task.state,"unavailable")


if __name__=="__main__":unittest.main()
