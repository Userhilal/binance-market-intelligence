"""The live driver records its own source; a replay driver can never pass as live."""
from argparse import Namespace
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]


def load_pipeline():
    spec = importlib.util.spec_from_file_location("phase6_pipeline", ROOT / "streaming/spark/03_run_phase6_pipeline.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "PySpark runs in the Spark container")
class LiveProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.module = load_pipeline()
        self.tmp = tempfile.TemporaryDirectory()
        self.module.PROVENANCE_OUTPUT = str(Path(self.tmp.name) / "live-provenance.json")
        self.module.CANONICAL_AUDIT = Path(self.tmp.name) / "absent.json"

    def tearDown(self):
        self.tmp.cleanup()

    def record(self, origin):
        self.module._write_live_provenance(Namespace(data_origin=origin, input_topic="binance.trades.realtime.v1"))
        return json.loads(Path(self.module.PROVENANCE_OUTPUT).read_text(encoding="utf-8"))

    def test_live_stream_driver_is_not_a_replay(self):
        record = self.record("live_stream")
        self.assertIs(record["replay_enabled"], False)
        self.assertIsNone(record["canonical_convergence"])

    def test_archive_replay_driver_is_reported_as_replay(self):
        self.assertIs(self.record("historical_replay")["replay_enabled"], True)

    def test_canonical_audit_is_attached_unchanged(self):
        audit = {"replay_enabled": False, "recent_minutes": 1200}
        self.module.CANONICAL_AUDIT.write_text(json.dumps(audit), encoding="utf-8")
        self.assertEqual(self.record("live_stream")["canonical_convergence"], audit)


if __name__ == "__main__":
    unittest.main()
