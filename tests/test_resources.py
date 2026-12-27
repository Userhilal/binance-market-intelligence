import json
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "delivery"))
import manage  # noqa: E402
from monitoring.metrics_server import resource_metrics, text_metrics  # noqa: E402

# Shape of real `docker stats --format '{{json .}}'` rows.
ROWS = [{"Name": "bmi-rc1-spark-1", "CPUPerc": "78.22%", "MemUsage": "1.5GiB / 4GiB"},
        {"Name": "bmi-rc1-market-db-1", "CPUPerc": "0.00%", "MemUsage": "55.67MiB / 256MiB"},
        {"Name": "another-project-1", "CPUPerc": "9.00%", "MemUsage": "10MiB / 1GiB"}]


class ResourceTests(unittest.TestCase):
    def setUp(self):
        self.previous = getattr(manage, "STATE", None)
        manage.STATE = {"project": "bmi-rc1"}
        self.addCleanup(setattr, manage, "STATE", self.previous)

    def test_only_this_project_is_measured(self):
        sample = manage.resource_sample(ROWS, 6_000)
        self.assertEqual(set(sample["containers"]), {"spark", "market-db"})
        self.assertEqual(sample["containers"]["spark"], {"cpu_percent": 78.22, "memory_mib": 1536.0, "memory_limit_mib": 4096.0})

    def test_metrics_then_silence_when_the_sample_is_old(self):
        sample = manage.resource_sample(ROWS, 6_000)
        now = datetime.fromisoformat(sample["timestamp"]).timestamp()
        text = "\n".join(resource_metrics(sample, now + 30))
        self.assertIn('binance_container_memory_ratio{service="spark"} 0.375', text)
        self.assertIn("binance_disk_free_bytes 6000.0", text)
        self.assertEqual(len(resource_metrics(sample, now + 600)), 1)

    def test_a_missing_or_broken_file_hides_only_its_own_metrics(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "snapshot.json"
            (path.parent / "resources.json").write_text("{", encoding="utf-8")
            self.assertEqual(text_metrics(path, datetime.now(timezone.utc)), "binance_snapshot_available 0\n")


if __name__ == "__main__":
    unittest.main()
