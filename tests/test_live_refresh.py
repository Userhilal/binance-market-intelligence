import tempfile
import threading
import time
import unittest
from pathlib import Path

try:
    from monitoring.live_refresh import table_version, wait_for_new_data
except ImportError as exc:  # pyspark lives in the Spark container
    raise unittest.SkipTest(f"Spark is not installed here: {exc}")


class LiveRefreshTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.log = Path(self.folder.name) / "_delta_log"

    def commit(self, version):
        self.log.mkdir(exist_ok=True)
        (self.log / f"{version:020d}.json").touch()

    def test_version_ignores_other_log_files_and_missing_tables(self):
        self.assertEqual(table_version(self.folder.name), -1)
        self.commit(9)
        self.commit(10)
        (self.log / "00000000000000000010.checkpoint.parquet").touch()
        (self.log / "00000000000000000011.compacted.json").touch()
        self.assertEqual(table_version(self.folder.name), 10)

    def test_new_commit_ends_the_wait_early(self):
        self.commit(0)
        threading.Timer(0.2, self.commit, [1]).start()
        started = time.monotonic()
        wait_for_new_data([self.folder.name], [0], 5, poll=0.05)
        self.assertLess(time.monotonic() - started, 3)

    def test_commit_made_during_the_work_is_not_missed(self):
        self.commit(1)
        started = time.monotonic()
        wait_for_new_data([self.folder.name], [0], 5, poll=0.05)
        self.assertLess(time.monotonic() - started, 1)

    def test_wait_is_bounded_without_new_data(self):
        self.commit(0)
        started = time.monotonic()
        wait_for_new_data([self.folder.name], [0], 0.2, poll=0.05)
        self.assertGreaterEqual(time.monotonic() - started, 0.2)


if __name__ == "__main__":
    unittest.main()
