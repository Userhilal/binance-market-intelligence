from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[2]


class Phase6OrchestratorContractTests(unittest.TestCase):
    def test_all_in_one_runner_covers_preflight_stream_and_final_gate(self):
        script = (ROOT / "run_phase6_all.ps1").read_text(encoding="utf-8")
        required = (
            "create_phase6_topics.ps1",
            "check_phase6_environment.ps1",
            "unittest discover -s .\\streaming\\tests",
            "py_compile",
            "phase6_runtime_probe.py",
            "-Step Recover",
            "run_phase6_producer.ps1",
            "run_phase6_pipeline.ps1",
            "verify_phase6_pipeline.ps1",
        )
        for item in required:
            with self.subTest(item=item):
                self.assertIn(item, script)

    def test_integrated_runner_uses_locked_spark_wrapper_and_v3_paths(self):
        script = (ROOT / "streaming/scripts/run_phase6_pipeline.ps1").read_text(encoding="utf-8")
        self.assertIn("bash scripts/spark_batch.sh streaming/spark/03_run_phase6_pipeline.py", script)
        self.assertIn("binance_trades_realtime_v3", script)
        self.assertIn("binance_candles_1m_v3", script)
        self.assertNotIn("/usr/local/spark/bin/spark-submit", script)
        self.assertNotIn("binance_trades_realtime_v2", script)

    def test_final_verifier_checks_rest_parity_and_uses_locked_spark_wrapper(self):
        launcher = (ROOT / "streaming/scripts/verify_phase6_pipeline.ps1").read_text(encoding="utf-8")
        verifier = (ROOT / "streaming/spark/04_verify_phase6_pipeline.py").read_text(encoding="utf-8")
        self.assertIn("bash scripts/spark_batch.sh streaming/spark/04_verify_phase6_pipeline.py", launcher)
        self.assertIn("--recovery-file", launcher)
        self.assertIn("Official Binance REST candle parity", verifier)
        self.assertIn("binance_anomaly_alerts_v3", launcher)

    def test_phase6_runner_does_not_delete_user_data_or_checkpoints(self):
        files = (
            ROOT / "run_phase6_all.ps1",
            ROOT / "streaming/scripts/run_phase6_pipeline.ps1",
            ROOT / "streaming/scripts/verify_phase6_pipeline.ps1",
        )
        forbidden = ("docker compose down -v", "Remove-Item", "rm -rf", "DROP TABLE", "VACUUM RETAIN 0 HOURS")
        for path in files:
            content = path.read_text(encoding="utf-8")
            for marker in forbidden:
                with self.subTest(path=path.name, marker=marker):
                    self.assertNotIn(marker.lower(), content.lower())


if __name__ == "__main__":
    unittest.main()
