"""Catch accidental changes in the storage contract without starting Spark."""
import ast
import unittest
from pathlib import Path

PIPELINE = Path(__file__).resolve().parents[1] / "spark" / "03_run_phase6_pipeline.py"


class Phase6SinkContractTests(unittest.TestCase):
    def test_bronze_writer_explicitly_commits_to_delta(self):
        tree = ast.parse(PIPELINE.read_text(encoding="utf-8"))
        start = [node.value for node in ast.walk(tree)
                 if isinstance(node, ast.Assign)
                 and any(isinstance(t, ast.Name) and t.id == "bronze_query" for t in node.targets)]
        self.assertEqual(len(start), 1)
        formats = [ast.literal_eval(node.args[0]) for node in ast.walk(start[0])
                   if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                   and node.func.attr == "format" and node.args]
        self.assertEqual(formats, ["delta"])


if __name__ == "__main__":
    unittest.main()
