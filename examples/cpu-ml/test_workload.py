import csv
import hashlib
import json
import math
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import evaluate
import export_data


class WorkloadTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.data = self.root / "data"
        export_data.export(self.data)

    def test_export_is_deterministic_attributed_and_refuses_overwrite(self):
        second = self.root / "second"
        export_data.export(second)
        for name in ["digits.csv", "source.json"]:
            self.assertEqual((self.data / name).read_bytes(), (second / name).read_bytes())
        source = json.loads((self.data / "source.json").read_text())
        self.assertEqual(source["rows"], 1797)
        self.assertEqual(source["features"], 64)
        self.assertEqual(source["license"], "CC BY 4.0")
        self.assertEqual(source["csv_sha256"], hashlib.sha256((self.data / "digits.csv").read_bytes()).hexdigest())
        self.assertIn("Alpaydin", source["authors"])
        with self.assertRaises(FileExistsError):
            export_data.export(self.data)

    def test_real_model_predictions_repeat_and_metrics_match_validation_rows(self):
        first = self.root / "first"
        second = self.root / "second"
        metrics = evaluate.evaluate(self.data / "digits.csv", first, 20, 8, 11)
        repeated = evaluate.evaluate(self.data / "digits.csv", second, 20, 8, 11)
        self.assertEqual((first / "predictions.csv").read_bytes(), (second / "predictions.csv").read_bytes())
        self.assertEqual(metrics, json.loads((first / "metrics.json").read_text()))
        self.assertTrue(all(isinstance(value, (int, float)) and math.isfinite(value) for value in metrics.values()))
        self.assertEqual(metrics["train_rows"], 1347)
        self.assertEqual(metrics["validation_rows"], 450)
        self.assertGreaterEqual(metrics["accuracy"], 0.8)
        self.assertLessEqual(metrics["accuracy"], 1)
        self.assertEqual(metrics["accuracy"], repeated["accuracy"])
        self.assertEqual(metrics["macro_f1"], repeated["macro_f1"])
        self.assertGreaterEqual(metrics["fit_seconds"], 0)
        self.assertGreaterEqual(metrics["predict_seconds"], 0)
        with (first / "predictions.csv").open() as stream:
            rows = list(csv.DictReader(stream))
        ids = [int(row["row_id"]) for row in rows]
        self.assertEqual(ids, sorted(set(ids)))
        self.assertEqual(len(rows), 450)
        observed = sum(row["expected"] == row["predicted"] for row in rows) / len(rows)
        self.assertEqual(metrics["accuracy"], observed)
        with self.assertRaises(ValueError):
            evaluate.evaluate(self.data / "digits.csv", first, 20, 8, 11)

    def test_parameters_and_input_bytes_are_bounded_before_training(self):
        for trees, depth, seed in [(0, 8, 11), (10000, 8, 11), (20, -1, 11), (20, 8, -1)]:
            with self.subTest(parameters=(trees, depth, seed)), self.assertRaises(ValueError):
                evaluate.evaluate(self.data / "digits.csv", self.root / "bad", trees, depth, seed)
        original = (self.data / "digits.csv").read_text()
        rows = list(csv.reader(original.splitlines()))
        for column, value in [(0, "1"), (1, "17"), (1, "nan"), (65, "10")]:
            altered = [row.copy() for row in rows]
            altered[1][column] = value
            bad = self.root / "bad.csv"
            with bad.open("w", newline="") as stream:
                csv.writer(stream).writerows(altered)
            with self.subTest(column=column, value=value), self.assertRaises(ValueError):
                evaluate.load_data(bad)
        bad.write_text("x" * (1024 * 1024 + 1))
        with self.assertRaises(ValueError):
            evaluate.load_data(bad)

    def test_packaged_cli_uses_environment_parameters_and_rejects_oversized_defaults(self):
        self.assertEqual(os.geteuid(), 65532)
        exported = self.root / "cli-data"
        result = subprocess.run([sys.executable, "/app/export_data.py", "--output", str(exported)],
                                check=True, capture_output=True, text=True, timeout=30)
        self.assertEqual(json.loads(result.stdout)["rows"], 1797)
        output = self.root / "cli-output"
        environment = {**os.environ, "N_ESTIMATORS": "50", "MAX_DEPTH": "0", "SEED": "22"}
        command = [sys.executable, "/app/evaluate.py", "--data", str(exported / "digits.csv"), "--output", str(output)]
        result = subprocess.run(command, env=environment, check=True, capture_output=True, text=True, timeout=30)
        metrics = json.loads((output / "metrics.json").read_text())
        self.assertEqual((metrics["n_estimators"], metrics["max_depth"], metrics["seed"]), (50, 0, 22))
        self.assertEqual(json.loads(result.stdout)["event"], "trained")
        rejected = subprocess.run(command, env={**environment, "N_ESTIMATORS": "100000"},
                                  capture_output=True, text=True, timeout=30)
        self.assertNotEqual(rejected.returncode, 0)
        self.assertIn("unsupported demo parameters", rejected.stderr)


if __name__ == "__main__":
    unittest.main()
