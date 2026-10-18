"""Train one bounded CPU random-forest configuration on registered digits data."""

import argparse
import csv
import io
import json
import os
import time
from pathlib import Path

import numpy as np
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from threadpoolctl import threadpool_limits

from export_data import HEADER


def load_data(path):
    # Registered data is immutable, but a wrong local input must not expand an
    # example job into an unbounded parser allocation or a different experiment.
    with Path(path).open("rb") as stream:
        body = stream.read(1024 * 1024 + 1)
    if len(body) > 1024 * 1024:
        raise ValueError("demo CSV exceeds one MiB")
    try:
        rows = list(csv.reader(io.StringIO(body.decode("utf-8")), strict=True))
        if len(rows) != 1798 or rows[0] != HEADER:
            raise ValueError("invalid demo CSV shape")
        features, labels = [], []
        for index, row in enumerate(rows[1:]):
            if len(row) != 66:
                raise ValueError("invalid demo CSV columns")
            values = [int(value) for value in row]
            if (values[0] != index or not all(0 <= value <= 16 for value in values[1:65])
                    or not 0 <= values[65] <= 9):
                raise ValueError("invalid demo CSV values")
            features.append(values[1:65])
            labels.append(values[65])
        if set(labels) != set(range(10)):
            raise ValueError("missing demo classes")
    except (UnicodeError, csv.Error) as error:
        raise ValueError("invalid demo CSV encoding") from error
    return np.asarray(features, dtype=np.uint8), np.asarray(labels, dtype=np.uint8)


def evaluate(data, output, trees, depth, seed):
    # Keep the documented 27-point matrix finite for both CLI arguments and
    # environment defaults, preventing accidental oversized experiments.
    if trees not in (20, 50, 100) or depth not in (4, 8, 0) or seed not in (11, 22, 33):
        raise ValueError("unsupported demo parameters")
    features, labels = load_data(data)
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise ValueError("demo output directory must be empty")
    # A fixed stratified split makes model settings comparable. Vary only the
    # forest's bootstrap/feature seed, never the validation population per job.
    train_x, validation_x, train_y, validation_y, _, validation_ids = train_test_split(
        features, labels, np.arange(len(labels)), test_size=0.25,
        stratify=labels, random_state=2026,
    )
    model = RandomForestClassifier(n_estimators=trees, max_depth=depth or None, random_state=seed, n_jobs=1)
    with threadpool_limits(limits=1):
        started = time.perf_counter()
        model.fit(train_x, train_y)
        fit_seconds = time.perf_counter() - started
        started = time.perf_counter()
        predicted = model.predict(validation_x)
        predict_seconds = time.perf_counter() - started
    metrics = {
        "accuracy": float(accuracy_score(validation_y, predicted)),
        "fit_seconds": fit_seconds,
        "macro_f1": float(f1_score(validation_y, predicted, average="macro")),
        "max_depth": depth,
        "n_estimators": trees,
        "predict_seconds": predict_seconds,
        "seed": seed,
        "split_seed": 2026,
        "train_rows": len(train_y),
        "validation_rows": len(validation_y),
    }
    with (output / "predictions.csv").open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["row_id", "expected", "predicted"])
        for row in sorted(zip(validation_ids, validation_y, predicted)):
            writer.writerow([int(value) for value in row])
    with (output / "metrics.json").open("x", encoding="utf-8") as stream:
        json.dump(metrics, stream, sort_keys=True, indent=2, allow_nan=False)
        stream.write("\n")
    print(json.dumps({"event": "trained", **metrics}, sort_keys=True, allow_nan=False), flush=True)
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("/inputs/digits/digits.csv"))
    parser.add_argument("--output", type=Path, default=Path("/outputs"))
    parser.add_argument("--trees", type=int, default=os.environ.get("N_ESTIMATORS", "20"))
    parser.add_argument("--depth", type=int, default=os.environ.get("MAX_DEPTH", "8"))
    parser.add_argument("--seed", type=int, default=os.environ.get("SEED", "11"))
    arguments = parser.parse_args()
    evaluate(arguments.data, arguments.output, arguments.trees, arguments.depth, arguments.seed)
