"""Export the bundled digits subset with deterministic bytes and attribution."""

import argparse
import csv
import hashlib
import json
from pathlib import Path

import numpy as np
import sklearn
from sklearn.datasets import load_digits

HEADER = ["row_id", *[f"pixel_{index}" for index in range(64)], "label"]


def export(directory):
    directory = Path(directory)
    digits = load_digits()
    values, labels = digits.data, digits.target
    # Fail if the upstream bundled subset changes instead of silently publishing
    # a different experiment under the documented data contract.
    if (values.shape != (1797, 64) or labels.shape != (1797,)
            or not np.isfinite(values).all() or not np.equal(values, np.floor(values)).all()
            or not ((values >= 0) & (values <= 16)).all()
            or not np.isin(labels, np.arange(10)).all()):
        raise ValueError("unexpected bundled digits data")
    directory.mkdir(parents=True)
    csv_path = directory / "digits.csv"
    with csv_path.open("x", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(HEADER)
        for index, (pixels, label) in enumerate(zip(values, labels)):
            writer.writerow([index, *[int(value) for value in pixels], int(label)])
    source = {
        "authors": "E. Alpaydin and C. Kaynak",
        "changes": "Deterministic integer CSV with row IDs; the demo creates its own stratified split.",
        "csv_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest(),
        "dataset": "scikit-learn bundled test subset of UCI Optical Recognition of Handwritten Digits",
        "features": 64,
        "license": "CC BY 4.0",
        "license_url": "https://creativecommons.org/licenses/by/4.0/",
        "rows": 1797,
        "scikit_learn_version": sklearn.__version__,
        "source": "https://doi.org/10.24432/C50P49",
    }
    (directory / "source.json").write_text(json.dumps(source, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    return source


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    print(json.dumps(export(parser.parse_args().output), sort_keys=True))
