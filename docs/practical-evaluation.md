# CPU ML evaluation plan

Status: local image/data/model fixture verified; Dispatch submission and the full
sweep remain pending. This is R07 in the [release checklist](release-checklist.md),
following the user's choice of a small CPU machine-learning sweep. Container
checks below are separate from end-to-end workload/deployment evidence.

## Workload

Train a random forest to classify handwritten digits. Use scikit-learn's bundled
digits subset: 1,797 images, 64 integer features per image, and ten classes. Export
the data once as deterministic CSV and upload it through Dispatch's dataset CLI.
Jobs must read the registered immutable input rather than fetch data themselves.
The [dataset documentation](https://scikit-learn.org/stable/modules/generated/sklearn.datasets.load_digits.html)
identifies this as the original UCI dataset's test subset; this demo will create
its own fixed stratified training/validation split within that subset. It will
not report a score against the original UCI benchmark split.

Use one fixed data split for every child and vary model configuration:

| Parameter | Values |
| --- | --- |
| Number of trees | 20, 50, 100 |
| Maximum depth | 4, 8, unlimited |
| Model seed | 11, 22, 33 |

This makes 27 jobs. Set `n_jobs=1` and cap native thread pools so one model does
not consume other jobs' CPU reservations. Fixed seeds control bootstrap/feature
sampling as described by [RandomForestClassifier](https://scikit-learn.org/stable/modules/generated/sklearn.ensemble.RandomForestClassifier.html).
Pin the actual image digest, Python/library versions and package hashes before
running. Compare predictions under the same pinned environment; elapsed time is
an observation, not a deterministic result.

The dataset notice must credit E. Alpaydin and C. Kaynak, link
[UCI's dataset record and CC BY 4.0 license](https://archive.ics.uci.edu/dataset/80/optical+recognition+of+handwritten+digits),
and describe CSV export and the new split. The package/image lock and exported
data digest must identify the exact bundled subset used.

## Delivery and evidence

The first local gate is implemented in [examples/cpu-ml](../examples/cpu-ml).
Run it with Docker:

```sh
sh scripts/test-cpu-ml.sh
```

The image pins Python 3.12.15 by base digest and installs seven exactly versioned
packages through [wheel hashes](../examples/cpu-ml/requirements.lock), verified
against version-specific PyPI metadata. Core packages are scikit-learn 1.9.1,
NumPy 2.5.4 and SciPy 1.18.1. Hashes cover CPython 3.12 Linux amd64/arm64 wheels;
current runtime evidence is arm64 only. No new Go/Rust dependencies were added.

`export_data.py --output NEW_DIRECTORY` produces deterministic `digits.csv` and
`source.json` with attribution, transformation notes and CSV SHA-256. It refuses
existing directories. The evaluator reads at most one MiB, validates the fixed
shape/value ranges, and accepts the documented matrix only. Its CLI defaults to
`/inputs/digits/digits.csv` and `/outputs`; `N_ESTIMATORS`, `MAX_DEPTH` and `SEED`
select parameters. A depth of `0` means unlimited. Outputs contain finite numeric
metrics and predictions ordered by source row ID; existing output files are
never overwritten. Native pools and the forest run with one thread.

Four tests passed as UID 65532 with networking disabled, a read-only root, dropped
capabilities/no-new-privileges, one CPU, 512 MiB memory with no extra swap,
128 PIDs and a 64 MiB temporary filesystem. They cover deterministic export and
attribution, invalid/oversized inputs and parameters, actual export/evaluation
CLIs, and repeated model predictions. The 20-tree/depth-8/seed-11 check achieved
427 correct predictions out of 450 (94.89%) on this new split; the two prediction
CSVs matched byte for byte. Fit/prediction times varied and remain observations.
This is a local fixture result, not the completed distributed evaluation.

Remaining delivery order:

1. Register the data, then submit one job through the actual CLI/server to an
   enrolled strict Linux worker. Verify final metrics, complete logs, and exact
   downloaded predictions before expanding the workload.
2. Submit the 27-child matrix. Export accepted metrics as JSON and CSV; verify
   membership, parameter values and correspondence with accepted artifacts.
   Download predictions through the CLI and check their recorded length/hash.

Each job will emit bounded `metrics.json` scalars for classification quality,
training/prediction time, row counts, and model parameters, plus a predictions
CSV with source row IDs and expected/predicted labels. Use read-only inputs,
disabled job networking, one CPU, explicit memory/scratch ceilings, and bounded
startup/execution/finalization deadlines. Size the resource ceilings during the
single-job gate before committing the final sweep template.

Record image/data identities, hardware/architecture, worker configuration,
dependency versions, commands, accepted attempt IDs, log completeness and output
receipts. Observe actual host CPU/memory separately from reservations using the
[worker endpoint](worker-metrics.md). Use existing isolated VM/registry/storage
fixtures; do not present two agents sharing one Docker daemon as two machines.

R07 requires this real execution evidence. It does not close dedicated-host fault
coverage in R05, the full performance measurements in R08, or the independent
second-user tutorial gate in R10. The later `make demo` task can reuse the
verified workload and instructions.
