# CPU ML evaluation plan

Status: workload selected; implementation and execution pending. This is R07 in
the [release checklist](release-checklist.md), following the user's choice of a
small CPU machine-learning sweep. No model scores or deployment results have
been measured yet.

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

1. Build the pinned CPU image and deterministic data exporter. Verify one model
   in a container with networking disabled, finite bounded metrics, and stable
   predictions for repeated runs with the same seed.
2. Register the data, then submit one job through the actual CLI/server to an
   enrolled strict Linux worker. Verify final metrics, complete logs, and exact
   downloaded predictions before expanding the workload.
3. Submit the 27-child matrix. Export accepted metrics as JSON and CSV; verify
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
