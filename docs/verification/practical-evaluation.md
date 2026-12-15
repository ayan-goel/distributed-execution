# CPU ML evaluation

Status: R07 complete. All 27 CPU ML jobs ran on two independent strict Linux
workers, with matching JSON/CSV exports, complete logs and 54 verified downloads.
This follows the user's choice of a small CPU machine-learning sweep. Broader
deployment and performance gates remain in the [release checklist](release-checklist.md).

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

The first local gate is implemented in [examples/cpu-ml](../../examples/cpu-ml).
Run it with Docker:

```sh
sh scripts/test-cpu-ml.sh
```

The image pins Python 3.12.15 by base digest and installs seven exactly versioned
packages through [wheel hashes](../../examples/cpu-ml/requirements.lock), verified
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

### Strict Linux single-job gate

Run against the two independent fixtures described in [independent workers](independent-workers.md):

```sh
sh scripts/test-cpu-ml-linux.sh "$PWD/.local/linux-worker/target/debug/dispatch-worker"
```

The wrapper publishes only the local example image to an owned loopback registry,
then removes that registry. Admission resolves its actual digest; SSH forwards
preserve loopback registry/storage origins on the VM. No per-job SSH is required.
The regular CLI uploads the data, submits and waits for the job, reads logs, and
downloads both accepted outputs. The fixture checks their exact version, size,
SHA-256 and accepted attempt, numerical metric agreement, all prediction rows,
strict scratch capabilities and released reservation. Existing independent-VM
multipart/replay verification also passed with the shared fixture changes.

Observed on 2026-10-17: Linux 6.12.111+deb13-cloud-arm64, Docker 26.1.5+dfsg1,
one active worker in a two-vCPU/one-GiB VM, job limits one CPU/512 MiB memory/
64 MiB strict scratch, deadlines 120/30/30 seconds, one attempt. The final race
test passed in 8.18 seconds (fixture duration, not model latency). Evidence:

| Identity or result | Recorded value |
| --- | --- |
| Image manifest SHA-256 | `57368af76e54a59dba6b7473cb59be270fafbb079df40fbe0d13d231fe81d452` |
| Registered archive SHA-256 | `0b807788d7ad141ad8658e774a7dc63fc74d0b3efa4393ce4cb3960b62666afc` |
| Source CSV SHA-256 | `fe96f500cc3811390ae2b79905ee29cd855e304238d309a77ad533842ec6294c` |
| Job / accepted attempt | `716b36a7-5598-4000-ad70-d1f22296f53e` / `5092740a-47a7-4b15-8593-a94f21fa6e9f` |
| Model / split | 20 trees, depth 8, seed 11; split seed 2026; 1,347 train / 450 validation |
| Accuracy / macro F1 | 427/450 (94.89%) / 0.9486093961327631 |
| Fit / prediction seconds | 0.023648100999935195 / 0.0009468809998907091 |
| Prediction bytes / SHA-256 | 3,794 / `7cffb68cfacfb6db02c8fdf4da50b110300dc9093f9688e0170dae2cd3650b2d` |

These ephemeral fixture identities document the observed run; a new invocation
creates new job/object identities. Its complete log is retained locally at
`.local/verification/cpu-ml-linux-job-final.log`. Timing is one observation,
not a performance target measurement.

### Full matrix and export gate

The same wrapper now runs the single job and all 27 configurations on both
independent Linux VMs. The first full run completed 27 jobs in 82.200 seconds
from worker startup (87.04-second fixture), reached two active attempts, used
exactly one attempt per child and one registered dataset across both workers,
and released all 27 reservations. Same-key submission replay preserved membership.
JSON and CSV exports agreed on every child ID, accepted attempt, matrix parameter
and all ten numeric metrics. Sweep ID: `62530830-5588-44da-951f-ece5e647cc75`.
The single-job regression also passed. Evidence is retained locally in
`.local/verification/cpu-ml-sweep-exports.log` and the wrapper's newly created
private evidence directory printed in that log. Only public experiment exports
are persisted; credentials and signed URLs are excluded.

### Completed practical evaluation

The final race-enabled gate passed in 89.11 seconds, including all per-child
checks; completion was observed 82.192 seconds after worker startup. Sweep
`285c5e38-029b-4d48-bd7c-fa2f782c626b` used the same image/archive/CSV hashes above,
dataset `9909c0c8-afc7-4dff-9893-e56ad6d6d417`, and immutable data version
`67207f6870426782002e4e4ee8156c80`. Configuration and Linux/Docker versions match
the single-job gate; both independent two-vCPU/one-GiB VMs ran one slot each.

Every child had one accepted successful attempt, complete CLI training logs and
both outputs downloaded through the CLI. All 54 receipts matched the accepted
attempt, immutable object version, byte length and SHA-256. Downloaded metrics
matched the manifest and both exports. Recomputed accuracy and macro F1 from all
450 prediction rows matched within `1e-12` floating-point roundoff; every child
used identical validation row IDs/labels and its requested model parameters.
Both workers reported enforced scratch quotas and all reservations released.

| Maximum depth | Configurations | Minimum / mean / maximum accuracy |
| --- | --- | --- |
| 4 | 9 | 86.44% / 88.79% / 90.67% |
| 8 | 9 | 94.89% / 96.12% / 97.33% |
| Unlimited | 9 | 94.67% / 96.77% / 97.78% |

The best accuracy was 440/450 (97.78%), achieved by 50 and 100 trees with unlimited
depth and seed 11. These are illustrative results on the fixed demo split, not
an independent benchmark or research claim. Raw [accepted CSV](../../examples/cpu-ml/results/sweep.csv)
and [54 download receipts](../../examples/cpu-ml/results/downloads.json) are checked in.
Receipt paths are blank; ephemeral fixture object versions are evidence of checks
performed before teardown, not persistent download links. The complete local log
is `.local/verification/cpu-ml-sweep-artifacts-green.log`.

Each job emits bounded `metrics.json` scalars for classification quality,
training/prediction time, row counts, and model parameters, plus a predictions
CSV with source row IDs and expected/predicted labels. Use read-only inputs,
disabled job networking, one CPU, explicit memory/scratch ceilings, and bounded
startup/execution/finalization deadlines, with ceilings established by the
single-job gate before expanding the sweep.

Record image/data identities, hardware/architecture, worker configuration,
dependency versions, commands, accepted attempt IDs, log completeness and output
receipts. Observe actual host CPU/memory separately from reservations using the
[worker endpoint](../guides/worker-metrics.md). Use existing isolated VM/registry/storage
fixtures; do not present two agents sharing one Docker daemon as two machines.

This real execution evidence closes R07. It does not close dedicated-host fault
coverage in R05, the full performance measurements in R08, or the independent
second-user tutorial gate in R10. The later `make demo` task can reuse the
verified workload and instructions.
