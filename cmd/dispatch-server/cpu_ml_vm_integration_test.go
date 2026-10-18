//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/admission"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

func publishCPUMLEvaluationImage(t *testing.T, registry string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	archive := filepath.Join(t.TempDir(), "model.tar")
	// Publication runs on the host so its loopback registry origin is reachable
	// on Docker Desktop. Only this bounded example image is exported and uploaded.
	if output, err := exec.CommandContext(ctx, "docker", "image", "save", "--output", archive, "dispatch-cpu-ml:dev").CombinedOutput(); err != nil {
		t.Fatal("cannot export model image", err, string(output))
	}
	image, err := tarball.ImageFromPath(archive, nil)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := name.NewTag(registry + "/dispatch-cpu-ml:fixture")
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(ref, image, remote.WithContext(ctx)); err != nil {
		t.Fatal("cannot publish model to owned loopback registry", err)
	}
	pinned, err := (admission.RegistryResolver{Allowed: []string{registry}, AllowLoopbackHTTP: true}).Resolve(ctx, ref.Name())
	if err != nil {
		t.Fatal("cannot pin approved model image", err)
	}
	return pinned
}

func newCPUMLEvaluationFixture(t *testing.T) *sweepDaemonFixture {
	t.Helper()
	registry := os.Getenv("DISPATCH_TEST_CPU_ML_REGISTRY")
	if registry == "" {
		t.Skip("requires scripts/test-cpu-ml-linux.sh")
	}
	if !strings.HasPrefix(registry, "127.0.0.1:") {
		t.Fatal("ML fixture requires its pinned loopback registry image")
	}
	image := publishCPUMLEvaluationImage(t, registry)
	f := newIndependentSweepDaemonFixtureWithResolver(t, admission.RegistryResolver{Allowed: []string{registry}, AllowLoopbackHTTP: true})
	f.forwards = []string{registry}
	f.job.Metadata.Name = "digits-random-forest"
	f.job.Metadata.Labels = map[string]string{"experiment": "cpu-ml"}
	f.job.Spec.Image = image
	f.job.Spec.Command, f.job.Spec.Args = []string{"python", "/app/evaluate.py"}, nil
	f.job.Spec.Env = map[string]string{"N_ESTIMATORS": "20", "MAX_DEPTH": "8", "SEED": "11"}
	f.job.Spec.Resources = spec.Resources{CPUMillis: 1000, MemoryMiB: 512, ScratchMiB: 64}
	f.job.Spec.Timeouts.StartupSeconds = 120
	f.job.Spec.Timeouts.ExecutionSeconds = 30
	f.job.Spec.Timeouts.FinalizationSeconds = 30
	f.job.Spec.Outputs = []spec.Output{
		{Name: "metrics", Path: "/outputs/metrics.json", Required: true, MaxBytes: 8192},
		{Name: "predictions", Path: "/outputs/predictions.csv", Required: true, MaxBytes: 32768},
	}
	// Export only public dataset files through a host-owned mount. The enrolled
	// worker later receives their immutable registered archive, never this mount.
	exportRoot := filepath.Join(f.root, "export")
	if err := os.Mkdir(exportRoot, 0700); err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(f.ctx, "docker", "run", "--rm", "--network", "none", "--read-only", "--memory", "512m", "--memory-swap", "512m", "--cpus", "1", "--pids-limit", "128", "--cap-drop", "ALL", "--security-opt", "no-new-privileges", "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"--mount", "type=bind,src="+exportRoot+",dst=/export", "--entrypoint", "python", "dispatch-cpu-ml:dev", "/app/export_data.py", "--output", "/export/digits")
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatal("cannot export ML data", err, string(output))
	}
	f.runCLI(t, "dataset", "upload", filepath.Join(exportRoot, "digits"), "--name", "ml-digits", "--json")
	var datasetID, archiveSHA, version string
	if err := f.pool.QueryRow(f.ctx, `SELECT d.id::text,u.sha256,d.object_version FROM datasets d JOIN dataset_uploads u ON u.id=d.upload_id WHERE d.name='ml-digits'`).Scan(&datasetID, &archiveSHA, &version); err != nil {
		t.Fatal("registered data identity is missing", err)
	}
	var source struct {
		CSV string `json:"csv_sha256"`
	}
	sourceJSON, err := os.ReadFile(filepath.Join(exportRoot, "digits", "source.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(sourceJSON, &source); err != nil {
		t.Fatal(err)
	}
	t.Logf("ML image=%s dataset=%s archiveSHA256=%s objectVersion=%q csvSHA256=%s", image, datasetID, archiveSHA, version, source.CSV)
	f.job.Spec.Inputs = []spec.Input{{Dataset: "ml-digits", MountPath: "/inputs/digits"}}
	return f
}

func TestIndependentLinuxWorkerRunsCPUMLEvaluation(t *testing.T) {
	f := newCPUMLEvaluationFixture(t)
	f.vms = f.vms[:1]
	body, _, err := f.job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.root, "job.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var submitted store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "submit", path, "--idempotency-key", "cpu-ml-single", "--json"), &submitted); err != nil || submitted.State != "QUEUED" {
		t.Fatal("ML job did not enter the actual queue", err, submitted.State)
	}
	f.startWorkers(t, workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects))
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", submitted.ID, "--timeout", "180s", "--poll-interval", "250ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("strict Linux ML job did not complete", err, completed.State)
	}
	verifyCPUMLEvaluationJob(t, f, completed)
}

type cpuMLEvaluationEvidence struct {
	Metrics    map[string]json.Number
	Population string
	Downloads  []client.DownloadReceipt
}

func verifyCPUMLEvaluationJob(t *testing.T, f *sweepDaemonFixture, completed store.JobRecord) cpuMLEvaluationEvidence {
	t.Helper()
	if completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil {
		t.Fatal("ML result has no accepted successful attempt")
	}
	var manifest struct {
		Spec         spec.Job               `json:"spec"`
		LogsComplete bool                   `json:"logsComplete"`
		Metrics      map[string]json.Number `json:"metrics"`
	}
	if err := json.Unmarshal(completed.AcceptedManifest, &manifest); err != nil || !manifest.LogsComplete || manifest.Spec.Spec.Image != f.job.Spec.Image || manifest.Metrics["validation_rows"].String() != "450" {
		t.Fatal("accepted manifest lost image, metrics or complete logs", err)
	}
	logs := f.runCLI(t, "logs", completed.ID)
	if !bytes.Contains(logs, []byte("trained")) || !bytes.Contains(logs, []byte("accuracy")) {
		t.Fatal("CLI logs did not contain the actual training event")
	}
	outputs := make(map[string][]byte)
	evidence := cpuMLEvaluationEvidence{}
	for _, name := range []string{"metrics", "predictions"} {
		destination := filepath.Join(f.root, "downloaded-"+completed.ID+"-"+name)
		var receipt client.DownloadReceipt
		if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", completed.ID, name, "--output", destination, "--json"), &receipt); err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(destination)
		if err != nil {
			t.Fatal(err)
		}
		hash := sha256.Sum256(data)
		if receipt.AttemptID != *completed.AcceptedAttemptID || receipt.SizeBytes != int64(len(data)) || receipt.SHA256 != hex.EncodeToString(hash[:]) || receipt.Version == "" || receipt.Version == "null" {
			t.Fatal("download did not pin accepted immutable bytes")
		}
		outputs[name] = data
		t.Logf("verified output name=%s attempt=%s bytes=%d sha256=%s version=%q", name, receipt.AttemptID, receipt.SizeBytes, receipt.SHA256, receipt.Version)
		receipt.Path = ""
		evidence.Downloads = append(evidence.Downloads, receipt)
	}
	var metrics map[string]json.Number
	if err := json.Unmarshal(outputs["metrics"], &metrics); err != nil {
		t.Fatal(err)
	}
	t.Log("downloaded model metrics:", string(outputs["metrics"]))
	if len(metrics) != 10 || len(manifest.Metrics) != len(metrics) {
		t.Fatal("ML metrics have missing or extra values")
	}
	for key, value := range metrics {
		if manifest.Metrics[key] != value {
			t.Fatal("accepted and downloaded metrics differ", key)
		}
	}
	for metric, parameter := range map[string]string{"n_estimators": "N_ESTIMATORS", "max_depth": "MAX_DEPTH", "seed": "SEED"} {
		if metrics[metric].String() != manifest.Spec.Spec.Env[parameter] {
			t.Fatal("trained parameters disagree with accepted job", metric)
		}
	}
	rows, err := csv.NewReader(bytes.NewReader(outputs["predictions"])).ReadAll()
	if err != nil || len(rows) != 451 || strings.Join(rows[0], ",") != "row_id,expected,predicted" {
		t.Fatal("invalid downloaded predictions", err)
	}
	correct, previous := 0, -1
	var trueCount, predictedCount, truePositive [10]int
	var population strings.Builder
	for _, row := range rows[1:] {
		if len(row) != 3 {
			t.Fatal("invalid prediction row")
		}
		id, err := strconv.Atoi(row[0])
		if err != nil || id <= previous || id >= 1797 {
			t.Fatal("unstable prediction row IDs")
		}
		previous = id
		expected, expectedErr := strconv.Atoi(row[1])
		predicted, predictedErr := strconv.Atoi(row[2])
		if expectedErr != nil || predictedErr != nil || expected < 0 || expected > 9 || predicted < 0 || predicted > 9 {
			t.Fatal("invalid prediction class")
		}
		fmt.Fprintf(&population, "%d,%d\n", id, expected)
		trueCount[expected]++
		predictedCount[predicted]++
		if expected == predicted {
			correct++
			truePositive[expected]++
		}
	}
	var macroF1 float64
	for label := range trueCount {
		if trueCount[label] == 0 {
			t.Fatal("validation population lost a class")
		}
		macroF1 += 2 * float64(truePositive[label]) / float64(trueCount[label]+predictedCount[label]) / 10
	}
	// Allow decimal floating-point roundoff only, far below one changed prediction
	// (1/450 accuracy). Recompute both quality metrics from verified source bytes.
	for name, want := range map[string]float64{"accuracy": float64(correct) / 450, "macro_f1": macroF1} {
		got, err := metrics[name].Float64()
		if err != nil || math.IsNaN(got) || math.IsInf(got, 0) || math.Abs(got-want) > 1e-12 {
			t.Fatal("model metric disagrees with predictions", name, got, want, err)
		}
	}
	if metrics["n_estimators"] == "20" && metrics["max_depth"] == "8" && metrics["seed"] == "11" && correct != 427 {
		t.Fatal("pinned model changed validation predictions", correct)
	}
	until := time.Now().Add(15 * time.Second)
	for {
		var quota, soft bool
		var released, bindings int
		err := f.pool.QueryRow(f.ctx, `SELECT w.capabilities ? 'scratch.quota',w.capabilities ? 'scratch.soft',
			(SELECT count(*) FROM reservations WHERE attempt_id=$1 AND state='released'),
			(SELECT count(*) FROM job_inputs i JOIN datasets d ON d.id=i.dataset_id WHERE i.job_id=$2 AND d.name='ml-digits')
			FROM attempts a JOIN workers w ON w.id=a.worker_id WHERE a.id=$1`, *completed.AcceptedAttemptID, completed.ID).Scan(&quota, &soft, &released, &bindings)
		if err != nil {
			t.Fatal(err)
		}
		if quota && !soft && released == 1 && bindings == 1 {
			break
		}
		if time.Now().After(until) {
			t.Fatal("strict quota, data binding or physical cleanup evidence missing", quota, soft, released, bindings)
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Logf("strict Linux CPU ML job=%s attempt=%s accuracy=%d/450; CLI data/submission/wait/logs/exact-output checks passed", completed.ID, *completed.AcceptedAttemptID, correct)
	evidence.Metrics, evidence.Population = metrics, population.String()
	return evidence
}
