//go:build integration

package main

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
)

func TestIndependentLinuxWorkersRunCPUMLSweep(t *testing.T) {
	f := newCPUMLEvaluationFixture(t)
	sweep := spec.Sweep{APIVersion: spec.APIVersion, Kind: "Sweep", Metadata: f.job.Metadata, Spec: spec.SweepSpec{
		JobTemplate: f.job, MaxConcurrent: 2,
		Matrix: map[string][]string{"N_ESTIMATORS": {"20", "50", "100"}, "MAX_DEPTH": {"4", "8", "0"}, "SEED": {"11", "22", "33"}},
	}}
	submitted, replay := f.submit(t, sweep), f.submit(t, sweep)
	if submitted.ID != replay.ID || len(submitted.ChildIDs) != 27 || !reflect.DeepEqual(submitted.ChildIDs, replay.ChildIDs) {
		t.Fatal("ML sweep replay changed its 27-child membership")
	}
	probe := &sweepAcquisitionProbe{WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects), pool: f.pool, id: submitted.ID}
	started := time.Now()
	f.startWorkers(t, probe)
	for {
		var page client.SweepPage
		if err := json.Unmarshal(f.runCLI(t, "sweep", "get", submitted.ID, "--limit", "7", "--json"), &page); err != nil {
			t.Fatal(err)
		}
		if page.Sweep.Progress.Failed > 0 || page.Sweep.Progress.Cancelled > 0 {
			t.Fatal("ML sweep child failed", page.Sweep.Progress)
		}
		if page.Sweep.State == "SUCCEEDED" {
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatal("ML sweep exceeded its fixture deadline")
		case <-time.After(200 * time.Millisecond):
		}
	}
	t.Logf("27 ML jobs completed in %.3f seconds from worker startup; observed peak active=%d", time.Since(started).Seconds(), probe.peak.Load())
	if probe.peak.Load() != 2 {
		t.Fatal("ML sweep did not exercise two concurrent attempts", probe.peak.Load())
	}
	body := f.runCLI(t, "sweep", "export", submitted.ID)
	var results client.SweepResults
	if err := json.Unmarshal(body, &results); err != nil || results.SweepID != submitted.ID || results.SpecHash != submitted.SpecHash || len(results.Children) != 27 {
		t.Fatal("ML JSON export lost sweep identity or membership", err)
	}
	var population string
	downloads := make(map[string][]client.DownloadReceipt)
	for index, child := range results.Children {
		parameters := map[string]string{"MAX_DEPTH": []string{"4", "8", "0"}[index/9], "N_ESTIMATORS": []string{"20", "50", "100"}[index/3%3], "SEED": []string{"11", "22", "33"}[index%3]}
		if child.Index != index || child.ID != submitted.ChildIDs[index] || child.State != "SUCCEEDED" || child.AcceptedAttemptID == nil || !reflect.DeepEqual(child.Parameters, parameters) || len(child.Metrics) != 10 ||
			child.Metrics["n_estimators"].String() != parameters["N_ESTIMATORS"] || child.Metrics["max_depth"].String() != parameters["MAX_DEPTH"] || child.Metrics["seed"].String() != parameters["SEED"] ||
			child.Metrics["split_seed"].String() != "2026" || child.Metrics["train_rows"].String() != "1347" || child.Metrics["validation_rows"].String() != "450" {
			t.Fatal("ML export lost parameters or accepted metrics", child)
		}
		var completed store.JobRecord
		if err := json.Unmarshal(f.runCLI(t, "jobs", "get", child.ID, "--json"), &completed); err != nil || completed.ID != child.ID || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID != *child.AcceptedAttemptID {
			t.Fatal("ML child lookup disagrees with sweep export", err)
		}
		evidence := verifyCPUMLEvaluationJob(t, f, completed)
		if !reflect.DeepEqual(evidence.Metrics, child.Metrics) || index > 0 && population != evidence.Population {
			t.Fatal("ML export/artifacts disagree or validation population changed", index)
		}
		population, downloads[child.ID] = evidence.Population, evidence.Downloads
	}
	csvBody := f.runCLI(t, "sweep", "export", submitted.ID, "--format", "csv")
	rows, err := csv.NewReader(bytes.NewReader(csvBody)).ReadAll()
	metrics := []string{"accuracy", "fit_seconds", "macro_f1", "max_depth", "n_estimators", "predict_seconds", "seed", "split_seed", "train_rows", "validation_rows"}
	header := []string{"index", "jobId", "state", "acceptedAttemptId", "parameters"}
	for _, metric := range metrics {
		header = append(header, "metric."+metric)
	}
	if err != nil || len(rows) != 28 || !reflect.DeepEqual(rows[0], header) {
		t.Fatal("ML CSV has incomplete membership or incorrect columns", err)
	}
	for index, row := range rows[1:] {
		child := results.Children[index]
		parameters, _ := json.Marshal(child.Parameters)
		expected := []string{strconv.Itoa(index), child.ID, child.State, *child.AcceptedAttemptID, string(parameters)}
		for _, metric := range metrics {
			expected = append(expected, child.Metrics[metric].String())
		}
		if !reflect.DeepEqual(row, expected) {
			t.Fatal("ML CSV disagrees with accepted JSON metrics", index)
		}
	}
	var attempts, workers, bindings, datasets, held int
	err = f.pool.QueryRow(f.ctx, `SELECT count(*),count(DISTINCT a.worker_id),count(i.dataset_id),count(DISTINCT i.dataset_id),count(*) FILTER(WHERE r.state<>'released')
		FROM attempts a JOIN jobs j ON j.id=a.job_id JOIN reservations r ON r.attempt_id=a.id JOIN job_inputs i ON i.job_id=j.id WHERE j.sweep_id=$1`, submitted.ID).Scan(&attempts, &workers, &bindings, &datasets, &held)
	if err != nil || attempts != 27 || workers != 2 || bindings != 27 || datasets != 1 || held != 0 {
		t.Fatal("ML sweep did not preserve execution/data/cleanup identity", attempts, workers, bindings, datasets, held, err)
	}
	// Persist only public experiment results in the wrapper's new private directory.
	// Never serialize credentials, signed URLs or worker key/configuration material.
	if directory := os.Getenv("DISPATCH_TEST_CPU_ML_EVIDENCE_DIR"); directory != "" {
		receipts, err := json.MarshalIndent(downloads, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		for name, data := range map[string][]byte{"sweep.json": body, "sweep.csv": csvBody, "downloads.json": receipts} {
			file, err := os.OpenFile(filepath.Join(directory, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				t.Fatal(err)
			}
			_, writeErr := file.Write(data)
			if err := file.Close(); err != nil || writeErr != nil {
				t.Fatal("cannot save ML evidence", err, writeErr)
			}
		}
	}
	t.Logf("ML sweep=%s; all 27 children have complete logs, verified outputs, recomputed metrics and matching JSON/CSV; two independent strict workers released all reservations", submitted.ID)
}
