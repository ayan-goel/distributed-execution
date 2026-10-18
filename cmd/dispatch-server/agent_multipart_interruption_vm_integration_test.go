//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/aws/aws-sdk-go-v2/aws"
	awscredentials "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestIndependentLinuxMultipartTransferRecoversAfterAgentDeath(t *testing.T) {
	front := newVMStorageFront(t)
	f := newIndependentSweepDaemonFixture(t)
	f.job.Spec.Resources.ScratchMiB = 128
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result", Required: true, MaxBytes: 70 << 20}}
	f.job.Spec.Timeouts.FinalizationSeconds = 120
	f.job.Spec.Retry.MaxAttempts, f.job.Spec.Retry.On = 2, []string{"WORKER_LOST"}
	f.job.Spec.Retry.InitialBackoffSeconds, f.job.Spec.Retry.MaxBackoffSeconds = 1, 1
	f.job.Spec.Command = []string{"sh", "-c", `set -e; dd if=/dev/zero of=/outputs/result bs=1048576 count=65 2>/dev/null; printf '%s\n' "$DISPATCH_ATTEMPT_ID" >> /outputs/result`}
	job := submitVMFixtureJob(t, f)
	type bodyEvidence struct {
		backend string
		count   int
		err     error
	}
	observed := make(chan bodyEvidence, 1)
	release := make(chan struct{})
	var unblock sync.Once
	releasePart := func() { unblock.Do(func() { close(release) }) }
	t.Cleanup(releasePart)
	var intercepted atomic.Bool
	front.before.Store(func(request *http.Request) error {
		if request.Method != http.MethodPut || request.URL.Query().Get("partNumber") != "2" || request.URL.Query().Get("uploadId") == "" || !intercepted.CompareAndSwap(false, true) {
			return nil
		}
		// Read real transfer bytes before holding the rest. The first part has
		// already been acknowledged; this incomplete second part never reaches S3.
		prefix := make([]byte, 64<<10)
		count, err := io.ReadFull(request.Body, prefix)
		for _, value := range prefix[:count] {
			if value != 0 {
				err = errors.New("unexpected multipart source bytes")
				break
			}
		}
		observed <- bodyEvidence{request.URL.Query().Get("uploadId"), count, err}
		select {
		case <-request.Context().Done():
		case <-release:
		}
		return errors.New("injected interrupted multipart body")
	})
	reaperCtx, stopReaper := context.WithCancel(f.ctx)
	reaperDone := make(chan struct{})
	go func() {
		defer close(reaperDone)
		runLeaseReaper(reaperCtx, f.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	}()
	t.Cleanup(func() { stopReaper(); <-reaperDone })
	daemons := f.startWorkers(t, workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects))
	ctx, cancel := context.WithTimeout(f.ctx, 100*time.Second)
	defer cancel()
	var transfer bodyEvidence
	select {
	case transfer = <-observed:
	case <-ctx.Done():
		t.Fatal("submitted multipart job never sent its second part")
	}
	if transfer.err != nil || transfer.count != 64<<10 {
		t.Fatal("interruption did not observe actual partial output transfer", transfer.count, transfer.err)
	}
	var old store.AttemptAuthority
	var upload, key, phase, container string
	err := f.pool.QueryRow(ctx, `SELECT a.job_id::text,a.id::text,a.generation,a.worker_id::text,a.session_id::text,
		u.upload_id::text,u.object_key,a.state,a.container_id FROM artifact_uploads u JOIN artifact_multipart_uploads m USING(upload_id)
		JOIN attempts a ON a.id=u.attempt_id WHERE m.backend_upload_id=$1 AND u.job_id=$2 AND u.part_count=9`, transfer.backend, job.ID).
		Scan(&old.JobID, &old.AttemptID, &old.Generation, &old.WorkerID, &old.SessionID, &upload, &key, &phase, &container)
	if err != nil || phase != "FINALIZING" || old.Generation != 1 {
		t.Fatal("interrupted body was not the first live multipart attempt", phase, err)
	}
	admin := s3.New(s3.Options{BaseEndpoint: aws.String(os.Getenv("DISPATCH_TEST_S3_ENDPOINT")), Region: "us-east-1", UsePathStyle: true,
		Retryer: aws.NopRetryer{}, Credentials: awscredentials.NewStaticCredentialsProvider(os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"), ""), HTTPClient: &http.Client{Timeout: 5 * time.Second}})
	parts, err := admin.ListParts(ctx, &s3.ListPartsInput{Bucket: aws.String("dispatch-test"), Key: aws.String(key), UploadId: aws.String(transfer.backend), MaxParts: aws.Int32(10)})
	if err != nil || aws.ToBool(parts.IsTruncated) || len(parts.Parts) != 1 || aws.ToInt32(parts.Parts[0].PartNumber) != 1 || aws.ToInt64(parts.Parts[0].Size) != 8<<20 || aws.ToString(parts.Parts[0].ETag) == "" {
		t.Fatal("interruption did not preserve exactly one real acknowledged storage part", err)
	}
	var victim sweepTestDaemon
	var victimVM sweepVM
	for index, daemon := range daemons {
		if daemon.workerID == old.WorkerID {
			victim, victimVM = daemon, f.vms[index]
		}
	}
	if victim.stop == nil || victim.inspect(container) != "false" {
		t.Fatal("multipart transfer did not follow a real completed container")
	}
	victim.stop()
	releasePart()
	var expiry, now time.Time
	if err := f.pool.QueryRow(ctx, "SELECT lease_expires_at,clock_timestamp() FROM attempts WHERE id=$1", old.AttemptID).Scan(&expiry, &now); err != nil || expiry.Sub(now) < 15*time.Second {
		t.Fatal("multipart interruption did not retain its natural lease", err)
	}
	var completed store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "wait", job.ID, "--timeout", "75s", "--poll-interval", "100ms", "--json"), &completed); err != nil || completed.State != "SUCCEEDED" || completed.AcceptedAttemptID == nil || *completed.AcceptedAttemptID == old.AttemptID {
		t.Fatal("interrupted multipart workload did not recover elsewhere", completed.State, err)
	}
	accepted := *completed.AcceptedAttemptID
	var valid bool
	if err := f.pool.QueryRow(ctx, `SELECT a.state='LOST' AND a.reason='WORKER_LOST' AND a.lease_expires_at=$3 AND a.finished_at>=$3
		AND n.state='SUCCEEDED' AND n.generation=2 AND n.worker_id<>a.worker_id AND r.state='quarantined' AND nr.state='released'
		AND w.capabilities ? 'scratch.quota' AND NOT w.capabilities ? 'scratch.soft'
		AND nw.capabilities ? 'scratch.quota' AND NOT nw.capabilities ? 'scratch.soft'
		AND (SELECT count(*) FROM attempts WHERE job_id=a.job_id)=2
		AND NOT EXISTS(SELECT 1 FROM attempt_completions WHERE attempt_id=a.id)
		AND NOT EXISTS(SELECT 1 FROM artifacts ar JOIN artifact_uploads u USING(upload_id) WHERE u.attempt_id=a.id AND u.kind='OUTPUT')
		AND NOT EXISTS(SELECT 1 FROM artifact_multipart_completions WHERE upload_id=$4)
		AND (SELECT count(*) FROM attempt_completions WHERE attempt_id=n.id)=1
		AND (SELECT count(*) FROM artifact_upload_parts p JOIN artifact_uploads u USING(upload_id) WHERE u.attempt_id=n.id AND u.kind='OUTPUT')=9
		FROM attempts a JOIN attempts n ON n.id=$2 JOIN reservations r ON r.attempt_id=a.id JOIN reservations nr ON nr.attempt_id=n.id
		JOIN workers w ON w.id=a.worker_id JOIN workers nw ON nw.id=n.worker_id WHERE a.id=$1`, old.AttemptID, accepted, expiry, upload).Scan(&valid); err != nil || !valid {
		t.Fatal("interrupted multipart attempt fabricated publication or bypassed natural fencing", valid, err)
	}
	first := downloadMultipartVMResult(t, f, job.ID, accepted, "replacement-before-return")
	var before []byte
	if err := f.pool.QueryRow(ctx, "SELECT accepted_manifest FROM jobs WHERE id=$1", job.ID).Scan(&before); err != nil {
		t.Fatal("cannot snapshot canonical multipart result", err)
	}
	returned := victim.restart()
	for {
		if err := f.pool.QueryRow(ctx, `SELECT r.state='released' AND w.current_session_id<>$2 AND w.state='READY'
			FROM reservations r JOIN workers w ON w.id=r.worker_id WHERE r.attempt_id=$1`, old.AttemptID, old.SessionID).Scan(&valid); err != nil {
			t.Fatal(err)
		}
		if valid {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("interrupted worker did not reconcile its real journal/workspace", returned.logs())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := victimVM.command(ctx, "cleanup-status "+returned.vmRoot+" "+old.AttemptID).Run(); err != nil {
		t.Fatal("returned multipart worker retained old execution state", err)
	}
	for index, daemon := range daemons {
		if daemon.workerID == old.WorkerID {
			continue
		}
		for f.vms[index].command(ctx, "cleanup-status "+daemon.vmRoot+" "+accepted).Run() != nil {
			select {
			case <-ctx.Done():
				t.Fatal("replacement multipart job retained execution state")
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	var after []byte
	if err := f.pool.QueryRow(ctx, `SELECT accepted_manifest,
		(SELECT count(*) FROM attempts WHERE job_id=j.id)=2 AND (SELECT count(*) FROM attempt_completions WHERE job_id=j.id)=1
		AND NOT EXISTS(SELECT 1 FROM artifacts ar JOIN artifact_uploads u USING(upload_id) WHERE u.attempt_id=$3 AND u.kind='OUTPUT')
		FROM jobs j WHERE id=$1 AND accepted_attempt_id=$2`, job.ID, accepted, old.AttemptID).Scan(&after, &valid); err != nil || !valid || string(before) != string(after) {
		t.Fatal("old multipart worker return changed the canonical manifest", err)
	}
	second := downloadMultipartVMResult(t, f, job.ID, accepted, "replacement-after-return")
	if first.ArtifactID != second.ArtifactID || first.Version != second.Version || first.SHA256 != second.SHA256 || first.SizeBytes != second.SizeBytes {
		t.Fatal("old multipart worker return changed exact accepted artifact identity")
	}
	t.Logf("killed strict agent after part 1 reached S3 and %d bytes of part 2 arrived; natural loss, independent nine-part replacement and old-worker cleanup preserve %d accepted bytes", transfer.count, first.SizeBytes)
}

func downloadMultipartVMResult(t *testing.T, f *sweepDaemonFixture, job, attempt, name string) client.DownloadReceipt {
	t.Helper()
	expected := sha256.New()
	zero := make([]byte, 1<<20)
	for range 65 {
		_, _ = expected.Write(zero)
	}
	_, _ = fmt.Fprintln(expected, attempt)
	destination := filepath.Join(f.root, name)
	var receipt client.DownloadReceipt
	if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", job, "result", "--output", destination, "--json"), &receipt); err != nil || receipt.AttemptID != attempt || receipt.Version == "" || receipt.Version == "null" || receipt.SHA256 != hex.EncodeToString(expected.Sum(nil)) || receipt.SizeBytes != 65<<20+int64(len(attempt)+1) {
		t.Fatal("multipart download receipt does not bind the executed attempt's full bytes", err)
	}
	file, err := os.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	actual := sha256.New()
	count, err := io.Copy(actual, file)
	if err != nil || count != receipt.SizeBytes || hex.EncodeToString(actual.Sum(nil)) != receipt.SHA256 {
		t.Fatal("multipart CLI retrieval lost exact source bytes", err)
	}
	return receipt
}
