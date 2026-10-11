//go:build integration

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	pb "dispatch.local/dispatch/gen/dispatch/worker/v1"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/spec"
	"dispatch.local/dispatch/internal/store"
	"dispatch.local/dispatch/internal/workerapi"
	"github.com/aws/aws-sdk-go-v2/aws"
	awscredentials "github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type multipartDaemonService struct {
	*launchService
	grants map[uint32]int
}

func (s *multipartDaemonService) GrantUploadPart(ctx context.Context, r *pb.GrantUploadPartRequest) (*pb.UploadPart, error) {
	reply, err := s.WorkerServiceServer.GrantUploadPart(ctx, r)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.grants[r.Number]++
	if r.Number == 2 && s.grants[r.Number] == 1 {
		// Lose the capability after its checksum binding commits. Retrying must
		// retain that binding and skip the already acknowledged first part.
		return nil, status.Error(codes.Unavailable, "injected lost part capability")
	}
	return reply, nil
}

func TestIndependentLinuxWorkerPublishesMultipartOutput(t *testing.T) {
	f := newIndependentSweepDaemonFixture(t)
	// One strict worker is sufficient for transfer/replay evidence. Use the
	// second fixture VM; the first is only identified and runs no agent here.
	f.vms = f.vms[1:]
	f.job.Spec.Resources.ScratchMiB = 128
	f.job.Spec.Outputs = []spec.Output{{Name: "result", Path: "/outputs/result", Required: true, MaxBytes: 70 << 20}}
	f.job.Spec.Timeouts.FinalizationSeconds = 120
	f.job.Spec.Command = []string{"sh", "-c", `set -e; dd if=/dev/zero of=/outputs/result bs=1048576 count=65 2>/dev/null; printf '%s\n' "$DISPATCH_ATTEMPT_ID" >> /outputs/result; printf 'multipart complete\n'`}
	body, _, err := f.job.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(f.root, "job.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	var job store.JobRecord
	if err := json.Unmarshal(f.runCLI(t, "submit", path, "--idempotency-key", "multipart-daemon", "--json"), &job); err != nil || job.State != "QUEUED" {
		t.Fatal("large-output job was not submitted", err, job.State)
	}
	evidence := &publicationEvidence{}
	gate := &multipartDaemonService{launchService: &launchService{
		WorkerServiceServer: workerapi.NewService(f.pool, store.AcquisitionPolicy{}, f.objects),
		pool:                f.pool, t: t, mode: "agent", publication: evidence,
	}, grants: map[uint32]int{}}
	f.startWorkers(t, gate)
	until := time.Now().Add(90 * time.Second)
	var state, attempt string
	for {
		if err := f.pool.QueryRow(f.ctx, "SELECT state,COALESCE(accepted_attempt_id::text,'') FROM jobs WHERE id=$1", job.ID).Scan(&state, &attempt); err != nil {
			t.Fatal(err)
		}
		if state == "SUCCEEDED" {
			break
		}
		if state == "FAILED" || state == "CANCELLED" || time.Now().After(until) {
			var history []byte
			if err := f.pool.QueryRow(f.ctx, `SELECT COALESCE(jsonb_agg(jsonb_build_object('state',state,'reason',reason,'exitCode',exit_code,'container',container_id)),'[]') FROM attempts WHERE job_id=$1`, job.ID).Scan(&history); err != nil {
				t.Error(err)
			}
			t.Fatal("strict daemon did not publish large output", state, string(history))
		}
		select {
		case <-f.ctx.Done():
			t.Fatal("large-output fixture expired")
		case <-time.After(100 * time.Millisecond):
		}
	}
	// Acceptance precedes the injected lost reply. Wait for exact completion
	// replay before reading evidence shared with the live RPC handlers.
	for {
		gate.mu.Lock()
		replayed := evidence.completions == 2
		gate.mu.Unlock()
		if replayed {
			break
		}
		select {
		case <-f.ctx.Done():
			t.Fatal("committed completion was never replayed")
		case <-time.After(100 * time.Millisecond):
		}
	}
	gate.mu.Lock()
	if !gate.replayed || !gate.finalReplayed || !gate.running || evidence.creates != 3 || evidence.finalizes != 2 || evidence.completions != 2 || evidence.create.PartCount != 9 || evidence.create.PartSizeBytes != 8<<20 || len(evidence.finalize.Parts) != 9 {
		gate.mu.Unlock()
		t.Fatal("daemon missed multipart selection or exact lost-reply recovery")
	}
	for number := uint32(1); number <= 9; number++ {
		want := 1
		if number == 2 {
			want = 2
		}
		if gate.grants[number] != want {
			got := gate.grants[number]
			gate.mu.Unlock()
			t.Fatal("part replay repeated acknowledged work", number, got)
		}
	}
	if evidence.complete.GetReason() != pb.FailureReason_FAILURE_REASON_UNSPECIFIED || !evidence.complete.Stopped || len(evidence.complete.Outputs) != 1 {
		gate.mu.Unlock()
		t.Fatal("completion did not report stopped successful execution")
	}
	artifact := evidence.complete.Outputs[0].ArtifactId
	gate.mu.Unlock()
	var exact objectstore.Object
	var reservations, artifacts, uploads, completions, stored, parts int
	var quota, soft bool
	err = f.pool.QueryRow(f.ctx, `SELECT u.object_key,a.object_version,u.size_bytes,u.sha256,
		(SELECT count(*) FROM reservations WHERE attempt_id=$1 AND state='released'),
		(SELECT count(*) FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id WHERE u.attempt_id=$1 AND u.kind='OUTPUT'),
		(SELECT count(*) FROM artifact_uploads WHERE attempt_id=$1 AND kind='OUTPUT'),
		(SELECT count(*) FROM attempt_completions WHERE attempt_id=$1),
		(SELECT count(*) FROM artifact_multipart_completions WHERE upload_id=u.upload_id AND object_version=a.object_version),
		(SELECT count(*) FROM artifact_upload_parts WHERE upload_id=u.upload_id),
		w.capabilities ? 'scratch.quota', w.capabilities ? 'scratch.soft'
		FROM artifacts a JOIN artifact_uploads u ON u.upload_id=a.upload_id JOIN workers w ON w.id=u.worker_id
		WHERE a.id=$2 AND u.attempt_id=$1`, attempt, artifact).Scan(&exact.Key, &exact.Version, &exact.Size, &exact.SHA256, &reservations, &artifacts, &uploads, &completions, &stored, &parts, &quota, &soft)
	if err != nil || reservations != 1 || artifacts != 1 || uploads != 1 || completions != 1 || stored != 1 || parts != 9 || !quota || soft {
		t.Fatal("large result was not singular and accepted on strict Linux", err, reservations, artifacts, uploads, completions, stored, parts, quota, soft)
	}
	hash := sha256.New()
	zero := make([]byte, 1<<20)
	for range 65 {
		_, _ = hash.Write(zero)
	}
	_, _ = fmt.Fprintln(hash, attempt)
	if exact.Size != (65<<20)+int64(len(attempt)+1) || exact.SHA256 != hex.EncodeToString(hash.Sum(nil)) || f.objects.Verify(f.ctx, exact) != nil {
		t.Fatal("artifact did not contain the executed attempt's exact bytes")
	}
	admin := s3.New(s3.Options{BaseEndpoint: aws.String(os.Getenv("DISPATCH_TEST_S3_ENDPOINT")),
		Region: "us-east-1", UsePathStyle: true, Retryer: aws.NopRetryer{},
		Credentials: awscredentials.NewStaticCredentialsProvider(os.Getenv("DISPATCH_TEST_S3_ACCESS_KEY"), os.Getenv("DISPATCH_TEST_S3_SECRET_KEY"), ""),
		HTTPClient:  &http.Client{Timeout: 5 * time.Second}})
	versions, err := admin.ListObjectVersions(f.ctx, &s3.ListObjectVersionsInput{Bucket: aws.String("dispatch-test"), Prefix: aws.String(exact.Key), MaxKeys: aws.Int32(2)})
	if err != nil || aws.ToBool(versions.IsTruncated) || len(versions.DeleteMarkers) != 0 || len(versions.Versions) != 1 || aws.ToString(versions.Versions[0].Key) != exact.Key || aws.ToString(versions.Versions[0].VersionId) != exact.Version {
		t.Fatal("lost replies duplicated or substituted the backend object version", err)
	}
	destination := filepath.Join(f.root, "downloaded-result")
	var receipt client.DownloadReceipt
	if err := json.Unmarshal(f.runCLI(t, "artifacts", "download", job.ID, "result", "--output", destination, "--json"), &receipt); err != nil || receipt.ArtifactID != artifact || receipt.AttemptID != attempt || receipt.Version != exact.Version || receipt.SHA256 != exact.SHA256 || receipt.SizeBytes != exact.Size {
		t.Fatal("CLI lost accepted multipart evidence", err)
	}
	file, err := os.Open(destination)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	localHash := sha256.New()
	count, err := io.Copy(localHash, file)
	if err != nil || count != exact.Size || hex.EncodeToString(localHash.Sum(nil)) != exact.SHA256 {
		t.Fatal("CLI download did not preserve accepted bytes", err)
	}
	t.Logf("strict Linux daemon accepted %d bytes in %d parts; exact upload/part/finalization/completion retries and CLI retrieval verified", exact.Size, parts)
}
