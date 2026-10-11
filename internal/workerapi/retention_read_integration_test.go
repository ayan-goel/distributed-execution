//go:build integration

package workerapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dispatch.local/dispatch/internal/api"
	"dispatch.local/dispatch/internal/client"
	"dispatch.local/dispatch/internal/objectstore"
	"dispatch.local/dispatch/internal/store"
)

func TestExpiredArtifactDownloadsRejectBeforeAndDuringSigning(t *testing.T) {
	for _, during := range []bool{false, true} {
		name := "before-signing"
		if during {
			name = "during-signing"
		}
		t.Run(name, func(t *testing.T) {
			pool, worker, completion, _ := completionRPCFixture(t)
			ctx := context.Background()
			if _, err := worker.CompleteAttempt(ctx, completion); err != nil {
				t.Fatal(err)
			}
			var project string
			if err := pool.QueryRow(ctx, "SELECT project_id::text FROM jobs").Scan(&project); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, "UPDATE attempts SET finished_at=clock_timestamp()-interval '31 days'"); err != nil {
				t.Fatal(err)
			}
			expire := func() {
				t.Helper()
				tombstones, err := store.TombstoneExpiredArtifacts(ctx, pool, project, 10)
				if err != nil || len(tombstones) != 1 {
					t.Fatal("fixture did not commit expiration", tombstones, err)
				}
			}
			if !during {
				expire()
			}
			token, _, err := store.IssueToken(ctx, pool, "research", store.RoleRead)
			if err != nil {
				t.Fatal(err)
			}
			signed := 0
			h := api.New(pool, nil, downloadSignerFunc(func(ctx context.Context, o objectstore.Object, ttl time.Duration) (objectstore.Grant, error) {
				signed++
				if during && signed == 1 {
					expire()
				}
				return objectstore.Grant{URL: "https://storage.example.org/private-capability", Method: "GET", ExpiresAt: time.Now().Add(ttl)}, nil
			}))
			request := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+completion.Authority.JobId+"/artifacts", nil)
			request.Header.Set("Authorization", "Bearer "+token)
			response := httptest.NewRecorder()
			h.ServeHTTP(response, request)
			var body struct {
				Error api.APIError `json:"error"`
			}
			wantSigned := 0
			if during {
				wantSigned = 1
			}
			if response.Code != http.StatusGone || json.Unmarshal(response.Body.Bytes(), &body) != nil || body.Error.Code != "ARTIFACT_EXPIRED" || body.Error.Retryable || signed != wantSigned || strings.Contains(response.Body.String(), "private-capability") {
				t.Fatal("expired result exposed a grant or ambiguous failure", response.Code, response.Body.String(), signed)
			}
			withoutStorage := httptest.NewRecorder()
			api.New(pool, nil, nil).ServeHTTP(withoutStorage, request.Clone(ctx))
			if withoutStorage.Code != http.StatusGone {
				t.Fatal("storage configuration masked expiration", withoutStorage.Code, withoutStorage.Body.String())
			}
			server := httptest.NewServer(h)
			defer server.Close()
			c, err := client.New(server.URL, token, true, nil)
			if err != nil {
				t.Fatal(err)
			}
			destination := filepath.Join(t.TempDir(), "expired-result")
			_, err = c.DownloadArtifact(ctx, completion.Authority.JobId, "result", destination)
			var apiErr *client.APIError
			if !errors.As(err, &apiErr) || apiErr.Status != 410 || apiErr.Code != "ARTIFACT_EXPIRED" {
				t.Fatal("client lost expiration response", err)
			}
			if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("expired download created destination data", err)
			}
		})
	}
}
