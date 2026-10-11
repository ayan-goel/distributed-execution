package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestDatasetRemovalClientRejectsMismatchedIdentityAndStatus(t *testing.T) {
	id := uuid.NewString()
	removed := time.Now().UTC()
	var response DatasetRemoval
	var calls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != http.MethodDelete || r.URL.Path != "/v1/datasets/"+id || r.Header.Get("Authorization") != "Bearer private" || r.ContentLength != 0 {
			t.Error("removal changed scope, authorization, or empty-body contract")
		}
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()
	c, err := New(server.URL, "private", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{"", "../datasets", "not-a-uuid"} {
		if _, err := c.RemoveDataset(context.Background(), invalid); err == nil || calls != 0 {
			t.Fatal("invalid identity reached transport", invalid, err)
		}
	}
	for name, mutate := range map[string]func(*DatasetRemoval){
		"wrong identity": func(r *DatasetRemoval) { r.DatasetID = uuid.NewString() },
		"unsafe name":    func(r *DatasetRemoval) { r.Name = "data\ncontrol" },
		"missing time":   func(r *DatasetRemoval) { r.RemovedAt = time.Time{} },
		"early deletion": func(r *DatasetRemoval) { early := removed.Add(-time.Second); r.DeletedAt = &early },
	} {
		t.Run(name, func(t *testing.T) {
			response = DatasetRemoval{DatasetID: id, Name: "data-v1", RemovedAt: removed}
			mutate(&response)
			if _, err := c.RemoveDataset(context.Background(), id); err == nil {
				t.Fatal("untrusted removal response accepted")
			}
		})
	}
	response = DatasetRemoval{DatasetID: id, Name: "data-v1", RemovedAt: removed}
	if result, err := c.RemoveDataset(context.Background(), id); err != nil || result.DeletedAt != nil {
		t.Fatal("valid pending removal rejected", result, err)
	}
	deleted := removed.Add(time.Minute)
	response.DeletedAt = &deleted
	if result, err := c.RemoveDataset(context.Background(), id); err != nil || result.DeletedAt == nil {
		t.Fatal("valid deletion confirmation rejected", result, err)
	}
}
