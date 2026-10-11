package objectstore

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMultipartInventoryScopesAndContinuesExactKey(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		q := r.URL.Query()
		if r.Method != "GET" || r.URL.Path != "/dispatch-test" || !q.Has("uploads") || q.Get("prefix") != "outputs/result" || q.Get("max-uploads") != "2" || q.Has("delimiter") {
			t.Error("inventory request escaped its bounded key scope", r.Method, r.URL.Path, q)
		}
		w.Header().Set("Content-Type", "application/xml")
		switch calls.Load() {
		case 1:
			if q.Has("key-marker") || q.Has("upload-id-marker") {
				t.Error("first page must include the exact key")
			}
			fmt.Fprint(w, `<ListMultipartUploadsResult><IsTruncated>true</IsTruncated><NextKeyMarker>outputs/result</NextKeyMarker><NextUploadIdMarker>z+/id=</NextUploadIdMarker><Upload><Key>outputs/result</Key><UploadId>first</UploadId></Upload><Upload><Key>outputs/result</Key><UploadId>z+/id=</UploadId></Upload></ListMultipartUploadsResult>`)
		case 2:
			if q.Get("key-marker") != "outputs/result" || q.Get("upload-id-marker") != "z+/id=" {
				t.Error("pagination lost an opaque marker", q)
			}
			// Upload IDs are opaque; preserve service order rather than sorting IDs.
			fmt.Fprint(w, `<ListMultipartUploadsResult><IsTruncated>true</IsTruncated><NextKeyMarker>outputs/result-neighbor</NextKeyMarker><NextUploadIdMarker>neighbor</NextUploadIdMarker><Upload><Key>outputs/result</Key><UploadId>a-later-upload</UploadId></Upload><Upload><Key>outputs/result-neighbor</Key><UploadId>neighbor</UploadId></Upload></ListMultipartUploadsResult>`)
		default:
			t.Error("inventory fetched additional pages implicitly")
		}
	}))
	defer server.Close()
	cfg := config(server.URL)
	// Discovery, like abort, must work after the upload admission cap is reduced.
	cfg.MaxObjectBytes = 1
	store, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.ListMultipartUploadsForKey(context.Background(), "outputs/result", MultipartInventoryCursor{}, 2)
	if err != nil || len(first.Uploads) != 2 || first.Next != (MultipartInventoryCursor{KeyMarker: "outputs/result", UploadIDMarker: "z+/id="}) {
		t.Fatal("first inventory page", first, err)
	}
	second, err := store.ListMultipartUploadsForKey(context.Background(), "outputs/result", first.Next, 2)
	if err != nil || len(second.Uploads) != 1 || second.Uploads[0].Key != "outputs/result" || second.Uploads[0].UploadID != "a-later-upload" || second.Next != (MultipartInventoryCursor{KeyMarker: "outputs/result-neighbor", UploadIDMarker: "neighbor"}) {
		t.Fatal("neighbor must not enter exact-key inventory", second, err)
	}
	if calls.Load() != 2 || strings.Contains(fmt.Sprint(first), "z+/id=") {
		t.Fatal("unbounded or unredacted inventory")
	}
}

func TestMultipartInventoryRejectsAmbiguousResponses(t *testing.T) {
	upload := `<Upload><Key>outputs/result</Key><UploadId>owned</UploadId></Upload>`
	for _, test := range []struct{ name, body string }{
		{"missing truncation status", upload},
		{"missing key", `<IsTruncated>false</IsTruncated><Upload><UploadId>owned</UploadId></Upload>`},
		{"foreign key", `<IsTruncated>false</IsTruncated><Upload><Key>elsewhere/result</Key><UploadId>foreign</UploadId></Upload>`},
		{"missing ID", `<IsTruncated>false</IsTruncated><Upload><Key>outputs/result</Key></Upload>`},
		{"duplicate ID", `<IsTruncated>false</IsTruncated>` + upload + upload},
		{"oversized page", `<IsTruncated>false</IsTruncated>` + upload + `<Upload><Key>outputs/result</Key><UploadId>second</UploadId></Upload><Upload><Key>outputs/result</Key><UploadId>third</UploadId></Upload>`},
		{"missing marker", `<IsTruncated>true</IsTruncated>` + upload},
		{"foreign marker", `<IsTruncated>true</IsTruncated><NextKeyMarker>elsewhere/result</NextKeyMarker><NextUploadIdMarker>owned</NextUploadIdMarker>` + upload},
		{"wrong marker", `<IsTruncated>true</IsTruncated><NextKeyMarker>outputs/result</NextKeyMarker><NextUploadIdMarker>unseen</NextUploadIdMarker>` + upload},
		{"empty truncated page", `<IsTruncated>true</IsTruncated><NextKeyMarker>outputs/result</NextKeyMarker><NextUploadIdMarker>owned</NextUploadIdMarker>`},
		{"grouped response", `<IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>outputs/result/</Prefix></CommonPrefixes>`},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprint(w, "<ListMultipartUploadsResult>"+test.body+"</ListMultipartUploadsResult>")
			}))
			defer server.Close()
			store, err := New(config(server.URL))
			if err != nil {
				t.Fatal(err)
			}
			page, err := store.ListMultipartUploadsForKey(context.Background(), "outputs/result", MultipartInventoryCursor{}, 2)
			if !errors.Is(err, ErrIntegrity) || len(page.Uploads) != 0 || page.Next != (MultipartInventoryCursor{}) {
				t.Fatal("ambiguous inventory exposed partial results", page, err)
			}
		})
	}
}

func TestMultipartInventoryPreservesUploadOnlyMarkersAndNeighborPages(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("prefix") != "outputs/result" || q.Has("key-marker") || q.Get("max-uploads") != "2" {
			t.Error("upload-only continuation changed the request scope")
		}
		w.Header().Set("Content-Type", "application/xml")
		switch calls.Add(1) {
		case 1:
			fmt.Fprint(w, `<ListMultipartUploadsResult><IsTruncated>true</IsTruncated><NextUploadIdMarker>neighbor</NextUploadIdMarker><Upload><Key>outputs/result-other</Key><UploadId>neighbor</UploadId></Upload></ListMultipartUploadsResult>`)
		case 2:
			if q.Get("upload-id-marker") != "neighbor" {
				t.Error("missing upload-only marker")
			}
			fmt.Fprint(w, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated><Upload><Key>outputs/result-other</Key><UploadId>later-neighbor</UploadId></Upload><Upload><Key>outputs/result</Key><UploadId>owned</UploadId></Upload></ListMultipartUploadsResult>`)
		case 3:
			fmt.Fprint(w, `<ListMultipartUploadsResult><IsTruncated>false</IsTruncated><Upload><Key>outputs/result-other</Key><UploadId>neighbor</UploadId></Upload></ListMultipartUploadsResult>`)
		}
	}))
	defer server.Close()
	store, err := New(config(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.ListMultipartUploadsForKey(context.Background(), "outputs/result", MultipartInventoryCursor{}, 2)
	if err != nil || len(first.Uploads) != 0 || first.Next != (MultipartInventoryCursor{UploadIDMarker: "neighbor"}) {
		t.Fatal("neighbor-only page falsely ended inventory", first, err)
	}
	second, err := store.ListMultipartUploadsForKey(context.Background(), "outputs/result", first.Next, 2)
	if err != nil || len(second.Uploads) != 1 || second.Uploads[0].UploadID != "owned" || second.Next != (MultipartInventoryCursor{}) {
		t.Fatal("backend key order hid exact-key upload", second, err)
	}
	repeated, err := store.ListMultipartUploadsForKey(context.Background(), "outputs/result", first.Next, 2)
	if !errors.Is(err, ErrIntegrity) || len(repeated.Uploads) != 0 || repeated.Next != (MultipartInventoryCursor{}) {
		t.Fatal("repeated continuation marker was accepted", repeated, err)
	}
}

func TestMultipartInventoryValidatesAndHonorsCancellation(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		fmt.Fprint(w, `<Error><Code>AccessDenied</Code><Message>private-storage-detail</Message></Error>`)
	}))
	defer server.Close()
	store, err := New(config(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		key   string
		after MultipartInventoryCursor
		limit int
	}{
		{"../escape", MultipartInventoryCursor{}, 1},
		{"outputs/result", MultipartInventoryCursor{UploadIDMarker: "bad\nmarker"}, 1},
		{"outputs/result", MultipartInventoryCursor{KeyMarker: "outputs/result"}, 1},
		{"outputs/result", MultipartInventoryCursor{KeyMarker: "other/key", UploadIDMarker: "valid"}, 1},
		{"outputs/result", MultipartInventoryCursor{}, 0},
		{"outputs/result", MultipartInventoryCursor{}, MaxMultipartInventoryPage + 1},
	} {
		if _, err := store.ListMultipartUploadsForKey(context.Background(), test.key, test.after, test.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid discovery accepted", err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.ListMultipartUploadsForKey(ctx, "outputs/result", MultipartInventoryCursor{}, 1); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled inventory reached storage", err)
	}
	if calls.Load() != 0 {
		t.Fatal("invalid/cancelled inventory reached storage")
	}
	for range cap(store.slots) {
		store.slots <- struct{}{}
	}
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := store.ListMultipartUploadsForKey(ctx, "outputs/result", MultipartInventoryCursor{}, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("queued discovery ignored deadline", err)
	}
	for range cap(store.slots) {
		<-store.slots
	}
	page, err := store.ListMultipartUploadsForKey(context.Background(), "outputs/result", MultipartInventoryCursor{}, 1)
	if !errors.Is(err, ErrUnavailable) || len(page.Uploads) != 0 || strings.Contains(fmt.Sprint(err), "private-storage-detail") || calls.Load() != 1 {
		t.Fatal("unsafe discovery failure or implicit retry", page, err)
	}
}
