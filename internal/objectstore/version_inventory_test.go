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

func TestVersionInventoryTraversesMarkersAndScopesExactKey(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != "GET" || r.URL.Path != "/dispatch-test" || !q.Has("versions") || q.Get("prefix") != "outputs/result" || q.Get("max-keys") != "2" || q.Has("delimiter") {
			t.Error("inventory escaped its bounded scope", r.Method, r.URL.Path, q)
		}
		w.Header().Set("Content-Type", "application/xml")
		switch calls.Add(1) {
		case 1:
			if q.Has("key-marker") || q.Has("version-id-marker") {
				t.Error("initial inventory skipped the exact key")
			}
			// The SDK separates data and delete markers, losing XML interleaving.
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>true</IsTruncated><Version><Key>outputs/result</Key><VersionId>z-data</VersionId></Version><DeleteMarker><Key>outputs/result</Key><VersionId>marker+/opaque=</VersionId></DeleteMarker><NextKeyMarker>outputs/result</NextKeyMarker><NextVersionIdMarker>marker+/opaque=</NextVersionIdMarker></ListVersionsResult>`)
		case 2:
			if q.Get("key-marker") != "outputs/result" || q.Get("version-id-marker") != "marker+/opaque=" {
				t.Error("delete marker continuation was lost", q)
			}
			// A continuation may identify an unreturned position. Neighbor-only
			// pages must retain that position without exposing neighbor versions.
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>true</IsTruncated><DeleteMarker><Key>outputs/result-other</Key><VersionId>null</VersionId></DeleteMarker><NextKeyMarker>outputs/result-other</NextKeyMarker><NextVersionIdMarker>unseen+/position=</NextVersionIdMarker></ListVersionsResult>`)
		case 3:
			if q.Get("key-marker") != "outputs/result-other" || q.Get("version-id-marker") != "unseen+/position=" {
				t.Error("opaque continuation was changed", q)
			}
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>false</IsTruncated><Version><Key>outputs/result</Key><VersionId>a-data</VersionId></Version><Version><Key>outputs/result-other</Key><VersionId>neighbor</VersionId></Version></ListVersionsResult>`)
		default:
			t.Error("inventory fetched implicit pages")
		}
	}))
	defer server.Close()
	cfg := config(server.URL)
	cfg.MaxObjectBytes = 1
	store, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.ListObjectVersionsForKey(context.Background(), "outputs/result", VersionInventoryCursor{}, 2)
	if err != nil || len(first.Versions) != 1 || first.Versions[0].Version != "z-data" || first.Next != (VersionInventoryCursor{KeyMarker: "outputs/result", VersionIDMarker: "marker+/opaque="}) {
		t.Fatal("mixed inventory page", first, err)
	}
	second, err := store.ListObjectVersionsForKey(context.Background(), "outputs/result", first.Next, 2)
	if err != nil || len(second.Versions) != 0 || second.Next != (VersionInventoryCursor{KeyMarker: "outputs/result-other", VersionIDMarker: "unseen+/position="}) {
		t.Fatal("neighbor-only page falsely ended inventory", second, err)
	}
	third, err := store.ListObjectVersionsForKey(context.Background(), "outputs/result", second.Next, 2)
	if err != nil || len(third.Versions) != 1 || third.Versions[0].Key != "outputs/result" || third.Versions[0].Version != "a-data" || third.Next != (VersionInventoryCursor{}) || calls.Load() != 3 {
		t.Fatal("exact-key inventory or bounded calls", third, err)
	}
	if strings.Contains(fmt.Sprint(first, first.Next, first.Versions[0]), "z-data") || strings.Contains(fmt.Sprint(first.Next), "opaque") {
		t.Fatal("inventory diagnostics leaked storage identities")
	}
}

func TestVersionInventoryRejectsAmbiguousResponses(t *testing.T) {
	version := `<Version><Key>outputs/result</Key><VersionId>data</VersionId></Version>`
	for _, test := range []struct{ name, body string }{
		{"missing truncation", version},
		{"missing key", `<IsTruncated>false</IsTruncated><Version><VersionId>data</VersionId></Version>`},
		{"foreign key", `<IsTruncated>false</IsTruncated><Version><Key>other/key</Key><VersionId>data</VersionId></Version>`},
		{"missing version", `<IsTruncated>false</IsTruncated><Version><Key>outputs/result</Key></Version>`},
		{"null data version", `<IsTruncated>false</IsTruncated><Version><Key>outputs/result</Key><VersionId>null</VersionId></Version>`},
		{"invalid marker", `<IsTruncated>false</IsTruncated><DeleteMarker><Key>outputs/result</Key><VersionId>bad&#10;marker</VersionId></DeleteMarker>`},
		{"duplicate data", `<IsTruncated>false</IsTruncated>` + version + version},
		{"conflicting entry kinds", `<IsTruncated>false</IsTruncated>` + version + `<DeleteMarker><Key>outputs/result</Key><VersionId>data</VersionId></DeleteMarker>`},
		{"oversized combined page", `<IsTruncated>false</IsTruncated>` + version + `<DeleteMarker><Key>outputs/result</Key><VersionId>m1</VersionId></DeleteMarker><DeleteMarker><Key>outputs/result</Key><VersionId>m2</VersionId></DeleteMarker>`},
		{"missing next key", `<IsTruncated>true</IsTruncated>` + version + `<NextVersionIdMarker>data</NextVersionIdMarker>`},
		{"foreign next key", `<IsTruncated>true</IsTruncated>` + version + `<NextKeyMarker>other/key</NextKeyMarker>`},
		{"invalid next version", `<IsTruncated>true</IsTruncated>` + version + `<NextKeyMarker>outputs/result</NextKeyMarker><NextVersionIdMarker>bad&#10;marker</NextVersionIdMarker>`},
		{"empty truncated page", `<IsTruncated>true</IsTruncated><NextKeyMarker>outputs/result</NextKeyMarker>`},
		{"grouped response", `<IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>outputs/result/</Prefix></CommonPrefixes>`},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/xml")
				fmt.Fprint(w, "<ListVersionsResult>"+test.body+"</ListVersionsResult>")
			}))
			defer server.Close()
			store, err := New(config(server.URL))
			if err != nil {
				t.Fatal(err)
			}
			page, err := store.ListObjectVersionsForKey(context.Background(), "outputs/result", VersionInventoryCursor{}, 2)
			if !errors.Is(err, ErrIntegrity) || len(page.Versions) != 0 || page.Next != (VersionInventoryCursor{}) {
				t.Fatal("ambiguous response exposed partial inventory", page, err)
			}
		})
	}
}

func TestVersionInventoryKeyOnlyContinuationAndRepeatedPositions(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		switch calls.Add(1) {
		case 1:
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>true</IsTruncated><Version><Key>outputs/result</Key><VersionId>data</VersionId></Version><NextKeyMarker>outputs/result</NextKeyMarker></ListVersionsResult>`)
		case 2:
			if r.URL.Query().Get("key-marker") != "outputs/result" || r.URL.Query().Has("version-id-marker") {
				t.Error("key-only marker was not replayed")
			}
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>`)
		case 3:
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>true</IsTruncated><Version><Key>outputs/result-other</Key><VersionId>other</VersionId></Version><NextKeyMarker>outputs/result</NextKeyMarker><NextVersionIdMarker>position</NextVersionIdMarker></ListVersionsResult>`)
		case 4:
			// A first-unreturned continuation can appear as the next page's data.
			fmt.Fprint(w, `<ListVersionsResult><IsTruncated>false</IsTruncated><Version><Key>outputs/result</Key><VersionId>position</VersionId></Version></ListVersionsResult>`)
		}
	}))
	defer server.Close()
	store, err := New(config(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.ListObjectVersionsForKey(context.Background(), "outputs/result", VersionInventoryCursor{}, 2)
	if err != nil || first.Next != (VersionInventoryCursor{KeyMarker: "outputs/result"}) {
		t.Fatal("key-only continuation rejected", first, err)
	}
	last, err := store.ListObjectVersionsForKey(context.Background(), "outputs/result", first.Next, 2)
	if err != nil || len(last.Versions) != 0 || last.Next != (VersionInventoryCursor{}) {
		t.Fatal("empty final page", last, err)
	}
	after := VersionInventoryCursor{KeyMarker: "outputs/result", VersionIDMarker: "position"}
	page, err := store.ListObjectVersionsForKey(context.Background(), "outputs/result", after, 2)
	if !errors.Is(err, ErrIntegrity) || len(page.Versions) != 0 || page.Next != (VersionInventoryCursor{}) {
		t.Fatal("unchanged continuation accepted", page, err)
	}
	page, err = store.ListObjectVersionsForKey(context.Background(), "outputs/result", after, 2)
	if err != nil || len(page.Versions) != 1 || page.Versions[0].Version != "position" || page.Next != (VersionInventoryCursor{}) {
		t.Fatal("first-unreturned continuation lost next-page data", page, err)
	}
}

func TestVersionInventoryValidatesAndHonorsBudgets(t *testing.T) {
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
		after VersionInventoryCursor
		limit int
	}{
		{"../escape", VersionInventoryCursor{}, 1},
		{"outputs/result", VersionInventoryCursor{VersionIDMarker: "position"}, 1},
		{"outputs/result", VersionInventoryCursor{KeyMarker: "other/key"}, 1},
		{"outputs/result", VersionInventoryCursor{KeyMarker: "outputs/result", VersionIDMarker: "bad\nmarker"}, 1},
		{"outputs/result", VersionInventoryCursor{}, 0},
		{"outputs/result", VersionInventoryCursor{}, MaxVersionInventoryPage + 1},
	} {
		if _, err := store.ListObjectVersionsForKey(context.Background(), test.key, test.after, test.limit); !errors.Is(err, ErrInvalid) {
			t.Fatal("invalid inventory accepted", err)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := store.ListObjectVersionsForKey(ctx, "outputs/result", VersionInventoryCursor{}, 1); !errors.Is(err, context.Canceled) {
		t.Fatal("cancelled inventory accepted", err)
	}
	for range cap(store.slots) {
		store.slots <- struct{}{}
	}
	ctx, cancel = context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := store.ListObjectVersionsForKey(ctx, "outputs/result", VersionInventoryCursor{}, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("queued inventory ignored deadline", err)
	}
	for range cap(store.slots) {
		<-store.slots
	}
	if calls.Load() != 0 {
		t.Fatal("invalid or cancelled inventory reached storage")
	}
	page, err := store.ListObjectVersionsForKey(context.Background(), "outputs/result", VersionInventoryCursor{}, 1)
	if !errors.Is(err, ErrUnavailable) || len(page.Versions) != 0 || calls.Load() != 1 || strings.Contains(fmt.Sprint(err), "private-storage-detail") {
		t.Fatal("unredacted failure or implicit retry", page, err)
	}
}
