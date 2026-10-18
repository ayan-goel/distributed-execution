package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func limitedRequest(t *testing.T, server *Server) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/v1/jobs?private=secret-query", nil)
	req.Header.Set("Authorization", "Basic secret-credential")
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)
	if strings.Contains(w.Body.String(), "secret") {
		t.Error("request secrets escaped into the response")
	}
	if w.Header().Get("Cache-Control") != "no-store" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Error("missing private error response headers")
	}
	body := limitError(t, w)
	if body.RequestID == "" || body.RequestID != w.Header().Get("X-Request-ID") {
		t.Error("missing correlated JSON error")
	}
	return w
}

func limitError(t *testing.T, response *httptest.ResponseRecorder) APIError {
	t.Helper()
	var envelope struct {
		Error APIError `json:"error"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &envelope); err != nil {
		t.Fatal("invalid JSON error", err)
	}
	return envelope.Error
}

func TestHTTPRateCapIsGlobalConcurrentAndRecoversInTheNextWindow(t *testing.T) {
	server := New(nil, nil, nil)
	// Freeze the existing window without wall-clock sleeps. Missing credentials
	// prove the cap runs before database authentication, even during a burst.
	server.window = time.Now().Add(time.Hour)
	var admitted, rejected atomic.Int32
	var group sync.WaitGroup
	for range 32 {
		group.Go(func() {
			for range 16 {
				response := limitedRequest(t, server)
				switch response.Code {
				case http.StatusUnauthorized:
					admitted.Add(1)
				case http.StatusTooManyRequests:
					rejected.Add(1)
					body := limitError(t, response)
					if response.Header().Get("Retry-After") != "1" || body.Code != "RATE_LIMITED" || !body.Retryable {
						t.Error("rate rejection lacks retry guidance")
					}
				default:
					t.Errorf("unexpected burst status %d", response.Code)
				}
			}
		})
	}
	group.Wait()
	if admitted.Load() != 200 || rejected.Load() != 312 {
		t.Fatal("incorrect shared burst limit", admitted.Load(), rejected.Load())
	}
	if response := limitedRequest(t, New(nil, nil, nil)); response.Code != http.StatusUnauthorized {
		t.Fatal("independent server inherited another server's rate window", response.Code)
	}
	server.window = time.Now().Add(-2 * time.Second)
	if response := limitedRequest(t, server); response.Code != http.StatusUnauthorized {
		t.Fatal("elapsed window did not recover", response.Code)
	}
}

func TestHTTPInflightCapRejectsBeforeAuthAndReturnsPermits(t *testing.T) {
	server := New(nil, nil, nil)
	server.window = time.Now().Add(time.Hour)
	// Occupied permits model existing long requests without opening 256 database
	// calls. Inspect HTTP behavior at saturation and after one request finishes.
	for range 256 {
		select {
		case server.slots <- struct{}{}:
		default:
			t.Fatal("in-flight capacity is below 256")
		}
	}
	response := limitedRequest(t, server)
	body := limitError(t, response)
	if response.Code != http.StatusServiceUnavailable || body.Code != "UNAVAILABLE" || !body.Retryable {
		t.Fatal("saturated server did not fail before authentication", response.Code, body)
	}
	<-server.slots
	for range 3 {
		if response := limitedRequest(t, server); response.Code != http.StatusUnauthorized {
			t.Fatal("finished requests did not release their permit", response.Code)
		}
	}
	select {
	case server.slots <- struct{}{}:
	default:
		t.Fatal("request leaked its in-flight permit")
	}
	select {
	case server.slots <- struct{}{}:
		t.Fatal("in-flight capacity exceeds 256")
	default:
	}
}
