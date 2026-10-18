package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httputil"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

var fixtureUUID = regexp.MustCompile(`^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$`)
var fixtureContainer = regexp.MustCompile(`^[a-f0-9]{64}$`)
var fixtureStart = regexp.MustCompile(`/containers/([a-f0-9]{64})/start$`)
var errDropCreateReply = errors.New("drop committed fixture create reply")
var errDropStartReply = errors.New("drop committed fixture start reply")

type runtimeFaultState struct {
	CreateRequests, CreateCommitted, StartsRejected, StartsForwarded int
	DroppedCreateReplies                                             int
	StartsCommitted, DroppedStartReplies                             int
	StartExitedBeforeDrop                                            bool
	ContainerID                                                      string
}

type runtimeFaultProxy struct {
	proxy              *httputil.ReverseProxy
	root, mode, worker string
	mu                 sync.Mutex
	state              runtimeFaultState
}

func configureRuntimeFaults(proxy *httputil.ReverseProxy, root string) (*runtimeFaultProxy, error) {
	mode, err := os.ReadFile(filepath.Join(root, "runtime-proxy-enabled"))
	if err != nil {
		return nil, err
	}
	worker, err := os.ReadFile(filepath.Join(root, "worker-id"))
	if err != nil {
		return nil, err
	}
	p := &runtimeFaultProxy{proxy: proxy, root: root, mode: strings.TrimSpace(string(mode)), worker: strings.TrimSpace(string(worker))}
	if p.mode != "pass" && p.mode != "reject-start" && p.mode != "drop-create-reply" && p.mode != "drop-start-reply" || !fixtureUUID.MatchString(p.worker) {
		return nil, os.ErrInvalid
	}
	if err := p.saveLocked(); err != nil {
		return nil, err
	}
	proxy.ModifyResponse = p.observeResponse
	proxy.ErrorHandler = p.handleError
	return p, nil
}

func (p *runtimeFaultProxy) saveLocked() error {
	// Readers must observe one complete causal snapshot, never a partial JSON
	// overwrite. This state contains only counters and a Docker ID, not job data.
	body, err := json.Marshal(p.state)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(p.root, ".runtime-state-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	if _, err := file.Write(body); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(p.root, "runtime-proxy-state.json"))
}

func isFixtureCreate(request *http.Request) bool {
	return request.Method == http.MethodPost && strings.HasSuffix(request.URL.Path, "/containers/create")
}

func (p *runtimeFaultProxy) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	if isFixtureCreate(request) {
		// Bound inspection and require this fixture's labels/name before forwarding
		// any create. Private proxy access cannot authorize another worker's fault.
		body, err := io.ReadAll(io.LimitReader(request.Body, (4<<20)+1))
		request.Body.Close()
		var config struct{ Labels map[string]string }
		if err != nil || len(body) > 4<<20 || json.Unmarshal(body, &config) != nil || config.Labels["dev.dispatch.worker"] != p.worker || !fixtureUUID.MatchString(config.Labels["dev.dispatch.attempt"]) || request.URL.Query().Get("name") != "dispatch-"+config.Labels["dev.dispatch.attempt"] {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		request.Body = io.NopCloser(bytes.NewReader(body))
		p.mu.Lock()
		p.state.CreateRequests++
		err = p.saveLocked()
		p.mu.Unlock()
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
	}
	if match := fixtureStart.FindStringSubmatch(request.URL.Path); request.Method == http.MethodPost && match != nil {
		p.mu.Lock()
		if match[1] != p.state.ContainerID {
			p.mu.Unlock()
			w.WriteHeader(http.StatusForbidden)
			return
		}
		rejected := p.mode == "reject-start"
		if rejected {
			p.state.StartsRejected++
		} else {
			p.state.StartsForwarded++
		}
		err := p.saveLocked()
		p.mu.Unlock()
		if err != nil || rejected {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
	}
	p.proxy.ServeHTTP(w, request)
}

func (p *runtimeFaultProxy) observeResponse(response *http.Response) error {
	if response.Request.Method == http.MethodPost && fixtureStart.MatchString(response.Request.URL.Path) && response.StatusCode == http.StatusNoContent {
		return p.observeStart(response)
	}
	if !isFixtureCreate(response.Request) || response.StatusCode != http.StatusCreated {
		return nil
	}
	// Observe an actual daemon commit before permitting its reply. Bound and
	// preserve the exact body; no synthetic ID can stand in for Docker evidence.
	body, err := io.ReadAll(io.LimitReader(response.Body, (64<<10)+1))
	response.Body.Close()
	var created struct{ ID string }
	if err != nil || len(body) > 64<<10 || json.Unmarshal(body, &created) != nil || !fixtureContainer.MatchString(created.ID) {
		return os.ErrInvalid
	}
	response.Body = io.NopCloser(bytes.NewReader(body))
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state.CreateCommitted++
	p.state.ContainerID = created.ID
	if err := p.saveLocked(); err != nil {
		return err
	}
	if p.mode == "drop-create-reply" && p.state.CreateCommitted == 1 {
		return errDropCreateReply
	}
	return nil
}

func (p *runtimeFaultProxy) observeStart(response *http.Response) error {
	p.mu.Lock()
	p.state.StartsCommitted++
	drop := p.mode == "drop-start-reply" && p.state.StartsCommitted == 1
	err := p.saveLocked()
	p.mu.Unlock()
	if err != nil || !drop {
		return err
	}
	// Prove the fast process already exited before losing its successful start
	// reply. A second start could otherwise appear harmless while still running.
	ctx, cancel := context.WithTimeout(response.Request.Context(), 2*time.Second)
	defer cancel()
	target := *response.Request.URL
	target.Path, target.RawQuery = strings.TrimSuffix(target.Path, "/start")+"/json", ""
	for {
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
		if err != nil {
			return err
		}
		observed, err := p.proxy.Transport.RoundTrip(request)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(io.LimitReader(observed.Body, (1<<20)+1))
		observed.Body.Close()
		var inspection struct {
			State struct {
				Status   string
				Running  *bool
				ExitCode *int
			}
		}
		if readErr != nil || observed.StatusCode != http.StatusOK || len(body) > 1<<20 || json.Unmarshal(body, &inspection) != nil {
			return os.ErrInvalid
		}
		// Missing fields cannot stand in for confirmed stopped/exit-zero evidence.
		if inspection.State.Status == "exited" && inspection.State.Running != nil && !*inspection.State.Running && inspection.State.ExitCode != nil && *inspection.State.ExitCode == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.state.StartExitedBeforeDrop = true
	if err := p.saveLocked(); err != nil {
		return err
	}
	return errDropStartReply
}

func (p *runtimeFaultProxy) handleError(w http.ResponseWriter, _ *http.Request, err error) {
	dropCreate, dropStart := errors.Is(err, errDropCreateReply), errors.Is(err, errDropStartReply)
	if !dropCreate && !dropStart {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	// ModifyResponse runs before any response header/body is copied. Hijack and
	// close after a real daemon commit; never fabricate Docker state.
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	connection, _, err := hijacker.Hijack()
	if err != nil {
		return
	}
	defer connection.Close()
	p.mu.Lock()
	defer p.mu.Unlock()
	if dropCreate {
		p.state.DroppedCreateReplies++
	} else {
		p.state.DroppedStartReplies++
	}
	// No reply can report evidence-write failure after hijacking. The final
	// snapshot must contain this event or the external fault gate rejects it.
	_ = p.saveLocked()
}
