package client

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"
	"unicode"
	"unicode/utf8"
)

type WorkerListOptions struct {
	Limit  int
	Cursor string
}

type WorkerCapacity struct {
	CPUMillis  int64 `json:"cpuMillis"`
	MemoryMiB  int64 `json:"memoryMiB"`
	ScratchMiB int64 `json:"scratchMiB"`
	Slots      int64 `json:"slots"`
	GPUs       int64 `json:"gpus,omitempty"`
}

type WorkerGPU struct {
	UUID              string `json:"uuid"`
	Index             int    `json:"index"`
	Model             string `json:"model"`
	MemoryMiB         int64  `json:"memoryMiB"`
	ComputeCapability int64  `json:"computeCapability"`
	Reserved          bool   `json:"reserved"`
}

// withOptionalKeys adds decoder destinations only for keys the server sent.
// GPU fields are omitted for CPU-only hosts, and the strict decoder otherwise
// requires every listed key to be present exactly once.
func withOptionalKeys(raw []byte, fields map[string]any, optional map[string]any) map[string]any {
	var present map[string]json.RawMessage
	if json.Unmarshal(raw, &present) != nil {
		return fields
	}
	for key, destination := range optional {
		if _, ok := present[key]; ok {
			fields[key] = destination
		}
	}
	return fields
}

type WorkerSummary struct {
	ID                     string            `json:"id"`
	Name                   string            `json:"name"`
	State                  string            `json:"state"`
	Labels                 map[string]string `json:"labels"`
	DrainRequested         bool              `json:"drainRequested"`
	RuntimeHealthy         bool              `json:"runtimeHealthy"`
	ReconciliationComplete bool              `json:"reconciliationComplete"`
	DiskPressure           bool              `json:"diskPressure"`
	LastHeartbeatAt        *time.Time        `json:"lastHeartbeatAt"`
	Capacity               WorkerCapacity    `json:"capacity"`
	Reserved               WorkerCapacity    `json:"reserved"`
	Available              WorkerCapacity    `json:"available"`
	GPUDevices             []WorkerGPU       `json:"gpuDevices,omitempty"`
}

type WorkerPage struct {
	Project    string          `json:"project"`
	ProjectID  string          `json:"projectId"`
	AsOf       time.Time       `json:"asOf"`
	Workers    []WorkerSummary `json:"workers"`
	HasMore    bool            `json:"hasMore"`
	NextCursor string          `json:"nextCursor"`
}

func (c *Client) ListWorkers(ctx context.Context, options WorkerListOptions) (WorkerPage, error) {
	if options.Limit < 1 || options.Limit > 100 || options.Cursor != "" && !visibleASCII(options.Cursor, 256) {
		return WorkerPage{}, errors.New("invalid worker listing options")
	}
	q := url.Values{"limit": {strconv.Itoa(options.Limit)}}
	if options.Cursor != "" {
		q.Set("cursor", options.Cursor)
	}
	body, err := c.requestBodyLimit(ctx, http.MethodGet, "/v1/workers?"+q.Encode(), nil, "", 1<<20)
	if err != nil {
		return WorkerPage{}, err
	}
	return decodeWorkerPage(body, options)
}

func decodeWorkerCapacity(raw []byte) (WorkerCapacity, error) {
	var capacity WorkerCapacity
	fields := withOptionalKeys(raw, map[string]any{"cpuMillis": &capacity.CPUMillis, "memoryMiB": &capacity.MemoryMiB, "scratchMiB": &capacity.ScratchMiB, "slots": &capacity.Slots}, map[string]any{"gpus": &capacity.GPUs})
	err := requiredDiagnosticObject(raw, fields)
	if err != nil || capacity.CPUMillis < 0 || capacity.MemoryMiB < 0 || capacity.ScratchMiB < 0 || capacity.Slots < 0 || capacity.GPUs < 0 || capacity.GPUs > 64 {
		return WorkerCapacity{}, errors.New("invalid worker capacity")
	}
	return capacity, nil
}

func decodeWorkerPage(body []byte, options WorkerListOptions) (WorkerPage, error) {
	invalid := errors.New("invalid worker listing response")
	var page WorkerPage
	var rows []json.RawMessage
	if !utf8.Valid(body) || requiredDiagnosticObject(body, map[string]any{"project": &page.Project, "projectId": &page.ProjectID, "asOf": &page.AsOf, "workers": &rows, "hasMore": &page.HasMore, "nextCursor": &page.NextCursor}) != nil || !artifactName.MatchString(page.Project) || !downloadUUID(page.ProjectID) || !validDiagnosticTime(page.AsOf.UTC()) || rows == nil || len(rows) > options.Limit {
		return WorkerPage{}, invalid
	}
	if page.HasMore && (len(rows) == 0 || !visibleASCII(page.NextCursor, 256) || page.NextCursor == options.Cursor) || !page.HasMore && page.NextCursor != "" {
		return WorkerPage{}, invalid
	}
	page.AsOf = page.AsOf.UTC()
	page.Workers = make([]WorkerSummary, len(rows))
	for i, raw := range rows {
		worker := &page.Workers[i]
		var labels, capacity, reserved, available json.RawMessage
		if requiredNullableDiagnosticObject(raw, withOptionalKeys(raw, map[string]any{
			"id": &worker.ID, "name": &worker.Name, "state": &worker.State, "labels": &labels,
			"drainRequested": &worker.DrainRequested, "runtimeHealthy": &worker.RuntimeHealthy,
			"reconciliationComplete": &worker.ReconciliationComplete, "diskPressure": &worker.DiskPressure,
			"lastHeartbeatAt": &worker.LastHeartbeatAt, "capacity": &capacity, "reserved": &reserved, "available": &available,
		}, map[string]any{"gpuDevices": &worker.GPUDevices}), "lastHeartbeatAt") != nil || !downloadUUID(worker.ID) || !artifactName.MatchString(worker.Name) || !validWorkerState(worker.State) || i > 0 && worker.ID <= page.Workers[i-1].ID {
			return WorkerPage{}, invalid
		}
		if worker.LastHeartbeatAt != nil {
			utc := worker.LastHeartbeatAt.UTC()
			if !validDiagnosticTime(utc) {
				return WorkerPage{}, invalid
			}
			worker.LastHeartbeatAt = &utc
		}
		if json.Unmarshal(labels, &worker.Labels) != nil || worker.Labels == nil || len(worker.Labels) > 64 || worker.Labels["os"] != "linux" || (worker.Labels["architecture"] != "amd64" && worker.Labels["architecture"] != "arm64") {
			return WorkerPage{}, invalid
		}
		fields := map[string]any{}
		for key, value := range worker.Labels {
			if !artifactName.MatchString(key) || len(value) == 0 || len(value) > 256 {
				return WorkerPage{}, invalid
			}
			for _, r := range value {
				if unicode.IsControl(r) {
					return WorkerPage{}, invalid
				}
			}
			fields[key] = new(string)
		}
		if requiredDiagnosticObject(labels, fields) != nil {
			return WorkerPage{}, invalid
		}
		var err error
		if worker.Capacity, err = decodeWorkerCapacity(capacity); err != nil {
			return WorkerPage{}, invalid
		}
		if worker.Reserved, err = decodeWorkerCapacity(reserved); err != nil {
			return WorkerPage{}, invalid
		}
		if worker.Available, err = decodeWorkerCapacity(available); err != nil {
			return WorkerPage{}, invalid
		}
		c, r := worker.Capacity, worker.Reserved
		if c.CPUMillis < 1 || c.CPUMillis > 1_024_000 || c.MemoryMiB < 1 || c.MemoryMiB > 16_777_216 || c.ScratchMiB < 1 || c.ScratchMiB > 1_073_741_824 || c.Slots < 1 || c.Slots > 1000 {
			return WorkerPage{}, invalid
		}
		// Reservations may exceed reduced claims. Reject inconsistent free values
		// without discarding that evidence or inferring current schedulability.
		if worker.Available != (WorkerCapacity{CPUMillis: max(0, c.CPUMillis-r.CPUMillis), MemoryMiB: max(0, c.MemoryMiB-r.MemoryMiB), ScratchMiB: max(0, c.ScratchMiB-r.ScratchMiB), Slots: max(0, c.Slots-r.Slots), GPUs: c.GPUs - r.GPUs}) {
			return WorkerPage{}, invalid
		}
		// Device counts are derived from the listed devices; a mismatch means a
		// corrupted or inconsistent response rather than a reportable state.
		var devices, held int64
		for _, d := range worker.GPUDevices {
			if d.UUID == "" || len(d.UUID) > 72 || d.Model == "" || len(d.Model) > 128 || d.MemoryMiB < 1 {
				return WorkerPage{}, invalid
			}
			devices++
			if d.Reserved {
				held++
			}
		}
		if devices != c.GPUs || held != r.GPUs || r.GPUs > c.GPUs {
			return WorkerPage{}, invalid
		}
	}
	return page, nil
}
