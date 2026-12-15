// Package spec defines the immutable, bounded submission contract. Admission must
// resolve image tags and dataset names before persisting the final execution hash.
package spec

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

const APIVersion = "dispatch.dev/v1alpha1"

type Metadata struct {
	Name    string            `json:"name"`
	Project string            `json:"project"`
	Labels  map[string]string `json:"labels,omitempty"`
}

type Resources struct {
	CPUMillis  int64 `json:"cpuMillis"`
	MemoryMiB  int64 `json:"memoryMiB"`
	ScratchMiB int64 `json:"scratchMiB"`
	// A nil request keeps CPU job canonical bytes, and therefore existing spec
	// hashes and idempotency records, identical to documents without GPUs.
	GPU *GPURequest `json:"gpu,omitempty"`
}

// GPURequest asks for whole NVIDIA devices on one worker. Every assigned device
// must satisfy all selectors; fractional sharing and MIG slices are not offered.
type GPURequest struct {
	Count                int64    `json:"count"`
	Models               []string `json:"models,omitempty"`
	MinMemoryMiB         int64    `json:"minMemoryMiB,omitempty"`
	MinComputeCapability string   `json:"minComputeCapability,omitempty"`
}

// MaxGPUsPerJob bounds one assignment to a single host's realistic device count.
const MaxGPUsPerJob = 16

var computeCapabilityPattern = regexp.MustCompile(`^([1-9][0-9]?)\.([0-9])$`)
var gpuModelPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 _.()/+-]{0,127}$`)

// GPUCount returns the whole-device count; zero means a CPU-only job.
func (r Resources) GPUCount() int64 {
	if r.GPU == nil {
		return 0
	}
	return r.GPU.Count
}

// ComputeCapabilityValue encodes "major.minor" as major*10+minor so SQL and the
// worker compare capabilities as integers. Minor versions are single digits.
func ComputeCapabilityValue(value string) (int64, bool) {
	match := computeCapabilityPattern.FindStringSubmatch(value)
	if match == nil {
		return 0, false
	}
	// The pattern admits only one or two digits, so parsing cannot fail.
	major, _ := strconv.ParseInt(match[1], 10, 64)
	minor, _ := strconv.ParseInt(match[2], 10, 64)
	return major*10 + minor, true
}

func (g *GPURequest) validate() error {
	if g == nil {
		return nil
	}
	// An explicit zero count is ambiguous with an omitted request and would give
	// two canonical encodings for one CPU job, so it is rejected.
	if !between(g.Count, 1, MaxGPUsPerJob) || len(g.Models) > 16 || !between(g.MinMemoryMiB, 0, 16_777_216) {
		return fmt.Errorf("gpu requires a count of 1–%d and bounded selectors", MaxGPUsPerJob)
	}
	seen := map[string]bool{}
	for _, model := range g.Models {
		if !gpuModelPattern.MatchString(model) || seen[model] {
			return fmt.Errorf("invalid or duplicate gpu model %q", model)
		}
		seen[model] = true
	}
	if g.MinComputeCapability != "" {
		if _, ok := ComputeCapabilityValue(g.MinComputeCapability); !ok {
			return fmt.Errorf("minComputeCapability must look like 8.0")
		}
	}
	return nil
}

type Placement struct {
	Labels map[string]string `json:"labels,omitempty"`
}
type Input struct {
	Dataset   string `json:"dataset"`
	MountPath string `json:"mountPath"`
}
type Output struct {
	Name     string `json:"name"`
	Path     string `json:"path"`
	Required bool   `json:"required"`
	MaxBytes int64  `json:"maxBytes"`
}
type Timeouts struct {
	StartupSeconds      int64 `json:"startupSeconds"`
	ExecutionSeconds    int64 `json:"executionSeconds"`
	FinalizationSeconds int64 `json:"finalizationSeconds"`
}
type Retry struct {
	MaxAttempts           int      `json:"maxAttempts"`
	On                    []string `json:"on,omitempty"`
	InitialBackoffSeconds int64    `json:"initialBackoffSeconds"`
	MaxBackoffSeconds     int64    `json:"maxBackoffSeconds"`
}
type JobSpec struct {
	Priority                int               `json:"priority,omitempty"`
	Image                   string            `json:"image"`
	Command                 []string          `json:"command"`
	Args                    []string          `json:"args,omitempty"`
	Env                     map[string]string `json:"env,omitempty"`
	Resources               Resources         `json:"resources"`
	Placement               Placement         `json:"placement"`
	Inputs                  []Input           `json:"inputs,omitempty"`
	Outputs                 []Output          `json:"outputs,omitempty"`
	Timeouts                Timeouts          `json:"timeouts"`
	Retry                   Retry             `json:"retry"`
	TerminationGraceSeconds int64             `json:"terminationGraceSeconds"`
	Network                 string            `json:"network"`
}
type Job struct {
	APIVersion string   `json:"apiVersion"`
	Kind       string   `json:"kind"`
	Metadata   Metadata `json:"metadata"`
	Spec       JobSpec  `json:"spec"`
}

var namePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`)
var envPattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,127}$`)

func DecodeJob(r io.Reader) (Job, error) {
	var j Job
	if err := decodeDocument(r, &j); err != nil {
		return j, err
	}
	if j.Spec.Network == "" {
		j.Spec.Network = "disabled"
	}
	return j, j.Validate()
}

func (j Job) Validate() error {
	if j.APIVersion != APIVersion || j.Kind != "Job" {
		return fmt.Errorf("expected %s Job", APIVersion)
	}
	if err := j.Metadata.validate(); err != nil {
		return err
	}
	s := j.Spec
	// Bound scheduler hints to the database's four priority levels. Priority
	// changes queue order within a project; it never bypasses resource admission.
	if s.Priority < 0 || s.Priority > 3 {
		return fmt.Errorf("priority must be between 0 and 3")
	}
	if !textWithin(s.Image, 1024) || strings.ContainsAny(s.Image, " \t\r\n") {
		return fmt.Errorf("invalid image reference")
	}
	if len(s.Command) == 0 || len(s.Command)+len(s.Args) > 256 || s.Command[0] == "" {
		return fmt.Errorf("command requires an executable and at most 256 arguments")
	}
	for _, a := range append(slices.Clone(s.Command), s.Args...) {
		if len(a) > 8192 || strings.ContainsRune(a, 0) {
			return fmt.Errorf("invalid command argument")
		}
	}
	if err := validateMap(s.Env, true); err != nil {
		return err
	}
	if err := validateMap(s.Placement.Labels, false); err != nil {
		return err
	}
	// Limits keep admission arithmetic and runtime conversion bounded; project
	// quotas further restrict these ceilings before a job can enter the queue.
	if !between(s.Resources.CPUMillis, 1, 1_024_000) || !between(s.Resources.MemoryMiB, 1, 16_777_216) || !between(s.Resources.ScratchMiB, 1, 1_073_741_824) {
		return fmt.Errorf("resources must be positive and within platform bounds")
	}
	if err := s.Resources.GPU.validate(); err != nil {
		return err
	}
	if !between(s.Timeouts.StartupSeconds, 1, 3600) || !between(s.Timeouts.ExecutionSeconds, 1, 604800) || !between(s.Timeouts.FinalizationSeconds, 1, 3600) || !between(s.TerminationGraceSeconds, 0, 300) {
		return fmt.Errorf("timeouts must be finite and within platform bounds")
	}
	if s.Network != "disabled" {
		return fmt.Errorf("only disabled workload networking is supported")
	}
	if s.Retry.MaxAttempts < 1 || s.Retry.MaxAttempts > 10 || !between(s.Retry.InitialBackoffSeconds, 1, 3600) || !between(s.Retry.MaxBackoffSeconds, s.Retry.InitialBackoffSeconds, 3600) {
		return fmt.Errorf("invalid retry policy")
	}
	reasons := map[string]bool{}
	for _, reason := range s.Retry.On {
		if !slices.Contains([]string{"WORKER_LOST", "RUNTIME_UNAVAILABLE", "TRANSFER_FAILED"}, reason) || reasons[reason] {
			return fmt.Errorf("unsupported or duplicate retry reason: %s", reason)
		}
		reasons[reason] = true
	}
	if len(s.Inputs) > 64 || len(s.Outputs) > 64 {
		return fmt.Errorf("at most 64 inputs and outputs are allowed")
	}
	var mounts, outputs []string
	names := map[string]bool{}
	for _, input := range s.Inputs {
		if !namePattern.MatchString(input.Dataset) || !containedPath(input.MountPath, "/inputs") || overlaps(mounts, input.MountPath) {
			return fmt.Errorf("invalid or overlapping input mount")
		}
		mounts = append(mounts, input.MountPath)
	}
	for _, output := range s.Outputs {
		if !namePattern.MatchString(output.Name) || names[output.Name] || !containedPath(output.Path, "/outputs") || overlaps(outputs, output.Path) || !between(output.MaxBytes, 1, 1<<40) {
			return fmt.Errorf("invalid, duplicate, or overlapping output")
		}
		names[output.Name] = true
		outputs = append(outputs, output.Path)
	}
	return nil
}

func (m Metadata) validate() error {
	if !namePattern.MatchString(m.Name) || !namePattern.MatchString(m.Project) {
		return fmt.Errorf("name and project must be 1–128 identifier characters")
	}
	return validateMap(m.Labels, false)
}

func validateMap(m map[string]string, environment bool) error {
	if len(m) > 128 {
		return fmt.Errorf("at most 128 map entries are allowed")
	}
	for k, v := range m {
		valid := namePattern.MatchString(k)
		if environment {
			// The worker owns device visibility: a job-supplied NVIDIA_* or
			// CUDA_VISIBLE_DEVICES value could expose devices outside its reservation.
			valid = envPattern.MatchString(k) && !strings.HasPrefix(k, "DISPATCH_") && !strings.HasPrefix(k, "NVIDIA_") && k != "CUDA_VISIBLE_DEVICES"
		}
		if !valid || len(v) > 8192 || strings.ContainsRune(v, 0) {
			return fmt.Errorf("invalid map entry %q", k)
		}
	}
	return nil
}

func containedPath(p, root string) bool {
	// INVARIANT: user paths cannot request a host mount or escape the declared
	// root. Runtime collection must additionally prevent filesystem symlink races.
	return len(p) <= 4096 && path.Clean(p) == p && strings.HasPrefix(p, root+"/") && !strings.ContainsAny(p, "\\\x00")
}

func overlaps(existing []string, p string) bool {
	for _, q := range existing {
		if p == q || strings.HasPrefix(p, q+"/") || strings.HasPrefix(q, p+"/") {
			return true
		}
	}
	return false
}
func textWithin(s string, n int) bool {
	return len(s) > 0 && len(s) <= n && !strings.ContainsRune(s, 0)
}
func between(n, low, high int64) bool { return n >= low && n <= high }

func (j Job) Canonical() ([]byte, string, error) {
	if err := j.Validate(); err != nil {
		return nil, "", err
	}
	// JSON sorts string map keys. Sorting the retry set removes irrelevant order
	// without changing argument, input, or user-specified parameter value order.
	j.Spec.Retry.On = slices.Clone(j.Spec.Retry.On)
	slices.Sort(j.Spec.Retry.On)
	// Models are an unordered allow-list. Copy before sorting so callers keep
	// their decoded document and two orderings share one execution identity.
	if gpu := j.Spec.Resources.GPU; gpu != nil {
		copied := *gpu
		copied.Models = slices.Clone(gpu.Models)
		slices.Sort(copied.Models)
		j.Spec.Resources.GPU = &copied
	}
	b, err := json.Marshal(j)
	if err != nil {
		return nil, "", err
	}
	h := sha256.Sum256(b)
	return b, hex.EncodeToString(h[:]), nil
}
