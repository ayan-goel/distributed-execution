package spec

import (
	"bytes"
	"strings"
	"testing"
)

func gpuExample(t *testing.T) []byte {
	t.Helper()
	body := strings.Replace(string(example(t)), "    scratchMiB: 8192\n", `    scratchMiB: 8192
    gpu:
      count: 2
      models: ["NVIDIA L4", "NVIDIA A100-SXM4-80GB"]
      minMemoryMiB: 16384
      minComputeCapability: "8.0"
`, 1)
	return []byte(body)
}

func TestGPURequestDecodesAndKeepsCPUIdentity(t *testing.T) {
	cpu, err := DecodeJob(bytes.NewReader(example(t)))
	if err != nil {
		t.Fatal(err)
	}
	cpuBytes, cpuHash, err := cpu.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	// Existing jobs must keep their canonical bytes: the field is omitted, not null.
	if bytes.Contains(cpuBytes, []byte(`"gpu"`)) || cpu.Spec.Resources.GPUCount() != 0 {
		t.Fatal("CPU job gained a GPU encoding", string(cpuBytes))
	}
	gpu, err := DecodeJob(bytes.NewReader(gpuExample(t)))
	if err != nil {
		t.Fatal(err)
	}
	if gpu.Spec.Resources.GPUCount() != 2 || gpu.Spec.Resources.GPU.MinMemoryMiB != 16384 {
		t.Fatal("GPU request not decoded", gpu.Spec.Resources.GPU)
	}
	_, gpuHash, err := gpu.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	if gpuHash == cpuHash {
		t.Fatal("GPU request did not change execution identity")
	}
	// Models are an allow-list; reordering must not create a second identity,
	// and Canonical must not reorder the caller's decoded document.
	reordered := strings.Replace(string(gpuExample(t)), `["NVIDIA L4", "NVIDIA A100-SXM4-80GB"]`, `["NVIDIA A100-SXM4-80GB", "NVIDIA L4"]`, 1)
	other, err := DecodeJob(strings.NewReader(reordered))
	if err != nil {
		t.Fatal(err)
	}
	if _, h, _ := other.Canonical(); h != gpuHash {
		t.Fatal("model order changed identity")
	}
	if gpu.Spec.Resources.GPU.Models[0] != "NVIDIA L4" {
		t.Fatal("Canonical mutated the caller's model order")
	}
	schema := publishedSchema(t, "job.schema.json")
	_, document := schemaJSON(t, gpu)
	if err := schema.Validate(document); err != nil {
		t.Fatal("published schema rejected a GPU job", err)
	}
}

func TestGPURequestRejectsAmbiguousOrUnboundedSelectors(t *testing.T) {
	base := string(gpuExample(t))
	for name, input := range map[string]string{
		"zero count":         strings.Replace(base, "count: 2", "count: 0", 1),
		"count overflow":     strings.Replace(base, "count: 2", "count: 17", 1),
		"negative memory":    strings.Replace(base, "minMemoryMiB: 16384", "minMemoryMiB: -1", 1),
		"capability format":  strings.Replace(base, `"8.0"`, `"8"`, 1),
		"capability minor":   strings.Replace(base, `"8.0"`, `"8.10"`, 1),
		"duplicate model":    strings.Replace(base, `"NVIDIA A100-SXM4-80GB"`, `"NVIDIA L4"`, 1),
		"legacy count field": strings.Replace(base, "      count: 2\n", "      gpuCount: 2\n", 1),
		"unknown selector":   strings.Replace(base, "      count: 2\n", "      count: 2\n      fraction: 0.5\n", 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeJob(strings.NewReader(input)); err == nil {
				t.Fatal("invalid GPU request accepted")
			}
		})
	}
}

func TestComputeCapabilityValue(t *testing.T) {
	for input, want := range map[string]int64{"7.5": 75, "8.0": 80, "9.0": 90, "12.1": 121} {
		if got, ok := ComputeCapabilityValue(input); !ok || got != want {
			t.Fatal(input, got, ok)
		}
	}
	for _, input := range []string{"", "8", "08.0", "8.10", "a.b", "100.0"} {
		if _, ok := ComputeCapabilityValue(input); ok {
			t.Fatal("accepted", input)
		}
	}
}
