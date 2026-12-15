package spec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

type offlineSchemaLoader struct{}

func (offlineSchemaLoader) Load(string) (any, error) {
	return nil, fmt.Errorf("schema reference is not in the checked-in resource set")
}

func publishedSchema(t *testing.T, name string) *jsonschema.Schema {
	t.Helper()
	compiler := jsonschema.NewCompiler()
	// Schema tests must be reproducible offline. Unknown references fail rather
	// than reading arbitrary files or fetching a mutable remote document.
	compiler.UseLoader(offlineSchemaLoader{})
	names := []string{"job.schema.json"}
	if name != "job.schema.json" {
		names = append(names, "sweep.schema.json")
	}
	if name == "local-sweep.schema.json" {
		names = append(names, name)
	}
	for _, resource := range names {
		body, err := os.ReadFile("../../schema/" + resource)
		if err != nil {
			t.Fatal(err)
		}
		document, err := jsonschema.UnmarshalJSON(bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if err := compiler.AddResource("https://dispatch.invalid/schema/"+resource, document); err != nil {
			t.Fatal(err)
		}
	}
	compiled, err := compiler.Compile("https://dispatch.invalid/schema/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return compiled
}

func schemaJSON(t *testing.T, value any) ([]byte, any) {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	document, err := jsonschema.UnmarshalJSON(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	return body, document
}

func TestPublishedJobSchemaMatchesStructuralContract(t *testing.T) {
	schema := publishedSchema(t, "job.schema.json")
	job, err := DecodeJob(bytes.NewReader(example(t)))
	if err != nil {
		t.Fatal(err)
	}
	_, document := schemaJSON(t, job)
	if err := schema.Validate(document); err != nil {
		t.Fatal("published example rejected by job schema", err)
	}
	for name, mutate := range map[string]func(*Job){
		"wrong version":         func(j *Job) { j.APIVersion = "dispatch.dev/v2" },
		"wrong kind":            func(j *Job) { j.Kind = "Sweep" },
		"bad name":              func(j *Job) { j.Metadata.Name = "../escape" },
		"empty image":           func(j *Job) { j.Spec.Image = "" },
		"image whitespace":      func(j *Job) { j.Spec.Image = "bad image" },
		"empty executable":      func(j *Job) { j.Spec.Command[0] = "" },
		"argument count":        func(j *Job) { j.Spec.Args = make([]string, 257) },
		"argument nul":          func(j *Job) { j.Spec.Args = []string{"bad\x00value"} },
		"priority overflow":     func(j *Job) { j.Spec.Priority = 4 },
		"cpu overflow":          func(j *Job) { j.Spec.Resources.CPUMillis = 1_024_001 },
		"zero memory":           func(j *Job) { j.Spec.Resources.MemoryMiB = 0 },
		"scratch overflow":      func(j *Job) { j.Spec.Resources.ScratchMiB = 1_073_741_825 },
		"startup overflow":      func(j *Job) { j.Spec.Timeouts.StartupSeconds = 3601 },
		"execution overflow":    func(j *Job) { j.Spec.Timeouts.ExecutionSeconds = 604801 },
		"finalization overflow": func(j *Job) { j.Spec.Timeouts.FinalizationSeconds = 3601 },
		"grace overflow":        func(j *Job) { j.Spec.TerminationGraceSeconds = 301 },
		"reserved env":          func(j *Job) { j.Spec.Env["DISPATCH_JOB_ID"] = "forged" },
		"env nul":               func(j *Job) { j.Spec.Env["VALUE"] = "bad\x00value" },
		"unknown retry":         func(j *Job) { j.Spec.Retry.On = []string{"APPLICATION_EXIT"} },
		"duplicate retry":       func(j *Job) { j.Spec.Retry.On = []string{"WORKER_LOST", "WORKER_LOST"} },
		"attempt overflow":      func(j *Job) { j.Spec.Retry.MaxAttempts = 11 },
		"host input":            func(j *Job) { j.Spec.Inputs[0].MountPath = "/etc/passwd" },
		"host output":           func(j *Job) { j.Spec.Outputs[0].Path = "/etc/passwd" },
		"output overflow":       func(j *Job) { j.Spec.Outputs[0].MaxBytes = 1<<40 + 1 },
		"host network":          func(j *Job) { j.Spec.Network = "host" },
		"zero gpus":             func(j *Job) { j.Spec.Resources.GPU = &GPURequest{} },
		"nvidia env":            func(j *Job) { j.Spec.Env["NVIDIA_VISIBLE_DEVICES"] = "all" },
		"cuda visibility env":   func(j *Job) { j.Spec.Env["CUDA_VISIBLE_DEVICES"] = "0" },
		"gpu overflow":          func(j *Job) { j.Spec.Resources.GPU = &GPURequest{Count: 17} },
		"gpu capability":        func(j *Job) { j.Spec.Resources.GPU = &GPURequest{Count: 1, MinComputeCapability: "8"} },
		"gpu duplicate model":   func(j *Job) { j.Spec.Resources.GPU = &GPURequest{Count: 1, Models: []string{"NVIDIA L4", "NVIDIA L4"}} },
		"gpu model control":     func(j *Job) { j.Spec.Resources.GPU = &GPURequest{Count: 1, Models: []string{"bad\nmodel"}} },
	} {
		t.Run(name, func(t *testing.T) {
			j, err := DecodeJob(bytes.NewReader(example(t)))
			if err != nil {
				t.Fatal(err)
			}
			mutate(&j)
			body, document := schemaJSON(t, j)
			if schema.Validate(document) == nil {
				t.Fatal("published schema accepted invalid structural input")
			}
			if _, err := DecodeJob(bytes.NewReader(body)); err == nil {
				t.Fatal("structural test no longer matches the runtime contract")
			}
		})
	}
}

func TestPublishedJobSchemaLeavesSemanticAdmissionToRuntime(t *testing.T) {
	schema := publishedSchema(t, "job.schema.json")
	for name, mutate := range map[string]func(*Job){
		"combined argv":          func(j *Job) { j.Spec.Command = []string{"echo", "a"}; j.Spec.Args = make([]string, 255) },
		"utf8 byte count":        func(j *Job) { j.Spec.Env["VALUE"] = strings.Repeat("é", 8192) },
		"path traversal":         func(j *Job) { j.Spec.Outputs[0].Path = "/outputs/../escape" },
		"overlapping paths":      func(j *Job) { j.Spec.Outputs[1].Path = j.Spec.Outputs[0].Path + "/child" },
		"duplicate output names": func(j *Job) { j.Spec.Outputs[1].Name = j.Spec.Outputs[0].Name },
		"inverted backoff":       func(j *Job) { j.Spec.Retry.MaxBackoffSeconds = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			j, err := DecodeJob(bytes.NewReader(example(t)))
			if err != nil {
				t.Fatal(err)
			}
			mutate(&j)
			body, document := schemaJSON(t, j)
			if err := schema.Validate(document); err != nil {
				t.Fatal("fixture no longer isolates a documented semantic check", err)
			}
			if _, err := DecodeJob(bytes.NewReader(body)); err == nil {
				t.Fatal("runtime stopped enforcing a documented semantic check")
			}
		})
	}
}

func TestPublishedJobSchemaDefaultsAndExactFields(t *testing.T) {
	schema := publishedSchema(t, "job.schema.json")
	for _, invalid := range []bool{false, true} {
		job, err := DecodeJob(bytes.NewReader(example(t)))
		if err != nil {
			t.Fatal(err)
		}
		_, document := schemaJSON(t, job)
		root := document.(map[string]any)
		fields := root["spec"].(map[string]any)
		for _, optional := range []string{"priority", "args", "env", "placement", "inputs", "outputs", "terminationGraceSeconds", "network"} {
			delete(fields, optional)
		}
		if invalid {
			fields["Network"] = "disabled"
		}
		body, document := schemaJSON(t, root)
		decoded, err := DecodeJob(bytes.NewReader(body))
		if invalid {
			if schema.Validate(document) == nil || err == nil {
				t.Fatal("schema or decoder accepted wrong-case field")
			}
		} else if err != nil || schema.Validate(document) != nil || decoded.Spec.Network != "disabled" || decoded.Spec.TerminationGraceSeconds != 0 {
			t.Fatal("schema changed existing omission/default behavior", err)
		}
	}
	for _, replacement := range []string{`null`, `"host"`, `0`} {
		job, err := DecodeJob(bytes.NewReader(example(t)))
		if err != nil {
			t.Fatal(err)
		}
		body, _ := schemaJSON(t, job)
		body = bytes.Replace(body, []byte(`"network":"disabled"`), []byte(`"network":`+replacement), 1)
		document, err := jsonschema.UnmarshalJSON(bytes.NewReader(body))
		if err != nil || schema.Validate(document) == nil {
			t.Fatal("schema accepted invalid network type/value", err)
		}
		if _, err := DecodeJob(bytes.NewReader(body)); err == nil {
			t.Fatal("invalid network fixture no longer matches runtime")
		}
	}
	job, err := DecodeJob(bytes.NewReader(example(t)))
	if err != nil {
		t.Fatal(err)
	}
	job.Spec.Network = ""
	body, document := schemaJSON(t, job)
	decoded, err := DecodeJob(bytes.NewReader(body))
	if err != nil || schema.Validate(document) != nil || decoded.Spec.Network != "disabled" {
		t.Fatal("schema rejected the existing empty-network default", err)
	}
}

func TestPublishedJobSchemaCoversEveryTypedField(t *testing.T) {
	body, err := os.ReadFile("../../schema/job.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(body, &root); err != nil {
		t.Fatal(err)
	}
	var visit func(reflect.Type, map[string]any)
	visit = func(kind reflect.Type, node map[string]any) {
		t.Helper()
		if reference, ok := node["$ref"].(string); ok {
			key, found := strings.CutPrefix(reference, "#/$defs/")
			if !found {
				t.Fatal("field parity requires a local checked-in definition")
			}
			node, _ = root["$defs"].(map[string]any)[key].(map[string]any)
		}
		switch kind.Kind() {
		case reflect.Slice:
			item, _ := node["items"].(map[string]any)
			visit(kind.Elem(), item)
		case reflect.Struct:
			properties, _ := node["properties"].(map[string]any)
			if node["additionalProperties"] != false || len(properties) != kind.NumField() {
				t.Fatalf("schema fields/closure drifted from %s", kind.Name())
			}
			for index := 0; index < kind.NumField(); index++ {
				field := kind.Field(index)
				name := strings.Split(field.Tag.Get("json"), ",")[0]
				child, ok := properties[name].(map[string]any)
				if !ok {
					t.Fatalf("schema omitted %s.%s", kind.Name(), name)
				}
				visit(field.Type, child)
			}
		}
	}
	visit(reflect.TypeOf(Job{}), root)
}
