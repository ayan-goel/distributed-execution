package spec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestPublishedSweepSchemasKeepLocalFilesOutOfServer(t *testing.T) {
	server := publishedSchema(t, "sweep.schema.json")
	local := publishedSchema(t, "local-sweep.schema.json")
	sweep := sweepExample(t)
	body, document := schemaJSON(t, sweep)
	if server.Validate(document) != nil || local.Validate(document) != nil {
		t.Fatal("published sweep schemas rejected the embedded template form")
	}
	if _, err := DecodeLocalSweep(bytes.NewReader(body), nil); err != nil {
		t.Fatal(err)
	}
	root := document.(map[string]any)
	fields := root["spec"].(map[string]any)
	fields["jobTemplateFile"] = ""
	body, document = schemaJSON(t, root)
	if local.Validate(document) != nil || server.Validate(document) == nil {
		t.Fatal("schema changed empty local-reference compatibility or admitted a server path field")
	}
	if _, err := DecodeLocalSweep(bytes.NewReader(body), nil); err != nil {
		t.Fatal("empty local filename beside an embedded template changed behavior", err)
	}
	fields["jobTemplateFile"] = "job.yaml"
	_, document = schemaJSON(t, root)
	if local.Validate(document) == nil {
		t.Fatal("local schema accepted two effective template sources")
	}
	delete(fields, "jobTemplate")
	body, document = schemaJSON(t, root)
	if local.Validate(document) != nil || server.Validate(document) == nil {
		t.Fatal("local file reference crossed the server schema boundary")
	}
	loaded := 0
	if _, err := DecodeLocalSweep(bytes.NewReader(body), func(path string) (Job, error) {
		loaded++
		if path != "job.yaml" {
			t.Fatal("local reference was rewritten")
		}
		return sweep.Spec.JobTemplate, nil
	}); err != nil || loaded != 1 {
		t.Fatal("local schema no longer matches actual template loading", loaded, err)
	}
	if _, err := DecodeSweep(bytes.NewReader(body)); err == nil {
		t.Fatal("server decoder accepted a local filesystem reference")
	}
	fields["jobTemplateFile"] = ""
	_, document = schemaJSON(t, root)
	if local.Validate(document) == nil {
		t.Fatal("empty filename without a template was accepted")
	}
	fixture, err := os.ReadFile("../../schema/examples/sweep.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var example any
	if err := yaml.Unmarshal(fixture, &example); err != nil {
		t.Fatal(err)
	}
	_, document = schemaJSON(t, example)
	if local.Validate(document) != nil || server.Validate(document) == nil {
		t.Fatal("published local sweep example has the wrong schema boundary")
	}
}

func TestPublishedSweepSchemasMatchStructuralPolicy(t *testing.T) {
	for _, name := range []string{"sweep.schema.json", "local-sweep.schema.json"} {
		schema := publishedSchema(t, name)
		for label, mutate := range map[string]func(*Sweep){
			"zero concurrency":   func(s *Sweep) { s.Spec.MaxConcurrent = 0 },
			"excess concurrency": func(s *Sweep) { s.Spec.MaxConcurrent = 1001 },
			"empty matrix":       func(s *Sweep) { s.Spec.Matrix = map[string][]string{} },
			"empty dimension":    func(s *Sweep) { s.Spec.Matrix["SEED"] = []string{} },
			"reserved dimension": func(s *Sweep) { s.Spec.Matrix["DISPATCH_JOB_ID"] = []string{"forged"} },
			"excess dimensions": func(s *Sweep) {
				s.Spec.Matrix = map[string][]string{}
				for i := range 33 {
					s.Spec.Matrix[fmt.Sprintf("D%d", i)] = []string{"1"}
				}
			},
			"excess values":                  func(s *Sweep) { s.Spec.Matrix["SEED"] = make([]string, 1001) },
			"nul value":                      func(s *Sweep) { s.Spec.Matrix["SEED"] = []string{"1\x00"} },
			"bad embedded job":               func(s *Sweep) { s.Spec.JobTemplate.Spec.Priority = 4 },
			"cancellation without fail-fast": func(s *Sweep) { s.Spec.CancelRunningOnFailure = true },
		} {
			t.Run(name+"/"+label, func(t *testing.T) {
				s := sweepExample(t)
				mutate(&s)
				body, document := schemaJSON(t, s)
				if schema.Validate(document) == nil {
					t.Fatal("published sweep schema admitted invalid structure/policy")
				}
				if _, err := DecodeSweep(bytes.NewReader(body)); err == nil {
					t.Fatal("negative schema fixture no longer matches runtime")
				}
			})
		}
		// Repeated values intentionally produce distinct children; neither schema
		// may turn the matrix into a set or require the default-false flags.
		s := sweepExample(t)
		s.Spec.Matrix["SEED"] = []string{"1", "1"}
		_, document := schemaJSON(t, s)
		fields := document.(map[string]any)["spec"].(map[string]any)
		delete(fields, "failFast")
		delete(fields, "cancelRunningOnFailure")
		body, encoded := schemaJSON(t, document)
		decoded, err := DecodeSweep(bytes.NewReader(body))
		if err != nil || schema.Validate(encoded) != nil {
			t.Fatal("schema changed repeated values or optional failure flags", err)
		}
		if children, err := decoded.Expand(); err != nil || len(children) != 18 {
			t.Fatal("repeated parameter values no longer retain child identity", err)
		}
		fields["cancelRunningOnFailure"] = true
		_, encoded = schemaJSON(t, document)
		if schema.Validate(encoded) == nil {
			t.Fatal("missing failFast satisfied cancellation policy")
		}
		fields["failFast"] = true
		_, encoded = schemaJSON(t, document)
		if err := schema.Validate(encoded); err != nil {
			t.Fatal("valid fail-fast cancellation policy rejected", err)
		}
	}
}

func TestPublishedSweepSchemasPreserveSemanticRuntimeChecks(t *testing.T) {
	for _, name := range []string{"sweep.schema.json", "local-sweep.schema.json"} {
		schema := publishedSchema(t, name)
		for label, mutate := range map[string]func(*Sweep){
			"different projects": func(s *Sweep) { s.Spec.JobTemplate.Metadata.Project = "other" },
			"product bound":      func(s *Sweep) { s.Spec.Matrix = map[string][]string{"A": make([]string, 32), "B": make([]string, 32)} },
			"expanded bytes": func(s *Sweep) {
				s.Spec.JobTemplate.Spec.Env = map[string]string{"PAD_A": strings.Repeat("x", 8192), "PAD_B": strings.Repeat("x", 8192)}
				s.Spec.Matrix = map[string][]string{"SEED": make([]string, 1000)}
			},
			"matrix utf8 bytes": func(s *Sweep) { s.Spec.Matrix["SEED"] = []string{strings.Repeat("é", 8192)} },
		} {
			t.Run(name+"/"+label, func(t *testing.T) {
				s := sweepExample(t)
				mutate(&s)
				body, document := schemaJSON(t, s)
				if err := schema.Validate(document); err != nil {
					t.Fatal("fixture no longer isolates a documented runtime check", err)
				}
				if _, err := DecodeSweep(bytes.NewReader(body)); err == nil {
					t.Fatal("runtime stopped enforcing a semantic sweep limit")
				}
			})
		}
	}
}

func TestPublishedServerSweepSchemaHasExactFields(t *testing.T) {
	body, err := os.ReadFile("../../schema/sweep.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var root map[string]any
	if err := json.Unmarshal(body, &root); err != nil {
		t.Fatal(err)
	}
	properties := root["properties"].(map[string]any)
	fields := properties["spec"].(map[string]any)
	for _, pair := range []struct {
		kind reflect.Type
		node map[string]any
	}{{reflect.TypeOf(Sweep{}), root}, {reflect.TypeOf(SweepSpec{}), fields}} {
		properties := pair.node["properties"].(map[string]any)
		if pair.node["additionalProperties"] != false || len(properties) != pair.kind.NumField() {
			t.Fatal("server sweep schema field set/closure drifted", pair.kind.Name())
		}
		for index := 0; index < pair.kind.NumField(); index++ {
			name := strings.Split(pair.kind.Field(index).Tag.Get("json"), ",")[0]
			if _, ok := properties[name]; !ok {
				t.Fatal("server sweep schema omitted typed field", name)
			}
		}
	}
}
