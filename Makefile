GO := $(if $(wildcard .tools/go/bin/go),$(CURDIR)/.tools/go/bin/go,go)
GOFMT := $(if $(wildcard .tools/go/bin/gofmt),$(CURDIR)/.tools/go/bin/gofmt,gofmt)
export GOCACHE := $(CURDIR)/.local/go-build
export GOPATH := $(CURDIR)/.local/go
export GOTOOLCHAIN := local
export GO
.DEFAULT_GOAL := build

.PHONY: build test lint smoke integration integration-parallel dist demo bench store-test objectstore-test tools generate protocol-test generate-check dev-up dev-down
dev-up:
	sh scripts/dev.sh up

dev-down:
	sh scripts/dev.sh down

build:
	$(GO) build -trimpath -o bin/dispatch ./cmd/dispatch
	$(GO) build -trimpath -o bin/dispatch-server ./cmd/dispatch-server
	cargo build --workspace --locked

test:
	$(GO) test -race ./...
	cargo test --workspace --locked
	sh scripts/test-protocol.sh

lint:
	test -z "$$($(GOFMT) -l $$(find cmd internal migrations deploy -name '*.go' 2>/dev/null))"
	$(GO) vet ./...
	cargo fmt --all -- --check
	cargo clippy --workspace --all-targets --locked -- -D warnings

smoke:
	sh scripts/smoke.sh

integration:
	sh scripts/test-worker-linux.sh
	sh scripts/test-runtime.sh
	sh scripts/test-schema.sh
	sh scripts/test-objectstore.sh
	sh scripts/test-backup.sh
	sh scripts/test-objectstore.sh sh scripts/test-store.sh

# Same coverage as `integration`, split into concurrent shards with isolated
# fixtures. About 4 minutes on 32 vCPUs instead of 14 serially.
integration-parallel:
	sh scripts/test-integration-parallel.sh

objectstore-test:
	$(GO) test -race -tags integration -count=1 ./internal/objectstore

store-test:
	cargo build -p dispatch-worker --bins --examples --locked
	# Real execution, sweep recovery and retention share the server package budget.
	# Keep their individual fault deadlines while allowing the complete suite to finish.
	$(GO) test -race -tags integration -timeout=20m -count=1 ./internal/store ./internal/admission ./internal/api ./internal/workerapi ./cmd/dispatch-server

# End-to-end local demo: dependencies, server, worker, one job, verified download.
demo:
	sh scripts/demo.sh

# Control-plane benchmarks against a disposable PostgreSQL; see docs/verification/benchmarks.md.
bench:
	sh scripts/bench.sh

# Linux release archive for the host architecture, with SHA256SUMS.
dist:
	sh scripts/dist.sh

tools:
	@if test "$$($(CURDIR)/.tools/bin/protoc-gen-go --version 2>/dev/null)" != 'protoc-gen-go v1.36.11'; then GOBIN=$(CURDIR)/.tools/bin $(GO) install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11; fi
	@if test "$$($(CURDIR)/.tools/bin/protoc-gen-go-grpc --version 2>/dev/null)" != 'protoc-gen-go-grpc 1.6.2'; then GOBIN=$(CURDIR)/.tools/bin $(GO) install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2; fi

generate: tools
	sh scripts/generate-protocol.sh

protocol-test:
	sh scripts/test-protocol.sh

generate-check: tools
	sh scripts/check-generated.sh
