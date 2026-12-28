GO ?= go
GOLANGCI_LINT ?= golangci-lint
GOLANGCI_LINT_VERSION := v2.15.0
CONTROLLER_GEN_VERSION := v0.22.0
TOOLS_DIR := $(CURDIR)/bin
CONTROLLER_GEN := $(TOOLS_DIR)/controller-gen-$(CONTROLLER_GEN_VERSION)

.PHONY: build fmt vet test test-chart test-chart-install lint test-integration test-api test-e2e test-operational worker-images test-images image generate install-lint

build:
	$(GO) build -trimpath -o bin/orchestrator ./cmd/orchestrator
	$(GO) build -trimpath -o bin/mao-workspace ./cmd/mao-workspace

fmt:
	$(GOLANGCI_LINT) fmt ./...

vet:
	$(GO) vet ./...

test:
	python3 -B -m unittest discover -s hack -p 'test_*.py'
	USE_EXISTING_CLUSTER=false KUBEBUILDER_ASSETS= $(GO) test -race ./...

test-chart:
	helm lint charts/managed-agent-orchestrator -f test/chartjourney/values.yaml
	python3 -B hack/test-chart.py

test-chart-install:
	bash hack/test-chart-install.sh

lint:
	$(GOLANGCI_LINT) run ./...

test-integration: check-tlc
	TLA_JAR="$(abspath $(TLA_JAR))" ./hack/test-integration.sh

test-e2e:
	./hack/test-operational.sh --workspace-only

test-operational: check-tlc
	TLA_JAR="$(abspath $(TLA_JAR))" ./hack/test-operational.sh

worker-images:
	./hack/build-images.sh

test-images:
	./hack/test-images.sh

image:
	@test -n "$(BUILD_VERSION)" || { printf '%s\n' 'Set BUILD_VERSION to the immutable source revision.' >&2; exit 1; }
	@test -n "$(IMAGE)" || { printf '%s\n' 'Set IMAGE to the orchestrator image tag.' >&2; exit 1; }
	docker build --build-arg BUILD_VERSION="$(BUILD_VERSION)" -t "$(IMAGE)" .

test-api:
	@test -n "$$KUBEBUILDER_ASSETS" || { printf '%s\n' 'Set KUBEBUILDER_ASSETS to a disposable Kubernetes API server and etcd bundle.' >&2; exit 1; }
	USE_EXISTING_CLUSTER=false $(GO) test -count=1 -race ./internal/kube -run '^TestCatalogAdmissionAndResolve$$'

$(CONTROLLER_GEN):
	mkdir -p "$(TOOLS_DIR)"
	GOBIN="$(TOOLS_DIR)" $(GO) install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION)
	mv "$(TOOLS_DIR)/controller-gen" "$@"

generate: $(CONTROLLER_GEN)
	"$(CONTROLLER_GEN)" object paths=./api/...
	"$(CONTROLLER_GEN)" crd paths=./api/... output:crd:artifacts:config=config/crd/bases

install-lint:
	mkdir -p "$(TOOLS_DIR)"
	GOBIN="$(TOOLS_DIR)" $(GO) install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(GOLANGCI_LINT_VERSION)

.PHONY: test-formal
# The upstream v1.8.0 asset has been rebuilt. Keep verified builds in separate cache files.
TLA_SHA256 := 660e7b331afbf57249801377f8352d12d953c838bf94e1dedd6b4c42bc6766c8
TLA_JAR ?= $(TOOLS_DIR)/tla2tools-1.8.0-$(TLA_SHA256).jar

$(TLA_JAR):
	@mkdir -p "$(@D)"
	@set -e; tmp=$$(mktemp "$@.XXXXXX"); trap 'rm -f "$$tmp"' EXIT; \
	curl -fsSL --retry 3 https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar -o "$$tmp"; \
	printf '%s  %s\n' "$(TLA_SHA256)" "$$tmp" | shasum -a 256 -c - >&2; mv "$$tmp" "$@"

.PHONY: check-tlc tlc-path
check-tlc: $(TLA_JAR)
	@java -version >/dev/null 2>&1 || { echo "Java is required for TLC" >&2; exit 1; }
	@printf '%s  %s\n' "$(TLA_SHA256)" "$(TLA_JAR)" | shasum -a 256 -c - >&2

tlc-path: check-tlc
	@printf '%s\n' "$(abspath $(TLA_JAR))"

test-formal: check-tlc
	TLA_JAR="$(abspath $(TLA_JAR))" $(GO) test -tags=formal -race -count=1 -vet=all -v -run '^TestFormal' ./internal/temporalstate ./internal/task ./internal/workflow ./internal/coordination ./test/formal

.PHONY: replay-traces
replay-traces: check-tlc
	@test -n "$(TEMPORAL_EVIDENCE_DIR)" && test -n "$(MAO_OPERATIONAL_EVIDENCE)" || { echo "Set TEMPORAL_EVIDENCE_DIR and MAO_OPERATIONAL_EVIDENCE"; exit 1; }
	TEMPORAL_EVIDENCE_DIR="$(abspath $(TEMPORAL_EVIDENCE_DIR))" MAO_OPERATIONAL_EVIDENCE="$(abspath $(MAO_OPERATIONAL_EVIDENCE))" \
	TLA_JAR="$(abspath $(TLA_JAR))" $(GO) test -tags=formal -count=1 -v -run '^TestReplayRecovery$$' ./test/formal
