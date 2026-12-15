GO ?= go
GOLANGCI_LINT ?= golangci-lint
GOLANGCI_LINT_VERSION := v2.15.0
CONTROLLER_GEN_VERSION := v0.22.0
TOOLS_DIR := $(CURDIR)/bin
CONTROLLER_GEN := $(TOOLS_DIR)/controller-gen-$(CONTROLLER_GEN_VERSION)

.PHONY: build fmt vet test test-docs test-chart test-chart-install lint test-integration test-api test-e2e test-durable test-operational worker-images test-images image generate install-lint build-chart-package

build:
	$(GO) build -trimpath -o bin/orchestrator ./cmd/orchestrator
	$(GO) build -trimpath -o bin/mao-workspace ./cmd/mao-workspace

test-durable: test-integration

fmt:
	$(GOLANGCI_LINT) fmt ./...

vet:
	$(GO) vet ./...

test: test-docs
	USE_EXISTING_CLUSTER=false KUBEBUILDER_ASSETS= $(GO) test -race ./...

test-docs:
	python3 -B -m unittest discover -s hack -p 'test_*.py'

test-chart:
	helm lint charts/managed-agent-orchestrator -f test/chartjourney/values.yaml
	python3 -B hack/test-chart.py

build-chart-package:
	@test -n "$(VERSION)" || { echo "Set VERSION" >&2; exit 1; }
	hack/package-release.sh "$(VERSION)" dist/release

test-chart-install:
	bash hack/test-chart-install.sh

lint:
	$(GOLANGCI_LINT) run ./...

test-integration:
	./hack/test-integration.sh

test-e2e:
	./hack/test-durable-workspace.sh

test-operational:
	./hack/test-operational.sh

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
