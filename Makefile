# Set the shell to bash always
SHELL := /bin/bash

REPO ?= ghcr.io/krateo-platformops/cmp-usage-collector
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
CHART := helm/cmp-usage-collector

.PHONY: help
help: ## print this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-14s\033[0m %s\n", $$1, $$2}'

.PHONY: build
build: ## build all packages
	go build ./...

.PHONY: test
test: ## run unit tests (fake OpenStack, fake showback, fake child API)
	go test -race -count=1 -cover ./...

.PHONY: lint
lint: ## gofmt + go vet
	test -z "$$(gofmt -l . | tee /dev/stderr)"
	go vet ./...

.PHONY: chart
chart: ## lint and render the chart (version placeholder stamped in a copy)
	@set -euo pipefail; tmp=$$(mktemp -d); cp -r $(CHART) $$tmp/; \
	  sed -i.bak 's/CHART_VERSION/0.0.0/g' $$tmp/cmp-usage-collector/Chart.yaml $$tmp/cmp-usage-collector/values.yaml; \
	  helm lint $$tmp/cmp-usage-collector --set showback.url=http://showback.krateo-system.svc:8080 --set health.clickhouse.existingSecret=clickhouse-usage-collector-credentials; \
	  helm template t $$tmp/cmp-usage-collector --set showback.url=http://showback.krateo-system.svc:8080 --set health.clickhouse.existingSecret=clickhouse-usage-collector-credentials >/dev/null; \
	  rm -rf $$tmp

.PHONY: e2e-kind
e2e-kind: ## the kind proof: real vcluster 0.36, showback 0.1.3, ClickHouse 26.8, fake OpenStack in the children
	bash hack/kind/e2e-kind.sh

.PHONY: e2e-handover
e2e-handover: ## the kind proof of a rollout across a window boundary (run inside ONE heavy.sh call)
	bash hack/kind/e2e-handover.sh

.PHONY: e2e-child-reader
e2e-child-reader: ## the kind proof of the child reader (run inside ONE heavy.sh call)
	bash hack/kind/e2e-child-reader.sh

.PHONY: image
image: ## build the container image (CI builds and pushes it on a semver tag; do not push by hand)
	docker build --build-arg VERSION=$(VERSION) -t $(REPO):$(VERSION) .

.PHONY: run
run: ## run the collector locally against the current kubeconfig
	go run main.go -debug
