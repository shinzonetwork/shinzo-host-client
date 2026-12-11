.PHONY: build build-playground start deps-playground lint lint-fix
VERSION := $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
# The SDK links defradb.rs's libffi; set these in the env to its header and library dirs.
export CGO_CFLAGS CGO_LDFLAGS

build:
	go build -ldflags "-X github.com/shinzonetwork/shinzo-host-client/config.Version=$(VERSION)" -o bin/host ./cmd/

build-staging:
	go build -ldflags "-X main.version=$(VERSION)" -o bin/staging/host ./cmd/host/

build-playground: deps-playground
	go generate -tags hostplayground ./playground
	go build -tags hostplayground -ldflags "-X github.com/shinzonetwork/shinzo-host-client/config.Version=$(VERSION)" -o ./bin/host ./cmd/

start:
	./bin/host

start-staging:
	./bin/staging/host

# Download playground static assets
deps-playground:
	cd playground && go generate .

lint:
	@echo "🔍 Running golangci-lint..."
	@golangci-lint run ./...

lint-fix:
	@echo "🔧 Running golangci-lint with auto-fix..."
	@golangci-lint run --fix ./...
