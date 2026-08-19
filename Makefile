BIN     := inference_router
CMD     := ./cmd/inference_router
BUILD   := bin/$(BIN)
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo devel)
LDFLAGS := -ldflags "-X main.version=$(VERSION)"

.PHONY: build test bench vet fmt run clean example

build:
	@mkdir -p bin
	go build $(LDFLAGS) -o $(BUILD) $(CMD)
	@echo "built $(BUILD) ($(VERSION))"

test:
	go test -race -count=1 ./...

bench:
	go test -bench . -benchmem -run '^$$' -benchtime=2s -count=2 ./...

vet:
	go vet ./...
	gofmt -l cmd internal

fmt:
	gofmt -w cmd internal

run:
	go run $(CMD) -config config.yaml

example:
	cp -n config.example.yaml config.yaml || true

clean:
	rm -rf bin