.PHONY: build test race10 bench integration demo vet fmt all

all: fmt vet build race10

build:
	go build ./...

vet:
	go vet ./...
	go vet -tags integration ./...

fmt:
	gofmt -l -w .

test:
	go test -race ./...

# Requirement from the brief: deterministic under the race detector, 10 runs.
race10:
	go test -race -count=10 ./...

bench:
	go test -run '^$$' -bench . -benchmem ./docproc

# Real PostgreSQL. Uses DOCPROC_PG_DSN if set, otherwise an embedded PostgreSQL 16.
integration:
	go test -race -count=1 -tags integration ./pgrepo/...

demo:
	go run ./cmd/demo -docs 30 -fail-rate 0.4 -dup-rate 0.3
