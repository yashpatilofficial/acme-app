SHELL := /bin/bash
VERSION ?= dev-$(shell git rev-parse --short HEAD 2>/dev/null || echo local)

.PHONY: test test-short lint build images run-api

test:           ## unit + integration (needs Docker)
	go test -race -count=1 ./...

test-short:     ## unit tests only
	go test -race -count=1 -short ./...

lint:
	golangci-lint run

build:
	go build ./...

images:         ## local images for the k3d cluster
	for s in acme-api acme-worker; do docker build --build-arg SERVICE=$$s -t $$s:$(VERSION) .; done
