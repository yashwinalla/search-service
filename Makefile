.PHONY: help build build-race build-docker test test-int run run-dev tidy dep

# Setup these variables to be used by commands later.
# --------------------------------------------------------------------------------------------------
SERVICE_NAME         := search-service

# look for envrc_example and rename it into .envrc
#include .envrc
include .envrc-local

.EXPORT_ALL_VARIABLES:
GOPRIVATE              = github.com/hivemindd/*
CGO_ENABLED           ?= 0
CGO_CFLAGS             = -g -O2 -Wno-return-local-addr
ENV	                  ?= dev

# Sets a default for make
.DEFAULT_GOAL := help


help:; ## Output help
	@printf "%s/n" /
		"The following targets are available:" /
		""
	@awk 'BEGIN {FS = ":.*?## "} //.%a-zA-Z_-]+:.*?## / {printf "  /033[36m%-15s/033[0m - %s/n", $$1, $$2}' ${MAKEFILE_LIST}

	@printf "%s/n" "" "" /
		"Examples:" /
		"make build" /
		"    build the service"

build: ## Build binary
	go generate ./...
	go build -ldflags="-s -w"

build-docker: ## Build binary
	go generate ./...
	CGO_ENABLED=1 go build -ldflags="-s -w"

build-race: ## Build with race detector turned on.
	go generate ./...
	CGO_ENABLED=1 go build -race -ldflags="-s -w"

test: ## Test all packages
	go test ./...

test-int: ## Test all packages using special tags: make test/int
	go test --tags=integration ./...

unit-tests: ## Run unit tests
	go test -v -cover ./...

run: build
	./search-service

run-local: build
	ENV=local ./search-service

run-dev: build
	ENV=dev ./search-service

mock-gen:
	mockgen -source internal/search/search.go -destination internal/mock/search.go -package mock
	mockgen -source internal/search/repo.go -destination internal/mock/repo.go -package mock

tidy:
	go mod tidy

dep:
	go get -u ./...

oapi-gen:
	find ./swagger/paths/*.yaml -type f ! -name index.yaml -exec cat {} \;  > ./swagger/paths/index.yaml && swagger-cli bundle index.yaml -o autogen_swagger.yaml -t yaml && oapi-codegen --package handlers --generate gin,types,spec autogen_swagger.yaml > handlers/oapi.gen.go && rm -rf ./swagger/paths/index.yaml 

grpc-gen:
	protoc --go_out=${GOPATH}/src --go-grpc_out=${GOPATH}/src   api/v1/search/search.proto
	cp ${GOPATH}/src/github.com/hivemindd/search-service/pkg/searchgrpc/* ${PWD}/pkg/searchgrpc/

gosec:
	gosec --exclude-generated ./...
