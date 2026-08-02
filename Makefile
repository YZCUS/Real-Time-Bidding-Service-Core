MODULE := github.com/YZCUS/rtb-service-core
TOOLS_DIR := $(CURDIR)/bin
PROTOC_GEN_GO_VERSION := v1.34.2
PROTOC_GEN_GO_GRPC_VERSION := v1.4.0
PROTOC_GEN_GO := $(TOOLS_DIR)/protoc-gen-go
PROTOC_GEN_GO_GRPC := $(TOOLS_DIR)/protoc-gen-go-grpc
SERVER_BIN := $(TOOLS_DIR)/rtb-server

.PHONY: tools proto proto-check build run demo test test-race verify bench \
	docker-up docker-down clean

# Install pinned Go protobuf generators locally.
tools: $(PROTOC_GEN_GO) $(PROTOC_GEN_GO_GRPC)

$(PROTOC_GEN_GO):
	mkdir -p $(TOOLS_DIR)
	GOBIN=$(TOOLS_DIR) go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)

$(PROTOC_GEN_GO_GRPC):
	mkdir -p $(TOOLS_DIR)
	GOBIN=$(TOOLS_DIR) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

# Generate protobuf and gRPC code at the go_package path.
proto: tools
	PATH="$(TOOLS_DIR):$$PATH" protoc \
		--go_out=. --go_opt=module=$(MODULE) \
		--go-grpc_out=. --go-grpc_opt=module=$(MODULE) \
		proto/bidding/bidding.proto

proto-check: proto
	git diff --exit-code -- internal/proto/bidding

build:
	mkdir -p $(TOOLS_DIR)
	go build -o $(SERVER_BIN) ./cmd/server

# Start Redis, wait for readiness, then run the API server.
run: docker-up build
	$(SERVER_BIN)

# Run the streaming interview client against a running server.
demo:
	@go run ./cmd/demo

test: docker-up
	go test ./... -cover

test-race: docker-up
	go test -race ./...

verify: test-race
	go vet ./...

bench: docker-up
	go test ./internal/bidprocessor -run '^$$' -bench=. -benchmem -benchtime=5s

docker-up:
	@docker compose --progress quiet up -d --wait

docker-down:
	docker compose down

clean:
	go clean -testcache
