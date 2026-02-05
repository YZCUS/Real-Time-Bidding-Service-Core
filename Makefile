.PHONY: proto run test bench docker-up docker-down clean

# Generate protobuf code
proto:
	protoc --go_out=. --go-grpc_out=. proto/bidding/bidding.proto

# Run the server
run: docker-up
	go run cmd/server/main.go

# Run tests
test:
	go test ./... -v -cover

# Run benchmarks
bench:
	go test ./internal/bidprocessor -bench=. -benchtime=5s

# Start Redis
docker-up:
	docker-compose up -d

# Stop Redis
docker-down:
	docker-compose down

# Clean generated files
clean:
	rm -rf internal/proto
