package main

import (
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/YZCUS/rtb-service-core/internal/server"
)

func main() {
	redisAddr := getEnv("REDIS_ADDR", "localhost:6380")
	grpcPort := getEnv("GRPC_PORT", "50051")
	httpPort := getEnv("HTTP_PORT", "8080")

	srv := server.NewBiddingServer(redisAddr)
	srv.Start()
	defer srv.Stop()

	// Start gRPC listener
	lis, err := net.Listen("tcp", ":"+grpcPort)
	if err != nil {
		log.Fatalf("Failed to listen on port %s: %v", grpcPort, err)
	}

	log.Printf("gRPC server listening on :%s", grpcPort)

	// Simple HTTP server for health checks and stats
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	})

	http.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		stats := srv.Stats()
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"processed":` + itoa(stats.Processed) +
			`,"success":` + itoa(stats.Success) +
			`,"dropped":` + itoa(stats.Dropped) +
			`,"queue_len":` + itoa(int64(stats.QueueLen)) + `}`))
	})

	go func() {
		log.Printf("HTTP server listening on :%s", httpPort)
		if err := http.ListenAndServe(":"+httpPort, nil); err != nil {
			log.Printf("HTTP server error: %v", err)
		}
	}()

	// Graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-quit
		log.Println("Shutting down...")
		lis.Close()
	}()

	// Note: In production, you would register the gRPC service here
	// grpcServer := grpc.NewServer()
	// pb.RegisterBiddingServiceServer(grpcServer, srv)
	// grpcServer.Serve(lis)

	log.Println("Server started. Press Ctrl+C to exit.")
	log.Printf("  gRPC: localhost:%s", grpcPort)
	log.Printf("  HTTP: localhost:%s/health, localhost:%s/stats", httpPort, httpPort)

	// Wait for shutdown signal
	<-quit
	log.Println("Server exited")
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func itoa(n int64) string {
	return string(rune(n)) // Simple conversion for demo
}
