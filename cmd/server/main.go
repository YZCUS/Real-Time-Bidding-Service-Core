package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/YZCUS/rtb-service-core/internal/bidprocessor"
	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
	"github.com/YZCUS/rtb-service-core/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"
)

const (
	defaultShutdownTimeout = 5 * time.Second
	maxGRPCRequestBytes    = 4 << 10
)

type config struct {
	RedisAddr      string
	ListenAddr     string
	GRPCPort       string
	HTTPPort       string
	ShutdownPeriod time.Duration
}

type serviceStatus interface {
	Ready(context.Context) error
	Stats() bidprocessor.Stats
}

type shutdownService interface {
	BeginShutdown()
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, loadConfig()); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}

func run(ctx context.Context, cfg config) error {
	srv, err := server.NewBiddingServer(cfg.RedisAddr)
	if err != nil {
		return err
	}
	defer srv.Stop()

	grpcAddr := net.JoinHostPort(cfg.ListenAddr, cfg.GRPCPort)
	grpcListener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return fmt.Errorf("listen for gRPC on %s: %w", grpcAddr, err)
	}
	defer grpcListener.Close()

	httpAddr := net.JoinHostPort(cfg.ListenAddr, cfg.HTTPPort)
	httpListener, err := net.Listen("tcp", httpAddr)
	if err != nil {
		return fmt.Errorf("listen for HTTP on %s: %w", httpAddr, err)
	}
	defer httpListener.Close()

	srv.Start()

	// The current schema is small; rejecting oversized messages prevents a
	// client from filling the bounded queue with multi-megabyte requests.
	grpcServer := grpc.NewServer(grpc.MaxRecvMsgSize(maxGRPCRequestBytes))
	pb.RegisterBiddingServiceServer(grpcServer, srv)
	reflection.Register(grpcServer)

	httpServer := &http.Server{
		Handler:           newHTTPHandler(srv),
		ReadHeaderTimeout: 2 * time.Second,
		IdleTimeout:       30 * time.Second,
	}

	serveErrors := make(chan error, 2)
	go func() {
		if serveErr := grpcServer.Serve(grpcListener); serveErr != nil &&
			!errors.Is(serveErr, grpc.ErrServerStopped) {
			serveErrors <- fmt.Errorf("gRPC server: %w", serveErr)
		}
	}()
	go func() {
		if serveErr := httpServer.Serve(httpListener); serveErr != nil &&
			!errors.Is(serveErr, http.ErrServerClosed) {
			serveErrors <- fmt.Errorf("HTTP server: %w", serveErr)
		}
	}()

	log.Printf("gRPC server listening on %s", grpcAddr)
	log.Printf("HTTP health and stats listening on http://%s", httpAddr)

	var runErr error
	select {
	case <-ctx.Done():
		log.Println("Shutdown requested")
	case runErr = <-serveErrors:
		log.Printf("Server stopped unexpectedly: %v", runErr)
	}

	shutdownPeriod := cfg.ShutdownPeriod
	if shutdownPeriod <= 0 {
		shutdownPeriod = defaultShutdownTimeout
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownPeriod)
	defer cancel()

	if err := shutdownServers(shutdownCtx, srv, grpcServer, httpServer); err != nil && runErr == nil {
		runErr = err
	}
	return runErr
}

func shutdownServers(
	ctx context.Context,
	service shutdownService,
	grpcServer *grpc.Server,
	httpServer *http.Server,
) error {
	service.BeginShutdown()

	httpResult := make(chan error, 1)
	go func() {
		httpResult <- httpServer.Shutdown(ctx)
	}()

	grpcStopped := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(grpcStopped)
	}()

	select {
	case <-grpcStopped:
	case <-ctx.Done():
		grpcServer.Stop()
		<-grpcStopped
	}

	httpErr := <-httpResult
	if httpErr != nil {
		return fmt.Errorf("shut down HTTP server: %w", httpErr)
	}
	return nil
}

func newHTTPHandler(service serviceStatus) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
		defer cancel()
		if err := service.Ready(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}

		stats := service.Stats()
		writeJSON(w, http.StatusOK, struct {
			Processed int64 `json:"processed"`
			Success   int64 `json:"success"`
			Dropped   int64 `json:"dropped"`
			QueueLen  int   `json:"queue_len"`
		}{
			Processed: stats.Processed,
			Success:   stats.Success,
			Dropped:   stats.Dropped,
			QueueLen:  stats.QueueLen,
		})
	})

	return mux
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("encode HTTP response: %v", err)
	}
}

func loadConfig() config {
	return config{
		RedisAddr:      getEnv("REDIS_ADDR", "127.0.0.1:6380"),
		ListenAddr:     getEnv("LISTEN_ADDR", "127.0.0.1"),
		GRPCPort:       getEnv("GRPC_PORT", "50051"),
		HTTPPort:       getEnv("HTTP_PORT", "8080"),
		ShutdownPeriod: defaultShutdownTimeout,
	}
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}
