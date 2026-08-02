package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/YZCUS/rtb-service-core/internal/bidprocessor"
	"google.golang.org/grpc"
)

type fakeServiceStatus struct {
	readyErr error
	stats    bidprocessor.Stats
}

type statsPayload struct {
	Processed int64 `json:"processed"`
	Success   int64 `json:"success"`
	Dropped   int64 `json:"dropped"`
	QueueLen  int   `json:"queue_len"`
}

type blockingShutdownService struct {
	started chan struct{}
	release chan struct{}
}

func (s *blockingShutdownService) BeginShutdown() {
	close(s.started)
	<-s.release
}

func (f fakeServiceStatus) Ready(context.Context) error {
	return f.readyErr
}

func (f fakeServiceStatus) Stats() bidprocessor.Stats {
	return f.stats
}

func TestStatsHandlerReturnsValidJSON(t *testing.T) {
	handler := newHTTPHandler(fakeServiceStatus{
		stats: bidprocessor.Stats{
			Processed: 12,
			Success:   9,
			Dropped:   2,
			QueueLen:  1,
		},
	})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/stats", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}
	if !json.Valid(recorder.Body.Bytes()) {
		t.Fatalf("expected valid JSON, got %q", recorder.Body.String())
	}

	var got statsPayload
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	want := statsPayload{Processed: 12, Success: 9, Dropped: 2, QueueLen: 1}
	if got != want {
		t.Fatalf("unexpected stats: got %+v, want %+v", got, want)
	}
}

func TestHealthHandlerReflectsRedisReadiness(t *testing.T) {
	tests := []struct {
		name       string
		readyErr   error
		wantStatus int
	}{
		{name: "ready", wantStatus: http.StatusOK},
		{name: "unavailable", readyErr: errors.New("redis unavailable"), wantStatus: http.StatusServiceUnavailable},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handler := newHTTPHandler(fakeServiceStatus{readyErr: test.readyErr})
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/health", nil))

			if recorder.Code != test.wantStatus {
				t.Fatalf("expected status %d, got %d", test.wantStatus, recorder.Code)
			}
			if !json.Valid(recorder.Body.Bytes()) {
				t.Fatalf("expected valid JSON, got %q", recorder.Body.String())
			}
		})
	}
}

func TestRunStopsAfterSingleCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- run(ctx, config{
			RedisAddr:      "127.0.0.1:6380",
			ListenAddr:     "127.0.0.1",
			GRPCPort:       "0",
			HTTPPort:       "0",
			ShutdownPeriod: time.Second,
		})
	}()

	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned an error after cancellation: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server did not stop after one cancellation")
	}
}

func TestShutdownServersBeginsDrainingBeforeStoppingTransports(t *testing.T) {
	service := &blockingShutdownService{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	done := make(chan error, 1)

	go func() {
		done <- shutdownServers(
			context.Background(),
			service,
			grpc.NewServer(),
			&http.Server{},
		)
	}()

	select {
	case <-service.started:
	case <-time.After(time.Second):
		t.Fatal("shutdown did not begin service draining")
	}

	select {
	case err := <-done:
		t.Fatalf("transport shutdown started before the drain gate completed: %v", err)
	default:
	}

	close(service.release)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shutdownServers returned an error: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("shutdownServers did not finish")
	}
}

func TestGetEnvUsesFallbackForBlankValue(t *testing.T) {
	t.Setenv("RTB_TEST_ENV", "   ")
	if got := getEnv("RTB_TEST_ENV", "127.0.0.1"); got != "127.0.0.1" {
		t.Fatalf("expected fallback for blank environment value, got %q", got)
	}

	t.Setenv("RTB_TEST_ENV", "0.0.0.0")
	if got := getEnv("RTB_TEST_ENV", "127.0.0.1"); got != "0.0.0.0" {
		t.Fatalf("expected explicit non-empty value, got %q", got)
	}
}
