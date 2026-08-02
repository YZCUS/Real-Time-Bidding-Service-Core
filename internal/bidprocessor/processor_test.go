package bidprocessor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YZCUS/rtb-service-core/internal/budgetlimiter"
	bidding "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
	"github.com/go-redis/redis/v8"
)

func setupTestBudget(t *testing.T) *budgetlimiter.Limiter {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6380",
		DB:   2, // Use different DB for processor tests
	})

	if err := rdb.Ping(context.Background()).Err(); err != nil {
		rdb.Close()
		t.Fatalf("Failed to connect to test Redis: %v", err)
	}

	keyPrefix := fmt.Sprintf("processor-test:%d:%s", os.Getpid(), t.Name())
	budget := budgetlimiter.New(rdb, keyPrefix)
	t.Cleanup(func() {
		if err := rdb.Del(context.Background(), keyPrefix+":"+advertiserID).Err(); err != nil {
			t.Errorf("Failed to clean test budget: %v", err)
		}
		if err := rdb.Close(); err != nil {
			t.Errorf("Failed to close test Redis: %v", err)
		}
	})

	return budget
}

type recordingBudget struct {
	mu            sync.Mutex
	costs         []int64
	advertiserIDs []string
	allow         bool
}

func (b *recordingBudget) Allow(ctx context.Context, advertiserID string, cost int64) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	b.costs = append(b.costs, cost)
	b.advertiserIDs = append(b.advertiserIDs, advertiserID)
	return b.allow, nil
}

func (b *recordingBudget) snapshot() ([]int64, []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]int64(nil), b.costs...), append([]string(nil), b.advertiserIDs...)
}

type gatedBudget struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int64
}

func (b *gatedBudget) Allow(ctx context.Context, _ string, _ int64) (bool, error) {
	if b.calls.Add(1) == 1 {
		close(b.started)
		select {
		case <-b.release:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return true, nil
}

type deadlineBudget struct {
	started chan struct{}
	calls   atomic.Int64
}

func (b *deadlineBudget) Allow(ctx context.Context, _ string, _ int64) (bool, error) {
	if b.calls.Add(1) == 1 {
		close(b.started)
	}
	<-ctx.Done()
	return false, ctx.Err()
}

type committedAtDeadlineBudget struct{}

func (b *committedAtDeadlineBudget) Allow(ctx context.Context, _ string, _ int64) (bool, error) {
	<-ctx.Done()
	return true, nil
}

type errorBudget struct {
	err error
}

func (b errorBudget) Allow(context.Context, string, int64) (bool, error) {
	return false, b.err
}

func receiveResponse(t *testing.T, responses <-chan *bidding.BidResponse) *bidding.BidResponse {
	t.Helper()

	select {
	case response, ok := <-responses:
		if !ok {
			t.Fatal("response channel closed without a response")
		}
		return response
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for processor response")
		return nil
	}
}

func assertResponseChannelClosed(t *testing.T, responses <-chan *bidding.BidResponse) {
	t.Helper()

	select {
	case _, ok := <-responses:
		if ok {
			t.Fatal("response channel produced more than one response")
		}
	case <-time.After(time.Second):
		t.Fatal("response channel did not close")
	}
}

func TestProcessor_BasicFlow(t *testing.T) {
	budget := setupTestBudget(t)
	ctx := context.Background()

	// Set advertiser budget
	if err := budget.SetBudget(ctx, "adv-001", 100000); err != nil { // $1000 in cents
		t.Fatalf("SetBudget failed: %v", err)
	}

	config := DefaultConfig()
	config.WorkerCount = 4
	config.BidTimeout = time.Second
	processor := New(budget, config)
	processor.Start()
	defer processor.Stop()

	req := &bidding.BidRequest{
		RequestId:  "req-001",
		AdSlotId:   "slot-1",
		UserId:     "user-1",
		FloorPrice: 1.50,
		Timestamp:  time.Now().Unix(),
	}

	resp := processor.SubmitSync(req)

	if resp.RequestId != req.RequestId {
		t.Errorf("Expected RequestId %s, got %s", req.RequestId, resp.RequestId)
	}

	if resp.Error != "" {
		t.Errorf("Unexpected error: %s", resp.Error)
	}

	if !resp.Won {
		t.Error("Expected Won=true")
	}
	if resp.BidPrice != 1.65 {
		t.Errorf("Expected BidPrice=1.65, got %.2f", resp.BidPrice)
	}

	remaining, err := budget.GetBudget(ctx, "adv-001")
	if err != nil {
		t.Fatalf("GetBudget failed: %v", err)
	}
	if remaining != 99835 {
		t.Errorf("Expected remaining budget 99835, got %d", remaining)
	}
}

func TestProcessor_HighConcurrency(t *testing.T) {
	budget := setupTestBudget(t)
	ctx := context.Background()

	// Set large budget for this test
	const initialBudget = int64(10000000)
	if err := budget.SetBudget(ctx, "adv-001", initialBudget); err != nil {
		t.Fatalf("SetBudget failed: %v", err)
	}

	config := DefaultConfig()
	config.WorkerCount = 50
	config.QueueSize = 5000
	config.BidTimeout = 5 * time.Second
	processor := New(budget, config)
	processor.Start()
	defer processor.Stop()

	var wg sync.WaitGroup
	const requestCount = 1000
	var successCount atomic.Int64
	failures := make(chan string, requestCount)

	start := time.Now()

	for i := 0; i < requestCount; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			req := &bidding.BidRequest{
				RequestId:  fmt.Sprintf("req-%d", idx),
				AdSlotId:   "slot-1",
				FloorPrice: 1.00,
				Timestamp:  time.Now().Unix(),
			}
			resp := processor.SubmitSync(req)
			if resp.Won {
				successCount.Add(1)
			} else {
				failures <- fmt.Sprintf("%s: %s", req.RequestId, resp.Error)
			}
		}(i)
	}

	wg.Wait()
	close(failures)
	elapsed := time.Since(start)

	stats := processor.Stats()
	t.Logf("Processed %d requests in %v", stats.Processed, elapsed)
	t.Logf("Success: %d, Dropped: %d", successCount.Load(), stats.Dropped)

	if len(failures) != 0 {
		for failure := range failures {
			t.Errorf("Unexpected failed response: %s", failure)
			if t.Failed() {
				break
			}
		}
	}
	if got := successCount.Load(); got != requestCount {
		t.Errorf("Expected %d successful responses, got %d", requestCount, got)
	}
	if stats.Processed != requestCount {
		t.Errorf("Expected processed=%d, got %d", requestCount, stats.Processed)
	}
	if stats.Success != requestCount {
		t.Errorf("Expected success=%d, got %d", requestCount, stats.Success)
	}
	if stats.Dropped != 0 {
		t.Errorf("Expected dropped=0, got %d", stats.Dropped)
	}
	if stats.QueueLen != 0 {
		t.Errorf("Expected an empty queue, got %d", stats.QueueLen)
	}

	remaining, err := budget.GetBudget(ctx, "adv-001")
	if err != nil {
		t.Fatalf("GetBudget failed: %v", err)
	}
	const bidCost = int64(110)
	if want := initialBudget - requestCount*bidCost; remaining != want {
		t.Errorf("Expected remaining budget %d, got %d", want, remaining)
	}

	if elapsed > 5*time.Second {
		t.Errorf("Processing took too long: %v", elapsed)
	}
}

func TestProcessor_QueueFull(t *testing.T) {
	budget := &recordingBudget{allow: true}
	config := Config{
		WorkerCount: 1,
		QueueSize:   2,
		BidTimeout:  time.Second,
	}
	processor := New(budget, config)
	defer processor.Stop()

	first := processor.Submit(&bidding.BidRequest{RequestId: "req-1", AdSlotId: "slot-1"})
	second := processor.Submit(&bidding.BidRequest{RequestId: "req-2", AdSlotId: "slot-1"})
	dropped := receiveResponse(t, processor.Submit(&bidding.BidRequest{
		RequestId: "req-3",
		AdSlotId:  "slot-1",
	}))

	if dropped.Error != "queue full" {
		t.Fatalf("Expected queue full response, got %q", dropped.Error)
	}
	stats := processor.Stats()
	if stats.QueueLen != 2 {
		t.Errorf("Expected queue_len=2, got %d", stats.QueueLen)
	}
	if stats.Dropped != 1 {
		t.Errorf("Expected dropped=1, got %d", stats.Dropped)
	}

	processor.Stop()
	if response := receiveResponse(t, first); response.Error != processorStopped {
		t.Errorf("Expected first queued request to stop, got %q", response.Error)
	}
	if response := receiveResponse(t, second); response.Error != processorStopped {
		t.Errorf("Expected second queued request to stop, got %q", response.Error)
	}
}

func TestProcessor_BidPriceUsesConfigAndRoundsUp(t *testing.T) {
	tests := []struct {
		name             string
		defaultBidCents  int64
		floorPrice       float64
		expectedBidCents int64
	}{
		{
			name:             "configured default is the minimum bid",
			defaultBidCents:  125,
			floorPrice:       0.50,
			expectedBidCents: 125,
		},
		{
			name:             "fractional cent is rounded up",
			defaultBidCents:  100,
			floorPrice:       1.001,
			expectedBidCents: 111,
		},
		{
			name:             "floating point noise does not add a cent",
			defaultBidCents:  100,
			floorPrice:       1.10,
			expectedBidCents: 121,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			budget := &recordingBudget{allow: true}
			config := DefaultConfig()
			config.WorkerCount = 1
			config.DefaultBidCents = tt.defaultBidCents
			config.BidTimeout = time.Second

			processor := New(budget, config)
			processor.Start()
			defer processor.Stop()

			responses := processor.Submit(&bidding.BidRequest{
				RequestId:  "pricing-request",
				AdSlotId:   "slot-1",
				FloorPrice: tt.floorPrice,
			})
			response := receiveResponse(t, responses)
			assertResponseChannelClosed(t, responses)

			if !response.Won || response.Error != "" {
				t.Fatalf("Expected winning response, got won=%t error=%q", response.Won, response.Error)
			}
			if got := int64(math.Round(response.BidPrice * 100)); got != tt.expectedBidCents {
				t.Errorf("Expected bid price %d cents, got %d cents", tt.expectedBidCents, got)
			}

			costs, advertiserIDs := budget.snapshot()
			if len(costs) != 1 || costs[0] != tt.expectedBidCents {
				t.Fatalf("Expected one deduction of %d cents, got %v", tt.expectedBidCents, costs)
			}
			if len(advertiserIDs) != 1 || advertiserIDs[0] != advertiserID {
				t.Fatalf("Expected advertiser %q, got %v", advertiserID, advertiserIDs)
			}
		})
	}
}

func TestProcessor_RejectsInvalidRequests(t *testing.T) {
	tests := []struct {
		name     string
		request  *bidding.BidRequest
		expected string
	}{
		{name: "nil request", request: nil, expected: invalidRequest},
		{
			name:     "missing request id",
			request:  &bidding.BidRequest{AdSlotId: "slot-1"},
			expected: missingRequestID,
		},
		{
			name:     "missing ad slot id",
			request:  &bidding.BidRequest{RequestId: "missing-ad-slot"},
			expected: missingAdSlotID,
		},
		{
			name: "request id too long",
			request: &bidding.BidRequest{
				RequestId: strings.Repeat("r", maxRequestIDBytes+1),
				AdSlotId:  "slot-1",
			},
			expected: requestIDTooLong,
		},
		{
			name: "ad slot id too long",
			request: &bidding.BidRequest{
				RequestId: "long-ad-slot",
				AdSlotId:  strings.Repeat("s", maxAdSlotIDBytes+1),
			},
			expected: adSlotIDTooLong,
		},
		{
			name: "user id too long",
			request: &bidding.BidRequest{
				RequestId: "long-user",
				AdSlotId:  "slot-1",
				UserId:    strings.Repeat("u", maxUserIDBytes+1),
			},
			expected: userIDTooLong,
		},
		{
			name:     "negative floor",
			request:  &bidding.BidRequest{RequestId: "negative", AdSlotId: "slot-1", FloorPrice: -0.01},
			expected: invalidFloorPrice,
		},
		{
			name:     "NaN floor",
			request:  &bidding.BidRequest{RequestId: "nan", AdSlotId: "slot-1", FloorPrice: math.NaN()},
			expected: invalidFloorPrice,
		},
		{
			name:     "positive infinity floor",
			request:  &bidding.BidRequest{RequestId: "positive-infinity", AdSlotId: "slot-1", FloorPrice: math.Inf(1)},
			expected: invalidFloorPrice,
		},
		{
			name:     "negative infinity floor",
			request:  &bidding.BidRequest{RequestId: "negative-infinity", AdSlotId: "slot-1", FloorPrice: math.Inf(-1)},
			expected: invalidFloorPrice,
		},
		{
			name:     "floor overflows cents",
			request:  &bidding.BidRequest{RequestId: "overflow", AdSlotId: "slot-1", FloorPrice: math.MaxFloat64},
			expected: invalidFloorPrice,
		},
	}

	budget := &recordingBudget{allow: true}
	config := DefaultConfig()
	config.WorkerCount = 1
	config.BidTimeout = time.Second
	processor := New(budget, config)
	processor.Start()
	defer processor.Stop()

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			responses := processor.Submit(tt.request)
			response := receiveResponse(t, responses)
			assertResponseChannelClosed(t, responses)
			if response.Error != tt.expected {
				t.Errorf("Expected error %q, got %q", tt.expected, response.Error)
			}
		})
	}

	if costs, _ := budget.snapshot(); len(costs) != 0 {
		t.Fatalf("Invalid requests must not deduct budget, got costs %v", costs)
	}
}

func TestProcessor_SubmitContextCancellationSkipsQueuedDeduction(t *testing.T) {
	budget := &gatedBudget{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	config := DefaultConfig()
	config.WorkerCount = 1
	config.QueueSize = 2
	config.BidTimeout = time.Second
	processor := New(budget, config)
	processor.Start()
	defer processor.Stop()

	first := processor.Submit(&bidding.BidRequest{
		RequestId:  "first",
		AdSlotId:   "slot-1",
		FloorPrice: 1,
	})
	<-budget.started

	ctx, cancel := context.WithCancel(context.Background())
	second := processor.SubmitContext(ctx, &bidding.BidRequest{
		RequestId:  "second",
		AdSlotId:   "slot-1",
		FloorPrice: 1,
	})
	cancel()
	close(budget.release)

	if response := receiveResponse(t, first); !response.Won {
		t.Fatalf("Expected first request to win, got error %q", response.Error)
	}
	if response := receiveResponse(t, second); response.Error != context.Canceled.Error() {
		t.Fatalf("Expected canceled response, got %q", response.Error)
	}
	if calls := budget.calls.Load(); calls != 1 {
		t.Fatalf("Canceled queued request must not reach budget, got %d calls", calls)
	}
}

func TestProcessor_QueuedDeadlineRespondsWithoutWorker(t *testing.T) {
	budget := &recordingBudget{allow: true}
	config := DefaultConfig()
	config.WorkerCount = 1
	config.BidTimeout = 20 * time.Millisecond
	processor := New(budget, config)
	defer processor.Stop()

	start := time.Now()
	responseCh := processor.Submit(&bidding.BidRequest{
		RequestId:  "queued-timeout",
		AdSlotId:   "slot-1",
		FloorPrice: 1,
	})
	response := receiveResponse(t, responseCh)

	if response.Error != bidTimedOut {
		t.Fatalf("Expected queued request to time out, got %q", response.Error)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Queued timeout took too long: %v", elapsed)
	}
	if costs, _ := budget.snapshot(); len(costs) != 0 {
		t.Fatalf("Timed-out queued request must not deduct budget, got costs %v", costs)
	}
	assertResponseChannelClosed(t, responseCh)
}

func TestProcessor_PerJobDeadlineReachesBudget(t *testing.T) {
	budget := &deadlineBudget{started: make(chan struct{})}
	config := DefaultConfig()
	config.WorkerCount = 1
	config.BidTimeout = 20 * time.Millisecond
	processor := New(budget, config)
	processor.Start()
	defer processor.Stop()

	start := time.Now()
	response := receiveResponse(t, processor.Submit(&bidding.BidRequest{
		RequestId:  "deadline",
		AdSlotId:   "slot-1",
		FloorPrice: 1,
	}))
	if response.Error != bidTimedOut {
		t.Fatalf("Expected timeout response, got %q", response.Error)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("Per-job timeout took too long: %v", elapsed)
	}
	if calls := budget.calls.Load(); calls != 1 {
		t.Fatalf("Expected one budget call, got %d", calls)
	}
}

func TestProcessor_HidesBudgetStoreErrors(t *testing.T) {
	processor := New(errorBudget{err: errors.New("dial tcp 10.0.0.8:6379: connection refused")}, DefaultConfig())
	processor.Start()
	defer processor.Stop()

	response := receiveResponse(t, processor.Submit(&bidding.BidRequest{
		RequestId:  "store-error",
		AdSlotId:   "slot-1",
		FloorPrice: 1,
	}))
	if response.Error != budgetUnavailable {
		t.Fatalf("expected generic budget error %q, got %q", budgetUnavailable, response.Error)
	}
}

func TestProcessor_SubmitSyncReturnsCommittedResultAtDeadline(t *testing.T) {
	config := DefaultConfig()
	config.WorkerCount = 1
	config.BidTimeout = 10 * time.Millisecond
	processor := New(&committedAtDeadlineBudget{}, config)
	processor.Start()
	defer processor.Stop()

	response := processor.SubmitSync(&bidding.BidRequest{
		RequestId:  "committed-at-deadline",
		AdSlotId:   "slot-1",
		FloorPrice: 1,
	})
	if !response.Won || response.Error != "" {
		t.Fatalf("Expected committed winning response, got won=%t error=%q", response.Won, response.Error)
	}
}

func TestProcessor_StopIsConcurrentAndIdempotent(t *testing.T) {
	budget := &recordingBudget{allow: true}
	config := DefaultConfig()
	config.WorkerCount = 4
	config.QueueSize = 64
	config.BidTimeout = time.Second
	processor := New(budget, config)
	processor.Start()

	const (
		submitters = 200
		stoppers   = 8
	)
	start := make(chan struct{})
	responses := make([]<-chan *bidding.BidResponse, submitters)
	var wg sync.WaitGroup

	for i := 0; i < submitters; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			<-start
			responses[index] = processor.Submit(&bidding.BidRequest{
				RequestId:  fmt.Sprintf("concurrent-%d", index),
				AdSlotId:   "slot-1",
				FloorPrice: 1,
			})
		}(i)
	}
	for i := 0; i < stoppers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			processor.Stop()
		}()
	}

	close(start)
	wg.Wait()
	processor.Stop()

	for _, responseCh := range responses {
		response := receiveResponse(t, responseCh)
		if !response.Won && response.Error == "" {
			t.Fatal("Expected either a winning or terminal error response")
		}
		assertResponseChannelClosed(t, responseCh)
	}

	for i := 0; i < 100; i++ {
		afterStop := processor.Submit(&bidding.BidRequest{
			RequestId: fmt.Sprintf("after-stop-%d", i),
			AdSlotId:  "slot-1",
		})
		if response := receiveResponse(t, afterStop); response.Error != processorStopped {
			t.Fatalf("Expected processor stopped response, got %q", response.Error)
		}
		assertResponseChannelClosed(t, afterStop)
	}

	if stats := processor.Stats(); stats.QueueLen != 0 {
		t.Fatalf("Expected empty queue after Stop, got %d", stats.QueueLen)
	}
}

// Benchmark for throughput measurement
func BenchmarkProcessor_Submit(b *testing.B) {
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6380",
		DB:   3,
	})
	defer rdb.Close()
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		b.Fatalf("connect to benchmark Redis: %v", err)
	}

	prefix := fmt.Sprintf("bench-budget:%d:%d", os.Getpid(), time.Now().UnixNano())
	budget := budgetlimiter.New(rdb, prefix)
	defer func() {
		if err := rdb.Del(context.Background(), prefix+":"+advertiserID).Err(); err != nil {
			b.Errorf("delete benchmark budget: %v", err)
		}
	}()
	if err := budget.SetBudget(context.Background(), "adv-001", math.MaxInt64); err != nil {
		b.Fatalf("SetBudget failed: %v", err)
	}

	config := DefaultConfig()
	processor := New(budget, config)
	processor.Start()
	defer processor.Stop()

	var sequence atomic.Int64
	var failures atomic.Int64
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req := &bidding.BidRequest{
				RequestId:  fmt.Sprintf("bench-%d", sequence.Add(1)),
				AdSlotId:   "slot-1",
				FloorPrice: 1.00,
			}
			if response := <-processor.Submit(req); !response.Won {
				failures.Add(1)
			}
		}
	})
	b.StopTimer()

	if failed := failures.Load(); failed != 0 {
		b.Fatalf("Benchmark included %d failed bid responses", failed)
	}
}
