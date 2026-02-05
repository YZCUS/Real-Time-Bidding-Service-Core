package bidprocessor

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/YZCUS/rtb-service-core/internal/budgetlimiter"
	bidding "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
	"github.com/go-redis/redis/v8"
)

func setupTestRedis(t *testing.T) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6380",
		DB:   2, // Use different DB for processor tests
	})

	if err := rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("Failed to flush test DB: %v", err)
	}

	return rdb
}

func TestProcessor_BasicFlow(t *testing.T) {
	rdb := setupTestRedis(t)
	defer rdb.Close()

	budget := budgetlimiter.New(rdb, "test-budget")
	ctx := context.Background()

	// Set advertiser budget
	budget.SetBudget(ctx, "adv-001", 100000) // $1000 in cents

	config := DefaultConfig()
	config.WorkerCount = 4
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
}

func TestProcessor_HighConcurrency(t *testing.T) {
	rdb := setupTestRedis(t)
	defer rdb.Close()

	budget := budgetlimiter.New(rdb, "test-budget")
	ctx := context.Background()

	// Set large budget for this test
	budget.SetBudget(ctx, "adv-001", 10000000) // $100,000 in cents

	config := DefaultConfig()
	config.WorkerCount = 50
	config.QueueSize = 5000
	processor := New(budget, config)
	processor.Start()
	defer processor.Stop()

	var wg sync.WaitGroup
	requestCount := 1000
	successCount := 0
	var mu sync.Mutex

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
				mu.Lock()
				successCount++
				mu.Unlock()
			}
		}(i)
	}

	wg.Wait()
	elapsed := time.Since(start)

	stats := processor.Stats()
	t.Logf("Processed %d requests in %v", stats.Processed, elapsed)
	t.Logf("Success: %d, Dropped: %d", successCount, stats.Dropped)

	// Should complete in reasonable time
	if elapsed > 5*time.Second {
		t.Errorf("Processing took too long: %v", elapsed)
	}
}

func TestProcessor_QueueFull(t *testing.T) {
	rdb := setupTestRedis(t)
	defer rdb.Close()

	budget := budgetlimiter.New(rdb, "test-budget")

	// Very small queue
	config := Config{
		WorkerCount: 1,
		QueueSize:   2,
		BidTimeout:  100 * time.Millisecond,
	}
	processor := New(budget, config)
	// Don't start workers - queue will fill up immediately

	droppedCount := 0
	enqueuedCount := 0

	for i := 0; i < 10; i++ {
		req := &bidding.BidRequest{RequestId: fmt.Sprintf("req-%d", i)}
		responseCh := processor.Submit(req)

		// Use select with timeout to check response
		select {
		case resp := <-responseCh:
			if resp.Error == "queue full" {
				droppedCount++
			} else {
				enqueuedCount++
			}
		case <-time.After(10 * time.Millisecond):
			// Request was enqueued but no worker to process it
			enqueuedCount++
		}
	}

	t.Logf("Dropped: %d, Enqueued: %d", droppedCount, enqueuedCount)

	if droppedCount == 0 {
		t.Error("Expected some requests to be dropped")
	}
	if enqueuedCount == 0 {
		t.Error("Expected some requests to be enqueued")
	}
}

// Benchmark for throughput measurement
func BenchmarkProcessor_Submit(b *testing.B) {
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6380",
		DB:   3,
	})
	defer rdb.Close()
	rdb.FlushDB(context.Background())

	budget := budgetlimiter.New(rdb, "bench-budget")
	budget.SetBudget(context.Background(), "adv-001", 100000000) // Large budget

	config := DefaultConfig()
	processor := New(budget, config)
	processor.Start()
	defer processor.Stop()

	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			req := &bidding.BidRequest{
				RequestId:  fmt.Sprintf("bench-%d", i),
				FloorPrice: 1.00,
			}
			<-processor.Submit(req)
			i++
		}
	})
}
