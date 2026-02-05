package budgetlimiter

import (
	"context"
	"sync"
	"testing"

	"github.com/go-redis/redis/v8"
)

func setupTestRedis(t *testing.T) *redis.Client {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6380",
		DB:   1, // Use different DB for tests
	})

	// Clear test DB
	if err := rdb.FlushDB(context.Background()).Err(); err != nil {
		t.Fatalf("Failed to flush test DB: %v", err)
	}

	return rdb
}

func TestLimiter_SetAndGetBudget(t *testing.T) {
	rdb := setupTestRedis(t)
	defer rdb.Close()

	limiter := New(rdb, "test-budget")
	ctx := context.Background()

	err := limiter.SetBudget(ctx, "advertiser1", 10000)
	if err != nil {
		t.Fatalf("SetBudget failed: %v", err)
	}

	budget, err := limiter.GetBudget(ctx, "advertiser1")
	if err != nil {
		t.Fatalf("GetBudget failed: %v", err)
	}

	if budget != 10000 {
		t.Errorf("Expected budget 10000, got %d", budget)
	}
}

func TestLimiter_GetBudget_NonExistent(t *testing.T) {
	rdb := setupTestRedis(t)
	defer rdb.Close()

	limiter := New(rdb, "test-budget")
	ctx := context.Background()

	budget, err := limiter.GetBudget(ctx, "non-existent")
	if err != nil {
		t.Fatalf("GetBudget should not error for non-existent: %v", err)
	}

	if budget != 0 {
		t.Errorf("Expected budget 0 for non-existent, got %d", budget)
	}
}

func TestLimiter_DeductBudget_Atomic(t *testing.T) {
	rdb := setupTestRedis(t)
	defer rdb.Close()

	limiter := New(rdb, "test-budget")
	ctx := context.Background()

	limiter.SetBudget(ctx, "advertiser1", 100)

	// Deduct 30
	allowed, remaining, err := limiter.DeductBudget(ctx, "advertiser1", 30)
	if err != nil {
		t.Fatalf("DeductBudget failed: %v", err)
	}
	if !allowed {
		t.Error("Expected allowed=true")
	}
	if remaining != 70 {
		t.Errorf("Expected remaining=70, got %d", remaining)
	}

	// Try to deduct more than remaining
	allowed, _, err = limiter.DeductBudget(ctx, "advertiser1", 100)
	if err != nil {
		t.Fatalf("DeductBudget failed: %v", err)
	}
	if allowed {
		t.Error("Expected allowed=false (insufficient budget)")
	}
}

func TestLimiter_InvalidAmount(t *testing.T) {
	rdb := setupTestRedis(t)
	defer rdb.Close()

	limiter := New(rdb, "test-budget")
	ctx := context.Background()

	err := limiter.SetBudget(ctx, "advertiser1", -10)
	if err != ErrInvalidAmount {
		t.Errorf("Expected ErrInvalidAmount, got %v", err)
	}

	_, _, err = limiter.DeductBudget(ctx, "advertiser1", -5)
	if err != ErrInvalidAmount {
		t.Errorf("Expected ErrInvalidAmount, got %v", err)
	}
}

func TestLimiter_DeductBudget_Concurrent(t *testing.T) {
	rdb := setupTestRedis(t)
	defer rdb.Close()

	limiter := New(rdb, "test-budget")
	ctx := context.Background()

	// Set budget to 100
	limiter.SetBudget(ctx, "concurrent-test", 100)

	var wg sync.WaitGroup
	successCount := 0
	var mu sync.Mutex

	// 20 concurrent requests, each costing 10
	// Only 10 should succeed (100 / 10 = 10)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			allowed, _, err := limiter.DeductBudget(ctx, "concurrent-test", 10)
			if err != nil {
				return
			}
			if allowed {
				mu.Lock()
				successCount++
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	// Should only allow exactly 10 requests
	if successCount != 10 {
		t.Errorf("Expected exactly 10 successful requests, got %d", successCount)
	}

	// Verify final budget is 0
	remaining, _ := limiter.GetBudget(ctx, "concurrent-test")
	if remaining != 0 {
		t.Errorf("Expected remaining=0, got %d", remaining)
	}
}
