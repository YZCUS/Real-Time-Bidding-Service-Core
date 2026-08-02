package budgetlimiter

import (
	"context"
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
)

var testPrefixSequence atomic.Uint64

func setupTestLimiter(t *testing.T) (*redis.Client, *Limiter) {
	t.Helper()
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6380",
		DB:   1, // Use different DB for tests
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		_ = rdb.Close()
		t.Fatalf("connect to test Redis: %v", err)
	}

	prefix := fmt.Sprintf("test-budget:%d:%d", os.Getpid(), testPrefixSequence.Add(1))
	t.Cleanup(func() {
		ctx := context.Background()
		var cursor uint64
		for {
			keys, next, err := rdb.Scan(ctx, cursor, prefix+":*", 100).Result()
			if err != nil {
				t.Errorf("scan test keys for cleanup: %v", err)
				break
			}
			if len(keys) > 0 {
				if err := rdb.Del(ctx, keys...).Err(); err != nil {
					t.Errorf("delete test keys: %v", err)
					break
				}
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
		if err := rdb.Close(); err != nil {
			t.Errorf("close test Redis: %v", err)
		}
	})

	return rdb, New(rdb, prefix)
}

func TestLimiter_SetAndGetBudget(t *testing.T) {
	_, limiter := setupTestLimiter(t)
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
	_, limiter := setupTestLimiter(t)
	ctx := context.Background()

	budget, err := limiter.GetBudget(ctx, "non-existent")
	if err != ErrBudgetNotFound {
		t.Fatalf("Expected ErrBudgetNotFound, got %v", err)
	}

	if budget != 0 {
		t.Errorf("Expected budget 0 for non-existent, got %d", budget)
	}
}

func TestLimiter_DeductBudget_Atomic(t *testing.T) {
	_, limiter := setupTestLimiter(t)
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
	_, limiter := setupTestLimiter(t)
	ctx := context.Background()

	err := limiter.SetBudget(ctx, "advertiser1", -10)
	if err != ErrInvalidAmount {
		t.Errorf("Expected ErrInvalidAmount, got %v", err)
	}

	_, _, err = limiter.DeductBudget(ctx, "advertiser1", -5)
	if err != ErrInvalidAmount {
		t.Errorf("Expected ErrInvalidAmount, got %v", err)
	}

	if err := limiter.SetBudget(ctx, "advertiser1", 100); err != nil {
		t.Fatalf("SetBudget failed: %v", err)
	}

	allowed, remaining, err := limiter.DeductBudget(ctx, "advertiser1", 0)
	if err != ErrInvalidAmount {
		t.Errorf("Expected ErrInvalidAmount for zero cost, got %v", err)
	}
	if allowed {
		t.Error("Expected allowed=false for zero cost")
	}
	if remaining != 0 {
		t.Errorf("Expected remaining=0 for zero cost, got %d", remaining)
	}

	budget, err := limiter.GetBudget(ctx, "advertiser1")
	if err != nil {
		t.Fatalf("GetBudget failed: %v", err)
	}
	if budget != 100 {
		t.Errorf("Expected zero-cost deduction to leave budget at 100, got %d", budget)
	}
}

func TestLimiter_InvalidAdvertiserID(t *testing.T) {
	_, limiter := setupTestLimiter(t)
	ctx := context.Background()

	if err := limiter.SetBudget(ctx, "", 100); err != ErrInvalidAdvertiserID {
		t.Errorf("SetBudget: expected ErrInvalidAdvertiserID, got %v", err)
	}

	if _, err := limiter.GetBudget(ctx, ""); err != ErrInvalidAdvertiserID {
		t.Errorf("GetBudget: expected ErrInvalidAdvertiserID, got %v", err)
	}

	if _, _, err := limiter.DeductBudget(ctx, "", 10); err != ErrInvalidAdvertiserID {
		t.Errorf("DeductBudget: expected ErrInvalidAdvertiserID, got %v", err)
	}

	if _, err := limiter.Allow(ctx, "", 10); err != ErrInvalidAdvertiserID {
		t.Errorf("Allow: expected ErrInvalidAdvertiserID, got %v", err)
	}
}

func TestLimiter_DeductBudget_MissingBudget(t *testing.T) {
	_, limiter := setupTestLimiter(t)
	ctx := context.Background()

	allowed, remaining, err := limiter.DeductBudget(ctx, "missing", 10)
	if err != ErrBudgetNotFound {
		t.Fatalf("Expected ErrBudgetNotFound, got %v", err)
	}
	if allowed {
		t.Error("Expected allowed=false for missing budget")
	}
	if remaining != 0 {
		t.Errorf("Expected remaining=0 for missing budget, got %d", remaining)
	}
}

func TestLimiter_DeductBudget_PreservesTTL(t *testing.T) {
	rdb, limiter := setupTestLimiter(t)
	ctx := context.Background()
	key := limiter.budgetKey("expiring")

	if err := limiter.SetBudget(ctx, "expiring", 100); err != nil {
		t.Fatalf("SetBudget failed: %v", err)
	}
	if err := rdb.Expire(ctx, key, time.Hour).Err(); err != nil {
		t.Fatalf("Expire failed: %v", err)
	}

	allowed, remaining, err := limiter.DeductBudget(ctx, "expiring", 25)
	if err != nil {
		t.Fatalf("DeductBudget failed: %v", err)
	}
	if !allowed || remaining != 75 {
		t.Fatalf("Expected allowed=true and remaining=75, got allowed=%v remaining=%d", allowed, remaining)
	}
	if ttl := rdb.TTL(ctx, key).Val(); ttl <= 0 {
		t.Errorf("Expected successful deduction to preserve TTL, got %v", ttl)
	}

	allowed, remaining, err = limiter.DeductBudget(ctx, "expiring", 100)
	if err != nil {
		t.Fatalf("DeductBudget failed: %v", err)
	}
	if allowed || remaining != 0 {
		t.Fatalf("Expected denied deduction with remaining=0, got allowed=%v remaining=%d", allowed, remaining)
	}
	if ttl := rdb.TTL(ctx, key).Val(); ttl <= 0 {
		t.Errorf("Expected denied deduction rollback to preserve TTL, got %v", ttl)
	}

	budget, err := limiter.GetBudget(ctx, "expiring")
	if err != nil {
		t.Fatalf("GetBudget failed: %v", err)
	}
	if budget != 75 {
		t.Errorf("Expected denied deduction to restore budget to 75, got %d", budget)
	}
}

func TestLimiter_DeductBudget_ExactInt64(t *testing.T) {
	_, limiter := setupTestLimiter(t)
	ctx := context.Background()

	tests := []struct {
		name      string
		initial   int64
		cost      int64
		remaining int64
	}{
		{
			name:      "above 2^53",
			initial:   1<<53 + 3,
			cost:      2,
			remaining: 1<<53 + 1,
		},
		{
			name:      "MaxInt64",
			initial:   math.MaxInt64,
			cost:      1,
			remaining: math.MaxInt64 - 1,
		},
		{
			name:      "deduct MaxInt64",
			initial:   math.MaxInt64,
			cost:      math.MaxInt64,
			remaining: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			advertiserID := "exact-" + tt.name
			if err := limiter.SetBudget(ctx, advertiserID, tt.initial); err != nil {
				t.Fatalf("SetBudget failed: %v", err)
			}

			allowed, remaining, err := limiter.DeductBudget(ctx, advertiserID, tt.cost)
			if err != nil {
				t.Fatalf("DeductBudget failed: %v", err)
			}
			if !allowed {
				t.Fatal("Expected allowed=true")
			}
			if remaining != tt.remaining {
				t.Errorf("Expected remaining=%d, got %d", tt.remaining, remaining)
			}

			budget, err := limiter.GetBudget(ctx, advertiserID)
			if err != nil {
				t.Fatalf("GetBudget failed: %v", err)
			}
			if budget != tt.remaining {
				t.Errorf("Expected stored budget=%d, got %d", tt.remaining, budget)
			}
		})
	}
}

func TestLimiter_DeductBudget_Concurrent(t *testing.T) {
	_, limiter := setupTestLimiter(t)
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
