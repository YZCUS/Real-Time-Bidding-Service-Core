package budgetlimiter

import (
	"context"
	"errors"
	"strconv"

	"github.com/go-redis/redis/v8"
)

var (
	ErrInsufficientBudget  = errors.New("insufficient budget")
	ErrInvalidAmount       = errors.New("invalid amount")
	ErrInvalidAdvertiserID = errors.New("invalid advertiser ID")
	ErrBudgetNotFound      = errors.New("budget not found")
)

const (
	budgetNotFoundResult     = "budget_not_found"
	insufficientBudgetResult = "insufficient_budget"
)

// Limiter implements atomic budget enforcement using Redis Lua scripts
type Limiter struct {
	redis     *redis.Client
	keyPrefix string
}

// New creates a new budget limiter
func New(rdb *redis.Client, keyPrefix string) *Limiter {
	if keyPrefix == "" {
		keyPrefix = "budget"
	}
	return &Limiter{
		redis:     rdb,
		keyPrefix: keyPrefix,
	}
}

// budgetKey returns the Redis key for an advertiser's budget
func (l *Limiter) budgetKey(advertiserID string) string {
	return l.keyPrefix + ":" + advertiserID
}

// SetBudget initializes or updates budget for an advertiser
func (l *Limiter) SetBudget(ctx context.Context, advertiserID string, amount int64) error {
	if advertiserID == "" {
		return ErrInvalidAdvertiserID
	}
	if amount < 0 {
		return ErrInvalidAmount
	}
	key := l.budgetKey(advertiserID)
	return l.redis.Set(ctx, key, amount, 0).Err()
}

// GetBudget retrieves current budget for an advertiser
func (l *Limiter) GetBudget(ctx context.Context, advertiserID string) (int64, error) {
	if advertiserID == "" {
		return 0, ErrInvalidAdvertiserID
	}
	key := l.budgetKey(advertiserID)
	val, err := l.redis.Get(ctx, key).Int64()
	if err == redis.Nil {
		return 0, ErrBudgetNotFound
	}
	return val, err
}

// DeductBudget atomically deducts from advertiser's budget using Lua script
// Returns (allowed, remaining, error)
// - allowed: true if deduction was successful
// - remaining: remaining budget after deduction (0 if denied)
func (l *Limiter) DeductBudget(ctx context.Context, advertiserID string, cost int64) (bool, int64, error) {
	if advertiserID == "" {
		return false, 0, ErrInvalidAdvertiserID
	}
	if cost <= 0 {
		return false, 0, ErrInvalidAmount
	}

	key := l.budgetKey(advertiserID)
	result, err := l.redis.Eval(
		ctx,
		DeductBudgetScript,
		[]string{key},
		cost,
	).Text()

	if err != nil {
		return false, 0, err
	}

	switch result {
	case budgetNotFoundResult:
		return false, 0, ErrBudgetNotFound
	case insufficientBudgetResult:
		return false, 0, nil
	}

	remaining, err := strconv.ParseInt(result, 10, 64)
	if err != nil {
		return false, 0, err
	}

	return true, remaining, nil
}

// Allow is a convenience method that checks and deducts budget
// Returns true if the bid is allowed (budget sufficient)
func (l *Limiter) Allow(ctx context.Context, advertiserID string, cost int64) (bool, error) {
	allowed, _, err := l.DeductBudget(ctx, advertiserID, cost)
	return allowed, err
}
