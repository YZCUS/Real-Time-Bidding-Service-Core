package budgetlimiter

import (
	"context"
	"errors"

	"github.com/go-redis/redis/v8"
)

var (
	ErrInsufficientBudget = errors.New("insufficient budget")
	ErrInvalidAmount      = errors.New("invalid amount")
	ErrBudgetNotFound     = errors.New("budget not found")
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
	if amount < 0 {
		return ErrInvalidAmount
	}
	key := l.budgetKey(advertiserID)
	return l.redis.Set(ctx, key, amount, 0).Err()
}

// GetBudget retrieves current budget for an advertiser
func (l *Limiter) GetBudget(ctx context.Context, advertiserID string) (int64, error) {
	key := l.budgetKey(advertiserID)
	val, err := l.redis.Get(ctx, key).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	return val, err
}

// DeductBudget atomically deducts from advertiser's budget using Lua script
// Returns (allowed, remaining, error)
// - allowed: true if deduction was successful
// - remaining: remaining budget after deduction (0 if denied)
func (l *Limiter) DeductBudget(ctx context.Context, advertiserID string, cost int64) (bool, int64, error) {
	if cost < 0 {
		return false, 0, ErrInvalidAmount
	}
	if cost == 0 {
		// No cost, just return current budget
		remaining, err := l.GetBudget(ctx, advertiserID)
		return true, remaining, err
	}

	key := l.budgetKey(advertiserID)
	result, err := l.redis.Eval(
		ctx,
		DeductBudgetScript,
		[]string{key},
		cost,
	).Int64()

	if err != nil {
		return false, 0, err
	}

	if result == -1 {
		return false, 0, nil
	}

	return true, result, nil
}

// Allow is a convenience method that checks and deducts budget
// Returns true if the bid is allowed (budget sufficient)
func (l *Limiter) Allow(ctx context.Context, advertiserID string, cost int64) (bool, error) {
	allowed, _, err := l.DeductBudget(ctx, advertiserID, cost)
	return allowed, err
}
