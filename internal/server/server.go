package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/YZCUS/rtb-service-core/internal/bidprocessor"
	"github.com/YZCUS/rtb-service-core/internal/budgetlimiter"
	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
	"github.com/go-redis/redis/v8"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	redisConnectTimeout = 2 * time.Second
	maxPendingResponses = 256
)

var errServerDraining = errors.New("server is shutting down")

// BiddingServer implements the generated gRPC BiddingService.
type BiddingServer struct {
	pb.UnimplementedBiddingServiceServer

	redis     *redis.Client
	budget    *budgetlimiter.Limiter
	processor *bidprocessor.Processor

	lifecycleMu sync.RWMutex
	draining    bool
	drainCh     chan struct{}
	drainOnce   sync.Once
	stopOnce    sync.Once
}

var _ pb.BiddingServiceServer = (*BiddingServer)(nil)

// NewBiddingServer connects to Redis and constructs a bidding server.
func NewBiddingServer(redisAddr string) (*BiddingServer, error) {
	if strings.TrimSpace(redisAddr) == "" {
		return nil, errors.New("redis address is required")
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:        redisAddr,
		Password:    "",
		DB:          0,
		DialTimeout: redisConnectTimeout,
		// Budget deduction is not idempotent. Automatic retries could apply the
		// same DECRBY twice if Redis executed it but the reply was lost.
		MaxRetries: -1,
	})

	ctx, cancel := context.WithTimeout(context.Background(), redisConnectTimeout)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("connect to Redis at %s: %w", redisAddr, err)
	}

	return newBiddingServer(rdb), nil
}

func newBiddingServer(rdb *redis.Client) *BiddingServer {
	return newBiddingServerWithBudgetPrefix(rdb, "budget")
}

func newBiddingServerWithBudgetPrefix(rdb *redis.Client, budgetPrefix string) *BiddingServer {
	budget := budgetlimiter.New(rdb, budgetPrefix)
	processor := bidprocessor.New(budget, bidprocessor.DefaultConfig())
	return &BiddingServer{
		redis:     rdb,
		budget:    budget,
		processor: processor,
		drainCh:   make(chan struct{}),
	}
}

// Start initializes the processor workers.
func (s *BiddingServer) Start() {
	s.processor.Start()
}

// BeginShutdown rejects new bid submissions while allowing work that already
// passed the admission gate to finish. Stop should be called after the gRPC
// server has drained (or its shutdown deadline has elapsed).
func (s *BiddingServer) BeginShutdown() {
	s.drainOnce.Do(func() {
		s.lifecycleMu.Lock()
		s.draining = true
		close(s.drainCh)
		s.lifecycleMu.Unlock()
	})
}

// Stop releases workers and the Redis connection. It is safe to call more than once.
func (s *BiddingServer) Stop() {
	s.stopOnce.Do(func() {
		s.BeginShutdown()
		s.processor.Stop()
		_ = s.redis.Close()
	})
}

// Ready verifies that the service's required Redis dependency is reachable.
func (s *BiddingServer) Ready(ctx context.Context) error {
	if s.isDraining() {
		return errServerDraining
	}
	if err := s.redis.Ping(ctx).Err(); err != nil {
		return err
	}
	if s.isDraining() {
		return errServerDraining
	}
	return nil
}

// StreamBids receives requests concurrently with processing while keeping one
// ordered sender for the gRPC stream. The bounded pending window applies
// backpressure per client stream and is fully drained after a normal half-close.
func (s *BiddingServer) StreamBids(stream pb.BiddingService_StreamBidsServer) error {
	if s.isDraining() {
		return status.Error(codes.Unavailable, errServerDraining.Error())
	}

	type receiveResult struct {
		request *pb.BidRequest
		err     error
	}

	received := make(chan receiveResult, 1)
	pending := make([]<-chan *pb.BidResponse, 0, maxPendingResponses)
	receiving := false
	var terminalErr error

	startReceive := func() {
		receiving = true
		go func() {
			req, err := stream.Recv()
			received <- receiveResult{request: req, err: err}
		}()
	}

	for {
		if terminalErr != nil && len(pending) == 0 {
			return normalizeStreamError(terminalErr)
		}
		if !receiving && terminalErr == nil && len(pending) < maxPendingResponses {
			startReceive()
		}

		var responseCh <-chan *pb.BidResponse
		if len(pending) > 0 {
			responseCh = pending[0]
		}

		var drainCh <-chan struct{}
		if terminalErr == nil {
			drainCh = s.drainCh
		}

		select {
		case result := <-received:
			receiving = false
			if result.err != nil {
				terminalErr = result.err
				continue
			}

			response, accepted := s.submitBid(stream.Context(), result.request)
			if !accepted {
				terminalErr = errServerDraining
				continue
			}
			pending = append(pending, response)
		case <-drainCh:
			terminalErr = errServerDraining
		case response, ok := <-responseCh:
			if !ok {
				return status.Error(codes.Internal, "bid processor closed without a response")
			}
			pending = pending[1:]
			if err := stream.Send(response); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		}
	}
}

// SetBudget sets the budget for an advertiser.
func (s *BiddingServer) SetBudget(ctx context.Context, req *pb.SetBudgetRequest) (*pb.SetBudgetResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if strings.TrimSpace(req.AdvertiserId) == "" {
		return nil, status.Error(codes.InvalidArgument, "advertiser_id is required")
	}
	if req.Amount < 0 {
		return nil, status.Error(codes.InvalidArgument, "amount must be non-negative")
	}

	if err := s.budget.SetBudget(ctx, req.AdvertiserId, req.Amount); err != nil {
		return nil, budgetRPCError(err)
	}
	return &pb.SetBudgetResponse{Success: true}, nil
}

// GetBudget retrieves the current budget for an advertiser.
func (s *BiddingServer) GetBudget(ctx context.Context, req *pb.GetBudgetRequest) (*pb.GetBudgetResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is required")
	}
	if strings.TrimSpace(req.AdvertiserId) == "" {
		return nil, status.Error(codes.InvalidArgument, "advertiser_id is required")
	}

	remaining, err := s.budget.GetBudget(ctx, req.AdvertiserId)
	if err != nil {
		return nil, budgetRPCError(err)
	}
	return &pb.GetBudgetResponse{Remaining: remaining}, nil
}

// Stats returns current processor statistics.
func (s *BiddingServer) Stats() bidprocessor.Stats {
	return s.processor.Stats()
}

func (s *BiddingServer) isDraining() bool {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	return s.draining
}

func (s *BiddingServer) submitBid(ctx context.Context, req *pb.BidRequest) (<-chan *pb.BidResponse, bool) {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	if s.draining {
		return nil, false
	}
	return s.processor.SubmitContext(ctx, req), true
}

func normalizeStreamError(err error) error {
	switch {
	case errors.Is(err, io.EOF):
		return nil
	case errors.Is(err, errServerDraining):
		return status.Error(codes.Unavailable, errServerDraining.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return err
	}
}

func budgetRPCError(err error) error {
	switch {
	case errors.Is(err, budgetlimiter.ErrInvalidAdvertiserID),
		errors.Is(err, budgetlimiter.ErrInvalidAmount):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, budgetlimiter.ErrBudgetNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Error(codes.Unavailable, "budget store unavailable")
	}
}
