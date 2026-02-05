package server

import (
	"context"
	"io"
	"log"

	"github.com/YZCUS/rtb-service-core/internal/bidprocessor"
	"github.com/YZCUS/rtb-service-core/internal/budgetlimiter"
	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
	"github.com/go-redis/redis/v8"
)

// BiddingServer implements the gRPC BiddingService
type BiddingServer struct {
	redis     *redis.Client
	budget    *budgetlimiter.Limiter
	processor *bidprocessor.Processor
}

// NewBiddingServer creates a new gRPC bidding server
func NewBiddingServer(redisAddr string) *BiddingServer {
	ctx := context.Background()

	rdb := redis.NewClient(&redis.Options{
		Addr:     redisAddr,
		Password: "",
		DB:       0,
	})

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	log.Println("Connected to Redis")

	budget := budgetlimiter.New(rdb, "budget")
	processor := bidprocessor.New(budget, bidprocessor.DefaultConfig())

	return &BiddingServer{
		redis:     rdb,
		budget:    budget,
		processor: processor,
	}
}

// Start initializes the processor workers
func (s *BiddingServer) Start() {
	s.processor.Start()
}

// Stop gracefully shuts down the server
func (s *BiddingServer) Stop() {
	s.processor.Stop()
	s.redis.Close()
}

// StreamBids implements bidirectional streaming for real-time bidding
// This is the core gRPC streaming interface
func (s *BiddingServer) StreamBids(stream BidStream) error {
	log.Println("[gRPC] New StreamBids connection established")

	for {
		req, err := stream.Recv()
		if err == io.EOF {
			log.Println("[gRPC] Client closed stream")
			return nil
		}
		if err != nil {
			log.Printf("[gRPC] Error receiving: %v", err)
			return err
		}
		if req == nil {
			// Treat nil request as EOF
			log.Println("[gRPC] Received nil request, closing stream")
			return nil
		}

		// Submit bid request to processor (non-blocking)
		responseCh := s.processor.Submit(req)

		// Wait for response and send back
		go func(reqID string, respCh <-chan *pb.BidResponse) {
			resp := <-respCh
			if err := stream.Send(resp); err != nil {
				log.Printf("[gRPC] Error sending response for %s: %v", reqID, err)
			}
		}(req.RequestId, responseCh)
	}
}

// SetBudget sets the budget for an advertiser
func (s *BiddingServer) SetBudget(ctx context.Context, req *pb.SetBudgetRequest) (*pb.SetBudgetResponse, error) {
	err := s.budget.SetBudget(ctx, req.AdvertiserId, req.Amount)
	if err != nil {
		return &pb.SetBudgetResponse{
			Success: false,
			Error:   err.Error(),
		}, nil
	}
	return &pb.SetBudgetResponse{Success: true}, nil
}

// GetBudget retrieves current budget for an advertiser
func (s *BiddingServer) GetBudget(ctx context.Context, req *pb.GetBudgetRequest) (*pb.GetBudgetResponse, error) {
	remaining, err := s.budget.GetBudget(ctx, req.AdvertiserId)
	if err != nil {
		return &pb.GetBudgetResponse{Error: err.Error()}, nil
	}
	return &pb.GetBudgetResponse{Remaining: remaining}, nil
}

// BidStream interface for bidirectional streaming
type BidStream interface {
	Send(*pb.BidResponse) error
	Recv() (*pb.BidRequest, error)
}

// Stats returns processor statistics
func (s *BiddingServer) Stats() bidprocessor.Stats {
	return s.processor.Stats()
}
