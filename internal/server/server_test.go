package server

import (
	"context"
	"testing"

	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
)

func TestBiddingServer_SetAndGetBudget(t *testing.T) {
	srv := NewBiddingServer("localhost:6380")
	srv.Start()
	defer srv.Stop()

	ctx := context.Background()

	// Set budget
	setResp, err := srv.SetBudget(ctx, &pb.SetBudgetRequest{
		AdvertiserId: "adv-test-001",
		Amount:       50000,
	})
	if err != nil {
		t.Fatalf("SetBudget failed: %v", err)
	}
	if !setResp.Success {
		t.Errorf("Expected success=true, got error: %s", setResp.Error)
	}

	// Get budget
	getResp, err := srv.GetBudget(ctx, &pb.GetBudgetRequest{
		AdvertiserId: "adv-test-001",
	})
	if err != nil {
		t.Fatalf("GetBudget failed: %v", err)
	}
	if getResp.Remaining != 50000 {
		t.Errorf("Expected remaining=50000, got %d", getResp.Remaining)
	}
}

func TestBiddingServer_GetBudget_NonExistent(t *testing.T) {
	srv := NewBiddingServer("localhost:6380")
	srv.Start()
	defer srv.Stop()

	ctx := context.Background()

	getResp, err := srv.GetBudget(ctx, &pb.GetBudgetRequest{
		AdvertiserId: "non-existent",
	})
	if err != nil {
		t.Fatalf("GetBudget failed: %v", err)
	}
	if getResp.Remaining != 0 {
		t.Errorf("Expected remaining=0 for non-existent, got %d", getResp.Remaining)
	}
}

func TestBiddingServer_Stats(t *testing.T) {
	srv := NewBiddingServer("localhost:6380")
	srv.Start()
	defer srv.Stop()

	stats := srv.Stats()

	// Initial stats should be zero
	if stats.Processed != 0 {
		t.Errorf("Expected processed=0, got %d", stats.Processed)
	}
	if stats.Success != 0 {
		t.Errorf("Expected success=0, got %d", stats.Success)
	}
}

// MockBidStream implements BidStream for testing
type MockBidStream struct {
	requests  []*pb.BidRequest
	responses []*pb.BidResponse
	index     int
}

func (m *MockBidStream) Send(resp *pb.BidResponse) error {
	m.responses = append(m.responses, resp)
	return nil
}

func (m *MockBidStream) Recv() (*pb.BidRequest, error) {
	if m.index >= len(m.requests) {
		return nil, nil // Simulate EOF
	}
	req := m.requests[m.index]
	m.index++
	return req, nil
}

func TestBiddingServer_StreamBids_SingleRequest(t *testing.T) {
	srv := NewBiddingServer("localhost:6380")
	srv.Start()
	defer srv.Stop()

	ctx := context.Background()

	// Set budget for advertiser
	srv.SetBudget(ctx, &pb.SetBudgetRequest{
		AdvertiserId: "adv-001",
		Amount:       100000,
	})

	// Create mock stream with one request
	stream := &MockBidStream{
		requests: []*pb.BidRequest{
			{
				RequestId:  "req-stream-001",
				AdSlotId:   "slot-1",
				FloorPrice: 1.50,
			},
		},
	}

	// Process stream (will return after first nil from Recv)
	err := srv.StreamBids(stream)
	if err != nil {
		t.Fatalf("StreamBids failed: %v", err)
	}

	// Wait a bit for async processing
	// Note: In real tests, you'd use proper synchronization
}
