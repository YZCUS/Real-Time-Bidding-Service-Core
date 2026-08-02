package main

import (
	"strings"
	"testing"

	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
)

func TestValidateDemoResponsesAcceptsDeterministicScenario(t *testing.T) {
	responses := []*pb.BidResponse{
		acceptedResponse(1),
		acceptedResponse(2),
		{RequestId: demoRequestID(3), Error: "insufficient budget"},
	}

	if err := validateDemoResponses(responses); err != nil {
		t.Fatalf("validate responses: %v", err)
	}
}

func TestValidateDemoResponsesRejectsDuplicateRequestID(t *testing.T) {
	responses := []*pb.BidResponse{
		acceptedResponse(1),
		acceptedResponse(1),
		{RequestId: demoRequestID(3), Error: "insufficient budget"},
	}

	err := validateDemoResponses(responses)
	if err == nil || !strings.Contains(err.Error(), "expected request ID") {
		t.Fatalf("expected duplicate response error, got %v", err)
	}
}

func TestValidateDemoResponsesRejectsWrongWinningRequest(t *testing.T) {
	responses := []*pb.BidResponse{
		acceptedResponse(1),
		{RequestId: demoRequestID(2), Error: "insufficient budget"},
		acceptedResponse(3),
	}

	err := validateDemoResponses(responses)
	if err == nil || !strings.Contains(err.Error(), "demo-02: expected accepted bid") {
		t.Fatalf("expected deterministic outcome error, got %v", err)
	}
}

func acceptedResponse(index int) *pb.BidResponse {
	return &pb.BidResponse{
		RequestId:    demoRequestID(index),
		AdvertiserId: demoAdvertiserID,
		BidPrice:     1.10,
		Won:          true,
	}
}
