package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"time"

	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	demoAdvertiserID = "adv-001"
	demoBudgetCents  = int64(220)
	demoRequestCount = 3
)

type serviceStats struct {
	Processed int64 `json:"processed"`
	Success   int64 `json:"success"`
	Dropped   int64 `json:"dropped"`
	QueueLen  int   `json:"queue_len"`
}

func main() {
	grpcAddr := flag.String("grpc-addr", envOrDefault("GRPC_ADDR", "127.0.0.1:50051"), "gRPC server address")
	statsURL := flag.String("stats-url", envOrDefault("STATS_URL", "http://127.0.0.1:8080/stats"), "HTTP stats endpoint")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := runDemo(ctx, *grpcAddr, *statsURL); err != nil {
		fmt.Fprintf(os.Stderr, "DEMO FAILED: %v\n", err)
		os.Exit(1)
	}
}

func runDemo(ctx context.Context, grpcAddr, statsURL string) error {
	httpClient := &http.Client{Timeout: 2 * time.Second}
	before, err := fetchStats(ctx, httpClient, statsURL)
	if err != nil {
		return fmt.Errorf("read initial stats (is `make run` active?): %w", err)
	}

	conn, err := grpc.DialContext(
		ctx,
		grpcAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		return fmt.Errorf("connect to gRPC server %s: %w", grpcAddr, err)
	}
	defer conn.Close()

	client := pb.NewBiddingServiceClient(conn)
	setResp, err := client.SetBudget(ctx, &pb.SetBudgetRequest{
		AdvertiserId: demoAdvertiserID,
		Amount:       demoBudgetCents,
	})
	if err != nil {
		return fmt.Errorf("set demo budget: %w", err)
	}
	if !setResp.Success {
		return errors.New("set demo budget: server reported an unsuccessful result")
	}

	stream, err := client.StreamBids(ctx)
	if err != nil {
		return fmt.Errorf("open bid stream: %w", err)
	}

	fmt.Println("RTB interview demo")
	fmt.Printf("Budget reset: %s = %d cents\n", demoAdvertiserID, demoBudgetCents)

	requests := make([]*pb.BidRequest, 0, demoRequestCount)
	for i := 1; i <= demoRequestCount; i++ {
		requests = append(requests, &pb.BidRequest{
			RequestId:  demoRequestID(i),
			AdSlotId:   "homepage-hero",
			UserId:     fmt.Sprintf("user-%02d", i),
			FloorPrice: 1.00,
			Timestamp:  time.Now().Unix(),
		})
	}

	for _, req := range requests[:2] {
		if err := stream.Send(req); err != nil {
			return fmt.Errorf("send %s: %w", req.RequestId, err)
		}
	}
	fmt.Println("Stream proof: sent 2 requests before reading the first response")

	responses := make([]*pb.BidResponse, 0, demoRequestCount)
	for len(responses) < 2 {
		resp, recvErr := stream.Recv()
		if recvErr != nil {
			return fmt.Errorf("receive initial bid response: %w", recvErr)
		}
		responses = append(responses, resp)
	}

	lastRequest := requests[len(requests)-1]
	if err := stream.Send(lastRequest); err != nil {
		return fmt.Errorf("send %s: %w", lastRequest.RequestId, err)
	}
	if err := stream.CloseSend(); err != nil {
		return fmt.Errorf("close bid request stream: %w", err)
	}

	for {
		resp, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			return fmt.Errorf("receive bid response: %w", recvErr)
		}
		responses = append(responses, resp)
	}

	if err := validateDemoResponses(responses); err != nil {
		return err
	}
	fmt.Println()
	for _, resp := range responses {
		if resp.Won {
			fmt.Printf("%-8s  ACCEPTED  bid=$%.2f  advertiser=%s\n",
				resp.RequestId, resp.BidPrice, resp.AdvertiserId)
			continue
		}
		fmt.Printf("%-8s  REJECTED  reason=%s\n", resp.RequestId, resp.Error)
	}

	getResp, err := client.GetBudget(ctx, &pb.GetBudgetRequest{AdvertiserId: demoAdvertiserID})
	if err != nil {
		return fmt.Errorf("get remaining budget: %w", err)
	}
	if getResp.Remaining != 0 {
		return fmt.Errorf("expected zero remaining budget, got %d cents", getResp.Remaining)
	}

	after, err := fetchStats(ctx, httpClient, statsURL)
	if err != nil {
		return fmt.Errorf("read final stats: %w", err)
	}

	processedDelta := after.Processed - before.Processed
	successDelta := after.Success - before.Success
	droppedDelta := after.Dropped - before.Dropped
	if processedDelta != demoRequestCount || successDelta != 2 || droppedDelta != 0 || after.QueueLen != 0 {
		return fmt.Errorf(
			"unexpected stats delta: processed=%d success=%d dropped=%d queue_len=%d",
			processedDelta,
			successDelta,
			droppedDelta,
			after.QueueLen,
		)
	}

	fmt.Printf("\nRemaining budget: %d cents\n", getResp.Remaining)
	fmt.Printf("Stats delta: processed=%d success=%d dropped=%d queue_len=%d\n",
		processedDelta, successDelta, droppedDelta, after.QueueLen)
	fmt.Println("DEMO PASS")

	return nil
}

func validateDemoResponses(responses []*pb.BidResponse) error {
	if len(responses) != demoRequestCount {
		return fmt.Errorf("expected %d responses, got %d", demoRequestCount, len(responses))
	}

	for index, resp := range responses {
		if resp == nil {
			return errors.New("received a nil bid response")
		}

		expectedID := demoRequestID(index + 1)
		if resp.RequestId != expectedID {
			return fmt.Errorf("response %d: expected request ID %s, got %q", index+1, expectedID, resp.RequestId)
		}

		if index < 2 {
			if !resp.Won {
				return fmt.Errorf("%s: expected accepted bid, got error %q", resp.RequestId, resp.Error)
			}
			if resp.Error != "" {
				return fmt.Errorf("%s: accepted bid also returned error %q", resp.RequestId, resp.Error)
			}
			if resp.AdvertiserId != demoAdvertiserID {
				return fmt.Errorf("%s: expected advertiser %s, got %q", resp.RequestId, demoAdvertiserID, resp.AdvertiserId)
			}
			if math.Abs(resp.BidPrice-1.10) > 0.000_001 {
				return fmt.Errorf("%s: expected a $1.10 bid, got $%.2f", resp.RequestId, resp.BidPrice)
			}
			continue
		}

		if resp.Won || resp.Error != "insufficient budget" {
			return fmt.Errorf("%s: expected insufficient-budget rejection, got won=%t error=%q", resp.RequestId, resp.Won, resp.Error)
		}
	}
	return nil
}

func demoRequestID(index int) string {
	return fmt.Sprintf("demo-%02d", index)
}

func fetchStats(ctx context.Context, client *http.Client, url string) (serviceStats, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return serviceStats{}, err
	}

	resp, err := client.Do(req)
	if err != nil {
		return serviceStats{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return serviceStats{}, fmt.Errorf("unexpected HTTP status %s", resp.Status)
	}

	var stats serviceStats
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		return serviceStats{}, err
	}
	return stats, nil
}

func envOrDefault(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}
