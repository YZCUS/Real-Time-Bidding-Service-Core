package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/YZCUS/rtb-service-core/internal/bidprocessor"
	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
	"github.com/go-redis/redis/v8"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const testBufferSize = 1024 * 1024

var testServerPrefixSequence atomic.Uint64

type shutdownGateBudget struct {
	started chan struct{}
	release chan struct{}
	calls   atomic.Int64
}

func (b *shutdownGateBudget) Allow(ctx context.Context, _ string, _ int64) (bool, error) {
	b.calls.Add(1)
	select {
	case b.started <- struct{}{}:
	default:
	}
	select {
	case <-b.release:
		return true, nil
	case <-ctx.Done():
		return false, ctx.Err()
	}
}

type shutdownTestStream struct {
	grpc.ServerStream
	ctx       context.Context
	requests  chan *pb.BidRequest
	responses chan *pb.BidResponse
}

func (s *shutdownTestStream) Context() context.Context {
	return s.ctx
}

func (s *shutdownTestStream) Send(response *pb.BidResponse) error {
	s.responses <- response
	return nil
}

func (s *shutdownTestStream) Recv() (*pb.BidRequest, error) {
	select {
	case request := <-s.requests:
		return request, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func setupTestServer(t *testing.T) (*BiddingServer, pb.BiddingServiceClient) {
	t.Helper()

	rdb := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:6380",
		DB:   4,
	})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		_ = rdb.Close()
		t.Fatalf("connect to test Redis: %v", err)
	}

	prefix := fmt.Sprintf("server-test:%d:%d", os.Getpid(), testServerPrefixSequence.Add(1))
	srv := newBiddingServerWithBudgetPrefix(rdb, prefix)
	srv.Start()

	listener := bufconn.Listen(testBufferSize)
	grpcServer := grpc.NewServer()
	pb.RegisterBiddingServiceServer(grpcServer, srv)
	go func() {
		_ = grpcServer.Serve(listener)
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(
		ctx,
		"bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		grpcServer.Stop()
		srv.Stop()
		t.Fatalf("dial in-memory gRPC server: %v", err)
	}

	t.Cleanup(func() {
		_ = conn.Close()
		grpcServer.Stop()
		_ = listener.Close()
		ctx := context.Background()
		var cursor uint64
		for {
			keys, next, scanErr := rdb.Scan(ctx, cursor, prefix+":*", 100).Result()
			if scanErr != nil {
				t.Errorf("scan test keys for cleanup: %v", scanErr)
				break
			}
			if len(keys) > 0 {
				if deleteErr := rdb.Del(ctx, keys...).Err(); deleteErr != nil {
					t.Errorf("delete test keys: %v", deleteErr)
					break
				}
			}
			cursor = next
			if cursor == 0 {
				break
			}
		}
		srv.Stop()
	})

	return srv, pb.NewBiddingServiceClient(conn)
}

func TestBiddingServerGeneratedClientRoundTrip(t *testing.T) {
	srv, client := setupTestServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	setResp, err := client.SetBudget(ctx, &pb.SetBudgetRequest{
		AdvertiserId: "adv-001",
		Amount:       220,
	})
	if err != nil {
		t.Fatalf("SetBudget failed: %v", err)
	}
	if !setResp.Success {
		t.Fatal("SetBudget was not successful")
	}

	stream, err := client.StreamBids(ctx)
	if err != nil {
		t.Fatalf("StreamBids failed: %v", err)
	}

	for i := 1; i <= 3; i++ {
		if err := stream.Send(&pb.BidRequest{
			RequestId:  fmt.Sprintf("request-%d", i),
			AdSlotId:   "homepage-hero",
			UserId:     "user",
			FloorPrice: 1.00,
		}); err != nil {
			t.Fatalf("send request %d: %v", i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close request stream: %v", err)
	}

	var responses []*pb.BidResponse
	for {
		response, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("receive response: %v", recvErr)
		}
		responses = append(responses, response)
	}

	if len(responses) != 3 {
		t.Fatalf("expected 3 responses before EOF, got %d", len(responses))
	}
	accepted := 0
	rejected := 0
	for i, response := range responses {
		switch {
		case response.Won:
			accepted++
			if response.Error != "" {
				t.Fatalf("response %d: accepted bid also had an error: %+v", i+1, response)
			}
			if math.Abs(response.BidPrice-1.10) > 0.000_001 {
				t.Fatalf("response %d: expected bid price 1.10, got %.4f", i+1, response.BidPrice)
			}
		case response.Error == "insufficient budget":
			rejected++
		default:
			t.Fatalf("response %d: unexpected result %+v", i+1, response)
		}
	}
	if accepted != 2 || rejected != 1 {
		t.Fatalf("expected 2 accepted and 1 rejected, got accepted=%d rejected=%d", accepted, rejected)
	}

	getResp, err := client.GetBudget(ctx, &pb.GetBudgetRequest{AdvertiserId: "adv-001"})
	if err != nil {
		t.Fatalf("GetBudget failed: %v", err)
	}
	if getResp.Remaining != 0 {
		t.Fatalf("expected zero remaining budget, got %d", getResp.Remaining)
	}

	stats := srv.Stats()
	if stats.Processed != 3 || stats.Success != 2 || stats.Dropped != 0 || stats.QueueLen != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestBiddingServerValidatesUnaryRequests(t *testing.T) {
	srv, client := setupTestServer(t)
	ctx := context.Background()

	if _, err := srv.SetBudget(ctx, nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nil SetBudget: expected InvalidArgument, got %v", err)
	}
	if _, err := srv.GetBudget(ctx, nil); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nil GetBudget: expected InvalidArgument, got %v", err)
	}
	if _, err := client.SetBudget(ctx, &pb.SetBudgetRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty advertiser SetBudget: expected InvalidArgument, got %v", err)
	}
	if _, err := client.SetBudget(ctx, &pb.SetBudgetRequest{
		AdvertiserId: "adv",
		Amount:       -1,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("negative amount SetBudget: expected InvalidArgument, got %v", err)
	}
	if _, err := client.GetBudget(ctx, &pb.GetBudgetRequest{
		AdvertiserId: "missing",
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing budget GetBudget: expected NotFound, got %v", err)
	}
}

func TestNewBiddingServerReturnsConnectionError(t *testing.T) {
	srv, err := NewBiddingServer("127.0.0.1:1")
	if err == nil {
		srv.Stop()
		t.Fatal("expected an unreachable Redis address to return an error")
	}
}

func TestNewBiddingServerDisablesAutomaticRedisRetries(t *testing.T) {
	srv, err := NewBiddingServer("127.0.0.1:6380")
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	defer srv.Stop()

	if got := srv.redis.Options().MaxRetries; got != 0 {
		t.Fatalf("expected zero Redis retries for non-idempotent deductions, got %d", got)
	}
}

func TestBeginShutdownDrainsAcceptedBidAndRejectsNewSubmissions(t *testing.T) {
	budget := &shutdownGateBudget{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
	config := bidprocessor.DefaultConfig()
	config.WorkerCount = 1
	config.QueueSize = 4
	config.BidTimeout = time.Second
	processor := bidprocessor.New(budget, config)
	processor.Start()
	defer processor.Stop()

	srv := &BiddingServer{
		processor: processor,
		drainCh:   make(chan struct{}),
	}
	streamCtx, cancelStream := context.WithCancel(context.Background())
	defer cancelStream()
	stream := &shutdownTestStream{
		ctx:       streamCtx,
		requests:  make(chan *pb.BidRequest, 2),
		responses: make(chan *pb.BidResponse, 1),
	}
	streamDone := make(chan error, 1)
	go func() {
		streamDone <- srv.StreamBids(stream)
	}()

	stream.requests <- &pb.BidRequest{
		RequestId:  "accepted-before-shutdown",
		AdSlotId:   "slot-1",
		FloorPrice: 1,
	}
	select {
	case <-budget.started:
	case <-time.After(time.Second):
		t.Fatal("accepted bid did not begin processing")
	}

	srv.BeginShutdown()
	stream.requests <- &pb.BidRequest{
		RequestId:  "submitted-after-shutdown",
		AdSlotId:   "slot-1",
		FloorPrice: 1,
	}

	select {
	case err := <-streamDone:
		t.Fatalf("stream ended before accepted work drained: %v", err)
	default:
	}

	close(budget.release)
	select {
	case response := <-stream.responses:
		if !response.Won || response.RequestId != "accepted-before-shutdown" {
			t.Fatalf("unexpected drained response: %+v", response)
		}
	case <-time.After(time.Second):
		t.Fatal("accepted response was not drained")
	}

	select {
	case err := <-streamDone:
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("expected draining stream to end with Unavailable, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("active stream deadlocked during shutdown")
	}

	if got := budget.calls.Load(); got != 1 {
		t.Fatalf("expected only the pre-shutdown bid to reach the budget, got %d calls", got)
	}
	if err := srv.StreamBids(&shutdownTestStream{ctx: context.Background()}); status.Code(err) != codes.Unavailable {
		t.Fatalf("new stream after shutdown: expected Unavailable, got %v", err)
	}
}
