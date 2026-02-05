package bidprocessor

import (
	"context"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/YZCUS/rtb-service-core/internal/budgetlimiter"
	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
)

// Config holds processor configuration
type Config struct {
	WorkerCount   int           // Number of worker goroutines
	QueueSize     int           // Size of the request queue buffer
	BidTimeout    time.Duration // Timeout for processing a single bid
	DefaultBidCPM int64         // Default bid cost per mille (in cents)
}

// DefaultConfig returns sensible defaults for high-throughput bidding
func DefaultConfig() Config {
	return Config{
		WorkerCount:   100,
		QueueSize:     10000, // Buffer for 10k requests
		BidTimeout:    50 * time.Millisecond,
		DefaultBidCPM: 100, // $1.00 CPM in cents
	}
}

// Processor implements a high-concurrency bid processor using worker pool pattern
type Processor struct {
	config       Config
	budget       *budgetlimiter.Limiter
	requestQueue chan *bidJob
	wg           sync.WaitGroup
	ctx          context.Context
	cancel       context.CancelFunc

	// Metrics
	processedCount atomic.Int64
	successCount   atomic.Int64
	droppedCount   atomic.Int64
}

// bidJob wraps a request with its response channel
type bidJob struct {
	request    *pb.BidRequest
	responseCh chan *pb.BidResponse
}

// New creates a new bid processor
func New(budget *budgetlimiter.Limiter, config Config) *Processor {
	ctx, cancel := context.WithCancel(context.Background())
	return &Processor{
		config:       config,
		budget:       budget,
		requestQueue: make(chan *bidJob, config.QueueSize),
		ctx:          ctx,
		cancel:       cancel,
	}
}

// Start spawns worker goroutines to process bids
func (p *Processor) Start() {
	log.Printf("[Processor] Starting %d workers with queue size %d", p.config.WorkerCount, p.config.QueueSize)

	for i := 0; i < p.config.WorkerCount; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
}

// worker is a single goroutine that processes bids from the queue
func (p *Processor) worker(_ int) {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			return
		case job, ok := <-p.requestQueue:
			if !ok {
				return
			}
			p.processBid(job)
		}
	}
}

// processBid handles a single bid request
func (p *Processor) processBid(job *bidJob) {
	p.processedCount.Add(1)

	req := job.request
	response := &pb.BidResponse{
		RequestId: req.RequestId,
	}

	// Simulate bid decision - in production this would be more complex
	advertiserID := "adv-001"        // Would come from matching/targeting logic
	bidPrice := req.FloorPrice * 1.1 // Bid 10% above floor
	bidCost := int64(bidPrice * 100) // Convert to cents

	// Check and deduct budget atomically
	allowed, err := p.budget.Allow(p.ctx, advertiserID, bidCost)
	if err != nil {
		response.Error = err.Error()
		job.responseCh <- response
		return
	}

	if !allowed {
		response.Error = "insufficient budget"
		job.responseCh <- response
		return
	}

	// Budget deducted, prepare winning response
	response.AdvertiserId = advertiserID
	response.BidPrice = bidPrice
	response.AdCreativeId = "creative-123"
	response.Won = true

	p.successCount.Add(1)
	job.responseCh <- response
}

// Submit enqueues a bid request for processing (non-blocking)
// Returns a channel that will receive the response
func (p *Processor) Submit(req *pb.BidRequest) <-chan *pb.BidResponse {
	responseCh := make(chan *pb.BidResponse, 1)

	job := &bidJob{
		request:    req,
		responseCh: responseCh,
	}

	select {
	case p.requestQueue <- job:
		// Successfully enqueued
	default:
		// Queue full, drop request
		p.droppedCount.Add(1)
		response := &pb.BidResponse{
			RequestId: req.RequestId,
			Error:     "queue full",
		}
		responseCh <- response
	}

	return responseCh
}

// SubmitSync submits a bid and waits for the response
func (p *Processor) SubmitSync(req *pb.BidRequest) *pb.BidResponse {
	responseCh := p.Submit(req)

	select {
	case resp := <-responseCh:
		return resp
	case <-time.After(p.config.BidTimeout):
		return &pb.BidResponse{
			RequestId: req.RequestId,
			Error:     "timeout",
		}
	}
}

// Stop gracefully shuts down the processor
func (p *Processor) Stop() {
	log.Println("[Processor] Shutting down...")
	p.cancel()
	close(p.requestQueue)
	p.wg.Wait()
	log.Printf("[Processor] Shutdown complete. Processed: %d, Success: %d, Dropped: %d",
		p.processedCount.Load(), p.successCount.Load(), p.droppedCount.Load())
}

// Stats returns current processor statistics
type Stats struct {
	Processed int64
	Success   int64
	Dropped   int64
	QueueLen  int
}

func (p *Processor) Stats() Stats {
	return Stats{
		Processed: p.processedCount.Load(),
		Success:   p.successCount.Load(),
		Dropped:   p.droppedCount.Load(),
		QueueLen:  len(p.requestQueue),
	}
}
