package bidprocessor

import (
	"context"
	"errors"
	"log"
	"math"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/YZCUS/rtb-service-core/internal/proto/bidding"
)

const (
	advertiserID       = "adv-001"
	creativeID         = "creative-123"
	processorStopped   = "processor stopped"
	invalidRequest     = "invalid request"
	missingRequestID   = "request_id is required"
	missingAdSlotID    = "ad_slot_id is required"
	requestIDTooLong   = "request_id is too long"
	adSlotIDTooLong    = "ad_slot_id is too long"
	userIDTooLong      = "user_id is too long"
	invalidFloorPrice  = "invalid floor price"
	insufficientBudget = "insufficient budget"
	budgetUnavailable  = "budget store unavailable"
	bidTimedOut        = "timeout"
)

const (
	maxRequestIDBytes = 128
	maxAdSlotIDBytes  = 256
	maxUserIDBytes    = 256
)

const (
	jobQueued int32 = iota
	jobProcessing
	jobCanceled
)

// Budget enforces an advertiser's available budget. Implementations must honor
// ctx before committing a deduction; a successful return is treated as final.
type Budget interface {
	Allow(ctx context.Context, advertiserID string, cost int64) (bool, error)
}

// Config holds processor configuration
type Config struct {
	WorkerCount     int           // Number of worker goroutines
	QueueSize       int           // Size of the request queue buffer
	BidTimeout      time.Duration // Timeout for processing a single bid
	DefaultBidCents int64         // Minimum bid in cents
}

// DefaultConfig returns sensible defaults for high-throughput bidding
func DefaultConfig() Config {
	return Config{
		WorkerCount:     100,
		QueueSize:       10000, // Buffer for 10k requests
		BidTimeout:      50 * time.Millisecond,
		DefaultBidCents: 100, // $1.00 minimum bid
	}
}

// Processor implements a high-concurrency bid processor using worker pool pattern
type Processor struct {
	config       Config
	budget       Budget
	requestQueue chan *bidJob
	wg           sync.WaitGroup
	ctx          context.Context
	cancel       context.CancelFunc
	mu           sync.Mutex
	started      bool
	stopped      bool
	stopOnce     sync.Once

	// Metrics
	processedCount atomic.Int64
	successCount   atomic.Int64
	droppedCount   atomic.Int64
}

// bidJob wraps a request with its response channel
type bidJob struct {
	request    *pb.BidRequest
	ctx        context.Context
	cancel     context.CancelFunc
	responseCh chan *pb.BidResponse
	response   sync.Once
	state      atomic.Int32
	timeoutMu  sync.Mutex
	stopTimer  func() bool
}

func (j *bidJob) respond(response *pb.BidResponse) {
	j.response.Do(func() {
		j.timeoutMu.Lock()
		stopTimer := j.stopTimer
		j.timeoutMu.Unlock()
		if stopTimer != nil {
			stopTimer()
		}

		j.responseCh <- response
		close(j.responseCh)
		j.cancel()
	})
}

func (j *bidJob) setTimerStop(stop func() bool) {
	j.timeoutMu.Lock()
	j.stopTimer = stop
	j.timeoutMu.Unlock()
}

func (j *bidJob) beginProcessing() bool {
	return j.state.CompareAndSwap(jobQueued, jobProcessing)
}

func (j *bidJob) cancelBeforeProcessing() bool {
	return j.state.CompareAndSwap(jobQueued, jobCanceled)
}

// New creates a new bid processor
func New(budget Budget, config Config) *Processor {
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
	p.mu.Lock()
	if p.started || p.stopped {
		p.mu.Unlock()
		return
	}
	p.started = true

	log.Printf("[Processor] Starting %d workers with queue size %d", p.config.WorkerCount, p.config.QueueSize)

	for i := 0; i < p.config.WorkerCount; i++ {
		p.wg.Add(1)
		go p.worker(i)
	}
	p.mu.Unlock()
}

// worker is a single goroutine that processes bids from the queue
func (p *Processor) worker(_ int) {
	defer p.wg.Done()

	for {
		select {
		case <-p.ctx.Done():
			return
		case job := <-p.requestQueue:
			if !job.beginProcessing() {
				continue
			}
			p.processBid(job)
		}
	}
}

// processBid handles a single bid request
func (p *Processor) processBid(job *bidJob) {
	if p.ctx.Err() != nil {
		job.respond(errorResponse(job.request, processorStopped))
		return
	}
	if err := job.ctx.Err(); err != nil {
		job.respond(errorResponse(job.request, contextError(err)))
		return
	}

	p.processedCount.Add(1)

	req := job.request
	response := &pb.BidResponse{
		RequestId: req.RequestId,
	}

	bidCost, ok := p.bidCost(req.FloorPrice)
	if !ok {
		response.Error = invalidFloorPrice
		job.respond(response)
		return
	}

	// Check and deduct budget atomically
	if p.ctx.Err() != nil {
		job.respond(errorResponse(req, processorStopped))
		return
	}
	if err := job.ctx.Err(); err != nil {
		job.respond(errorResponse(req, contextError(err)))
		return
	}

	allowed, err := p.budget.Allow(job.ctx, advertiserID, bidCost)
	if err != nil {
		switch {
		case p.ctx.Err() != nil:
			response.Error = processorStopped
		case job.ctx.Err() != nil:
			response.Error = contextError(job.ctx.Err())
		case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
			response.Error = contextError(err)
		default:
			log.Printf("[Processor] budget authorization failed for request %q: %v", req.RequestId, err)
			response.Error = budgetUnavailable
		}
		job.respond(response)
		return
	}

	if !allowed {
		response.Error = insufficientBudget
		job.respond(response)
		return
	}

	// Budget deducted, prepare winning response
	response.AdvertiserId = advertiserID
	response.BidPrice = float64(bidCost) / 100
	response.AdCreativeId = creativeID
	response.Won = true

	p.successCount.Add(1)
	job.respond(response)
}

// Submit enqueues a bid request for processing (non-blocking)
// Returns a channel that will receive the response
func (p *Processor) Submit(req *pb.BidRequest) <-chan *pb.BidResponse {
	return p.SubmitContext(context.Background(), req)
}

// SubmitContext enqueues a bid request with caller cancellation and a per-bid deadline.
func (p *Processor) SubmitContext(ctx context.Context, req *pb.BidRequest) <-chan *pb.BidResponse {
	responseCh := make(chan *pb.BidResponse, 1)

	if err := validateRequest(req); err != "" {
		responseCh <- errorResponse(req, err)
		close(responseCh)
		return responseCh
	}

	jobCtx, cancel := context.WithCancel(ctx)
	stopProcessorCancellation := context.AfterFunc(p.ctx, cancel)
	if p.config.BidTimeout > 0 {
		var timeoutCancel context.CancelFunc
		jobCtx, timeoutCancel = context.WithTimeout(jobCtx, p.config.BidTimeout)
		originalCancel := cancel
		cancel = func() {
			stopProcessorCancellation()
			timeoutCancel()
			originalCancel()
		}
	} else {
		originalCancel := cancel
		cancel = func() {
			stopProcessorCancellation()
			originalCancel()
		}
	}

	job := &bidJob{
		request:    req,
		ctx:        jobCtx,
		cancel:     cancel,
		responseCh: responseCh,
	}
	job.setTimerStop(context.AfterFunc(jobCtx, func() {
		if !job.cancelBeforeProcessing() {
			return
		}

		message := contextError(jobCtx.Err())
		if p.ctx.Err() != nil {
			message = processorStopped
		}
		job.respond(errorResponse(req, message))
	}))

	if err := jobCtx.Err(); err != nil {
		message := contextError(err)
		if p.ctx.Err() != nil {
			message = processorStopped
		}
		job.respond(errorResponse(req, message))
		return responseCh
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	if p.stopped {
		job.respond(errorResponse(req, processorStopped))
		return responseCh
	}

	select {
	case p.requestQueue <- job:
		// Successfully enqueued
	default:
		// Queue full, drop request
		p.droppedCount.Add(1)
		job.respond(errorResponse(req, "queue full"))
	}

	return responseCh
}

// SubmitSync submits a bid and waits for the response
func (p *Processor) SubmitSync(req *pb.BidRequest) *pb.BidResponse {
	return <-p.Submit(req)
}

// Stop gracefully shuts down the processor
func (p *Processor) Stop() {
	p.stopOnce.Do(func() {
		log.Println("[Processor] Shutting down...")

		p.mu.Lock()
		p.stopped = true
		p.cancel()
		p.mu.Unlock()

		p.wg.Wait()
		p.failQueuedJobs()

		log.Printf("[Processor] Shutdown complete. Processed: %d, Success: %d, Dropped: %d",
			p.processedCount.Load(), p.successCount.Load(), p.droppedCount.Load())
	})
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

func (p *Processor) bidCost(floorPrice float64) (int64, bool) {
	// The floor is in dollars. Multiplying by 110 converts it to cents and
	// applies the 10% markup in one operation.
	floorBidCents := floorPrice * 110
	if math.IsNaN(floorBidCents) || math.IsInf(floorBidCents, 0) ||
		floorBidCents < 0 || floorBidCents >= float64(uint64(1)<<63) {
		return 0, false
	}

	// Avoid charging an extra cent for floating-point noise at an exact
	// cent boundary, while still rounding every real fractional cent upward.
	nearestCent := math.Round(floorBidCents)
	if math.Abs(floorBidCents-nearestCent) <= 1e-9 {
		floorBidCents = nearestCent
	}

	cost := int64(math.Ceil(floorBidCents))
	if cost < p.config.DefaultBidCents {
		cost = p.config.DefaultBidCents
	}
	if cost < 0 {
		return 0, false
	}
	return cost, true
}

func (p *Processor) failQueuedJobs() {
	for {
		select {
		case job := <-p.requestQueue:
			job.respond(errorResponse(job.request, processorStopped))
		default:
			return
		}
	}
}

func validateRequest(req *pb.BidRequest) string {
	if req == nil {
		return invalidRequest
	}
	if req.RequestId == "" {
		return missingRequestID
	}
	if req.AdSlotId == "" {
		return missingAdSlotID
	}
	if len(req.RequestId) > maxRequestIDBytes {
		return requestIDTooLong
	}
	if len(req.AdSlotId) > maxAdSlotIDBytes {
		return adSlotIDTooLong
	}
	if len(req.UserId) > maxUserIDBytes {
		return userIDTooLong
	}
	if math.IsNaN(req.FloorPrice) || math.IsInf(req.FloorPrice, 0) || req.FloorPrice < 0 {
		return invalidFloorPrice
	}
	return ""
}

func errorResponse(req *pb.BidRequest, message string) *pb.BidResponse {
	response := &pb.BidResponse{Error: message}
	if req != nil {
		response.RequestId = req.RequestId
	}
	return response
}

func contextError(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return bidTimedOut
	}
	return err.Error()
}
