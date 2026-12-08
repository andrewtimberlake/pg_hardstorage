package s3

import (
	"context"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cybertec-postgresql/pg_hardstorage/internal/output"
)

const (
	defaultSendRate    = 32
	defaultSendCeiling = 500
	defaultSendFloor   = 20
	sendRateInterval   = 5 * time.Second
	throttleHoldBelow  = 0.05
	throttleEaseBelow  = 0.15
)

// pacer caps how many HTTP requests leave per second. B2 answers both
// account rate limits (SlowDown) and a busy vault (ServiceUnavailable)
// with HTTP 503, and the response body can be read only once, so every
// 503 is treated as a throttle. A clean window raises the target by
// 10%. Below 5% 503s the rate holds, because B2 expects those to be
// retried. A higher share eases the rate down, and 15% or more cuts it
// by 30%. The ceiling is the account request limit.
type pacer struct {
	mu      sync.Mutex
	rate    float64
	ceiling float64
	floor   float64
	tokens  float64
	updated time.Time
}

func newPacer(rate, ceiling, floor float64) *pacer {
	return &pacer{
		rate:    rate,
		ceiling: ceiling,
		floor:   floor,
		tokens:  rate,
		updated: time.Now(),
	}
}

func (p *pacer) wait(ctx context.Context) error {
	for {
		p.mu.Lock()
		now := time.Now()
		elapsed := now.Sub(p.updated).Seconds()
		if elapsed > 0 {
			p.tokens = math.Min(p.rate, p.tokens+elapsed*p.rate)
			p.updated = now
		}
		if p.tokens >= 1 {
			p.tokens--
			p.mu.Unlock()
			return nil
		}
		need := (1 - p.tokens) / p.rate
		p.mu.Unlock()
		timer := time.NewTimer(time.Duration(need * float64(time.Second)))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (p *pacer) target() float64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rate
}

// adjust moves the target from one measurement window. throttled and
// requests are the counts for that window.
func (p *pacer) adjust(throttled, requests uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if requests == 0 {
		return
	}
	frac := float64(throttled) / float64(requests)
	switch {
	case frac == 0:
		p.rate = math.Min(p.ceiling, p.rate*1.1)
	case frac < throttleHoldBelow:
	case frac < throttleEaseBelow:
		p.rate = math.Max(p.floor, p.rate*0.9)
	default:
		p.rate = math.Max(p.floor, p.rate*0.7)
	}
	if p.tokens > p.rate {
		p.tokens = p.rate
	}
}

// trafficMeter counts HTTP calls and publishes a rate every few seconds.
type trafficMeter struct {
	pacer     *pacer
	requests  atomic.Uint64
	throttled atomic.Uint64
	bytes     atomic.Int64
}

func newTrafficMeter(limits retryLimits) *trafficMeter {
	return &trafficMeter{pacer: newPacer(limits.sendRate, limits.ceiling, limits.floor)}
}

func (m *trafficMeter) start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(sendRateInterval)
		defer ticker.Stop()
		var prevReq, prevThrottle uint64
		var prevBytes int64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				req := m.requests.Load()
				throttles := m.throttled.Load()
				sent := m.bytes.Load()
				dReq := req - prevReq
				dThrottle := throttles - prevThrottle
				dBytes := sent - prevBytes
				prevReq, prevThrottle, prevBytes = req, throttles, sent
				m.pacer.adjust(dThrottle, dReq)
				if dReq == 0 {
					continue
				}
				logS3(output.SeverityInfo, "request_rate", map[string]any{
					"requests":         dReq,
					"req_per_sec":      float64(dReq) / sendRateInterval.Seconds(),
					"http_503":         dThrottle,
					"bytes_sent":       dBytes,
					"send_rate_target": m.pacer.target(),
				})
			}
		}
	}()
}

// meteringClient paces and counts every attempt, including SDK retries.
type meteringClient struct {
	inner interface {
		Do(*http.Request) (*http.Response, error)
	}
	meter *trafficMeter
}

func (c *meteringClient) Do(req *http.Request) (*http.Response, error) {
	if err := c.meter.pacer.wait(req.Context()); err != nil {
		return nil, err
	}
	c.meter.requests.Add(1)
	if req.ContentLength > 0 {
		c.meter.bytes.Add(req.ContentLength)
	}
	resp, err := c.inner.Do(req)
	if resp != nil && resp.StatusCode == http.StatusServiceUnavailable {
		c.meter.throttled.Add(1)
	}
	return resp, err
}
