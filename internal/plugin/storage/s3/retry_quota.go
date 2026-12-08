package s3

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/ratelimit"
	"github.com/aws/aws-sdk-go-v2/aws/retry"

	"github.com/cybertec-postgresql/pg_hardstorage/internal/output"
)

const (
	defaultRetryQuota    = 5000
	defaultRetryCost     = 5
	defaultRetryAttempts = 10
)

// retryLimits is the S3 client's retry quota and send-rate envelope.
//
// The SDK's token bucket fails the whole call when it is empty
// ("retry quota exceeded"). waitingRateLimit waits for a successful
// attempt to return a token instead, and lets one probe through every
// two seconds so waiters cannot stall each other permanently.
type retryLimits struct {
	quota    uint
	cost     uint
	attempts int
	sendRate float64
	ceiling  float64
	floor    float64
}

func retryLimitsFromQuery(q url.Values) (retryLimits, error) {
	limits := retryLimits{
		quota:    defaultRetryQuota,
		cost:     defaultRetryCost,
		attempts: defaultRetryAttempts,
		sendRate: defaultSendRate,
		ceiling:  defaultSendCeiling,
		floor:    defaultSendFloor,
	}
	var err error
	if limits.quota, err = queryUint(q, "retry_quota", limits.quota); err != nil {
		return retryLimits{}, err
	}
	if limits.cost, err = queryUint(q, "retry_cost", limits.cost); err != nil {
		return retryLimits{}, err
	}
	if limits.attempts, err = queryAttempts(q); err != nil {
		return retryLimits{}, err
	}
	if limits.sendRate, err = queryFloat(q, "send_rate", limits.sendRate); err != nil {
		return retryLimits{}, err
	}
	if limits.ceiling, err = queryFloat(q, "send_ceiling", limits.ceiling); err != nil {
		return retryLimits{}, err
	}
	if limits.floor, err = queryFloat(q, "send_floor", limits.floor); err != nil {
		return retryLimits{}, err
	}
	if limits.floor > limits.ceiling {
		return retryLimits{}, fmt.Errorf("s3: send_floor %v is above send_ceiling %v", limits.floor, limits.ceiling)
	}
	if limits.sendRate > limits.ceiling {
		limits.sendRate = limits.ceiling
	}
	if limits.sendRate < limits.floor {
		limits.sendRate = limits.floor
	}
	return limits, nil
}

func queryUint(q url.Values, key string, def uint) (uint, error) {
	raw := q.Get(key)
	if raw == "" {
		return def, nil
	}
	n, err := strconv.ParseUint(raw, 10, 32)
	if err != nil || n == 0 {
		return 0, fmt.Errorf("s3: %s=%q: want a positive integer", key, raw)
	}
	return uint(n), nil
}

func queryFloat(q url.Values, key string, def float64) (float64, error) {
	raw := q.Get(key)
	if raw == "" {
		return def, nil
	}
	n, err := strconv.ParseFloat(raw, 64)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("s3: %s=%q: want a positive number", key, raw)
	}
	return n, nil
}

func queryAttempts(q url.Values) (int, error) {
	raw := q.Get("retry_attempts")
	if raw == "" {
		raw = os.Getenv("AWS_MAX_ATTEMPTS")
	}
	if raw == "" {
		return defaultRetryAttempts, nil
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 {
		return 0, fmt.Errorf("s3: retry_attempts=%q: want a positive integer", raw)
	}
	return n, nil
}

func newRetryer(limits retryLimits) aws.Retryer {
	return retry.NewStandard(func(o *retry.StandardOptions) {
		o.MaxAttempts = limits.attempts
		o.RetryCost = limits.cost
		o.RetryTimeoutCost = limits.cost * 2
		o.RateLimiter = newWaitingRateLimit(limits.quota)
	})
}

// waitingRateLimit is a token bucket that blocks when the bucket is
// empty. Tokens come back when an attempt succeeds. One probe request
// is allowed every two seconds so a set of waiters can make progress
// when nothing in flight is left to refund a token.
type waitingRateLimit struct {
	inner     *ratelimit.TokenRateLimit
	mu        sync.Mutex
	lastProbe time.Time
}

func newWaitingRateLimit(tokens uint) *waitingRateLimit {
	return &waitingRateLimit{inner: ratelimit.NewTokenRateLimit(tokens)}
}

func (w *waitingRateLimit) AddTokens(v uint) error {
	return w.inner.AddTokens(v)
}

func (w *waitingRateLimit) GetToken(ctx context.Context, cost uint) (func() error, error) {
	start := time.Now()
	warned := false
	for {
		release, err := w.inner.GetToken(ctx, cost)
		if err == nil {
			if warned {
				logS3(output.SeverityInfo, "retry_quota_resumed", map[string]any{
					"waited_ms": time.Since(start).Milliseconds(),
				})
			}
			return release, nil
		}
		var exceeded ratelimit.QuotaExceededError
		if !errors.As(err, &exceeded) {
			return nil, err
		}
		if !warned {
			warned = true
			logS3(output.SeverityWarning, "retry_quota_wait", map[string]any{
				"available": exceeded.Available,
				"requested": exceeded.Requested,
			})
		}
		if time.Since(start) >= 2*time.Second && w.allowProbe() {
			logS3(output.SeverityWarning, "retry_quota_probe", map[string]any{
				"cost": cost,
			})
			_ = w.inner.AddTokens(cost)
			continue
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}

func (w *waitingRateLimit) allowProbe() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.lastProbe.IsZero() && time.Since(w.lastProbe) < 2*time.Second {
		return false
	}
	w.lastProbe = time.Now()
	return true
}
