package s3

import (
	"context"
	"net/url"
	"testing"
	"time"
)

func TestRetryLimitsFromQuery_Defaults(t *testing.T) {
	t.Setenv("AWS_MAX_ATTEMPTS", "")
	limits, err := retryLimitsFromQuery(url.Values{})
	if err != nil {
		t.Fatal(err)
	}
	if limits.quota != defaultRetryQuota || limits.cost != defaultRetryCost || limits.attempts != defaultRetryAttempts {
		t.Fatalf("limits = %+v", limits)
	}
	if limits.sendRate != defaultSendRate || limits.ceiling != defaultSendCeiling || limits.floor != defaultSendFloor {
		t.Fatalf("send limits = %+v", limits)
	}
}

func TestRetryLimitsFromQuery_RejectsZero(t *testing.T) {
	if _, err := retryLimitsFromQuery(url.Values{"retry_quota": {"0"}}); err == nil {
		t.Fatal("retry_quota=0 must be rejected")
	}
}

func TestWaitingRateLimit_WaitsForRefund(t *testing.T) {
	w := newWaitingRateLimit(5)
	ctx := context.Background()
	release, err := w.GetToken(ctx, 5)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := w.GetToken(ctx, 5); err != nil {
			t.Error(err)
		}
	}()
	time.Sleep(100 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("second GetToken returned before a token was refunded")
	default:
	}
	if err := release(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("GetToken did not resume after the token was refunded")
	}
}

func TestPacerAdjust_HalvesOnThrottleAndClimbsWhenClean(t *testing.T) {
	p := newPacer(32, 500, 4)
	p.adjust(3, 100) // 3% throttled
	if got := p.target(); got != 16 {
		t.Fatalf("rate after throttle = %v, want 16", got)
	}
	p.adjust(0, 100)
	if got := p.target(); got != 20 {
		t.Fatalf("rate after a clean window = %v, want 20", got)
	}
}

func TestPacerAdjust_StopsAtCeilingAndFloor(t *testing.T) {
	p := newPacer(400, 500, 4)
	p.adjust(0, 10)
	p.adjust(0, 10)
	if got := p.target(); got != 500 {
		t.Fatalf("ceiling = %v, want 500", got)
	}
	low := newPacer(6, 500, 4)
	low.adjust(10, 10)
	if got := low.target(); got != 4 {
		t.Fatalf("floor = %v, want 4", got)
	}
}
