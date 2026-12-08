package s3

import (
	"context"
	"math"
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

func TestPacerAdjust_HoldsForRare503sAndEasesWhenCommon(t *testing.T) {
	p := newPacer(32, 500, 20)
	p.adjust(3, 100) // 3%: retry these, hold the rate
	if got := p.target(); got != 32 {
		t.Fatalf("rate after rare 503s = %v, want 32", got)
	}
	p.adjust(0, 100)
	if got := p.target(); math.Abs(got-35.2) > 0.001 {
		t.Fatalf("rate after a clean window = %v, want 35.2", got)
	}
	p.adjust(20, 100) // 20%: cut by 30%
	if got := p.target(); math.Abs(got-24.64) > 0.001 {
		t.Fatalf("rate after heavy 503s = %v, want 24.64", got)
	}
}

func TestPacerAdjust_StopsAtCeilingAndFloor(t *testing.T) {
	p := newPacer(480, 500, 20)
	p.adjust(0, 10)
	if got := p.target(); got != 500 {
		t.Fatalf("ceiling = %v, want 500", got)
	}
	low := newPacer(22, 500, 20)
	low.adjust(100, 100)
	if got := low.target(); got != 20 {
		t.Fatalf("floor = %v, want 20", got)
	}
}
