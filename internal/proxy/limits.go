package proxy

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shreyashyadav1/switchyard/internal/auth"
	"github.com/shreyashyadav1/switchyard/internal/config"
	"github.com/shreyashyadav1/switchyard/internal/limits"
)

// Limits store operations, as named in metrics and logs.
const (
	opRateLimit    = "rate_limit"
	opBudgetCheck  = "budget_check"
	opBudgetRecord = "budget_record"
)

// storeWarnEvery spaces out the warnings about an unreachable limits store,
// so an outage logs one line per interval instead of one per request.
const storeWarnEvery = 10 * time.Second

// storeHealth tracks limits store failures for logging.
type storeHealth struct {
	// warned is set when a failure is logged, and cleared (with an info
	// line) by the next call that succeeds.
	warned     atomic.Bool
	mu         sync.Mutex
	lastWarn   time.Time
	suppressed int
}

func (g *Gateway) openLimits() error {
	// g.now is read on each call so tests can swap the clock after New.
	clock := func() time.Time { return g.now() }
	if g.cfg.Limits.Store != config.StoreRedis {
		g.limits = limits.NewMemory(clock)
		return nil
	}
	r := g.cfg.Limits.Redis
	store, err := limits.NewRedis(limits.RedisOptions{
		URL:       r.URL,
		KeyPrefix: r.KeyPrefix,
		Timeout:   r.Timeout,
		Now:       clock,
	})
	if err != nil {
		return err
	}
	g.limits = store
	g.failOpen = r.FailureMode == config.FailOpen
	result := "allowed"
	if !g.failOpen {
		result = "rejected"
	}
	g.metrics.LimitsErrors.WithLabelValues(opRateLimit, result)
	g.metrics.LimitsErrors.WithLabelValues(opBudgetCheck, result)
	g.metrics.LimitsErrors.WithLabelValues(opBudgetRecord, "lost")
	g.log.Info("limits store",
		slog.String("store", config.StoreRedis),
		slog.String("url", limits.RedactURL(r.URL)),
		slog.String("key_prefix", r.KeyPrefix),
		slog.String("timeout", r.Timeout.String()),
		slog.String("failure_mode", r.FailureMode))
	return nil
}

// PingLimits checks that the limits store answers. The memory store always
// does.
func (g *Gateway) PingLimits(ctx context.Context) error { return g.limits.Ping(ctx) }

// admit applies id's rate limit and daily budget. When the request must not
// go ahead it writes the error response and returns false.
//
// The budget is checked here and the actual cost added by recordSpend once
// the response is in, because the cost is known only then. Requests already
// in flight when a key reaches its budget are still served, on every replica.
func (g *Gateway) admit(ctx context.Context, w http.ResponseWriter, id auth.Identity) bool {
	if id.RequestsPerMinute > 0 {
		start := time.Now()
		ok, wait, err := g.limits.Allow(ctx, id.Name, id.RequestsPerMinute)
		g.storeDone(opRateLimit, start, err)
		switch {
		case err != nil:
			if !g.storeFailed(ctx, w, opRateLimit, id.Name, err) {
				return false
			}
		case !ok:
			w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(wait.Seconds()))))
			writeError(w, http.StatusTooManyRequests, "rate_limit_error", "rate_limit_exceeded",
				fmt.Sprintf("Rate limit of %d requests per minute exceeded.", id.RequestsPerMinute))
			return false
		}
	}
	if id.DailyBudgetUSD > 0 {
		start := time.Now()
		spent, err := g.limits.Spent(ctx, id.Name)
		g.storeDone(opBudgetCheck, start, err)
		switch {
		case err != nil:
			if !g.storeFailed(ctx, w, opBudgetCheck, id.Name, err) {
				return false
			}
		case spent >= id.DailyBudgetUSD:
			writeError(w, http.StatusTooManyRequests, "insufficient_quota", "insufficient_quota",
				fmt.Sprintf("Daily budget of $%.2f is used up; it resets at 00:00 UTC.", id.DailyBudgetUSD))
			return false
		}
	}
	return true
}

// recordSpend adds a served request's cost to its key's spend for the day.
// It doesn't use the request's context: a client that leaves mid-stream has
// still been billed by the upstream.
func (g *Gateway) recordSpend(key string, usd float64) {
	if usd <= 0 {
		return
	}
	start := time.Now()
	err := g.limits.Add(context.Background(), key, usd)
	g.storeDone(opBudgetRecord, start, err)
	if err != nil {
		g.metrics.LimitsErrors.WithLabelValues(opBudgetRecord, "lost").Inc()
		g.warnStore(opBudgetRecord, key, "lost", err, slog.Float64("cost_usd", usd))
	}
}

// storeFailed handles a failed check on the request path: it counts and logs
// the failure, then either lets the request go ahead without that check
// (failure_mode open) or answers 503 (closed). It returns whether the
// request may go ahead.
func (g *Gateway) storeFailed(ctx context.Context, w http.ResponseWriter, op, key string, err error) bool {
	if errors.Is(ctx.Err(), context.Canceled) {
		// The client left: nobody is waiting for an answer, and it says
		// nothing about the store. A passed request deadline is handled
		// below, so the client still gets a response.
		return false
	}
	if g.failOpen {
		g.metrics.LimitsErrors.WithLabelValues(op, "allowed").Inc()
		g.warnStore(op, key, "allowed", err)
		return true
	}
	g.metrics.LimitsErrors.WithLabelValues(op, "rejected").Inc()
	g.warnStore(op, key, "rejected", err)
	w.Header().Set("Retry-After", "1")
	writeError(w, http.StatusServiceUnavailable, "server_error", "limits_unavailable",
		"The gateway can't check this key's rate limit and budget right now; try again shortly.")
	return false
}

// storeDone records a store call's duration and, after a logged failure,
// notes that the store answers again.
func (g *Gateway) storeDone(op string, start time.Time, err error) {
	g.metrics.LimitsDuration.WithLabelValues(op).Observe(time.Since(start).Seconds())
	if err == nil && g.limitsState.warned.Load() && g.limitsState.warned.CompareAndSwap(true, false) {
		g.log.Info("limits store reachable again", slog.String("operation", op))
	}
}

// warnStore logs a store failure at warn level, at most once every
// storeWarnEvery; the line says how many failures it held back since the
// last one.
func (g *Gateway) warnStore(op, key, result string, err error, extra ...slog.Attr) {
	now := g.now()
	h := &g.limitsState
	h.mu.Lock()
	if !h.lastWarn.IsZero() && now.Sub(h.lastWarn) < storeWarnEvery {
		h.suppressed++
		h.mu.Unlock()
		return
	}
	suppressed := h.suppressed
	h.lastWarn, h.suppressed = now, 0
	h.mu.Unlock()
	h.warned.Store(true)

	attrs := append([]slog.Attr{
		slog.String("operation", op),
		slog.String("key", key),
		slog.String("result", result),
		slog.String("error", err.Error()),
		slog.Int("suppressed", suppressed),
	}, extra...)
	g.log.LogAttrs(context.Background(), slog.LevelWarn, "limits store unavailable", attrs...)
}
