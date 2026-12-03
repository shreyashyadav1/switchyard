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
	g.metrics.LimitsErrors.WithLabelValues(opBudgetRecord, spendNotRecorded)
	g.metrics.LimitsErrors.WithLabelValues(opBudgetRecord, spendUnknown)
	// skip_verify=true in the URL turns certificate checks off; the redacted
	// URL drops the query, so say so here, at warn level.
	level := slog.LevelInfo
	if store.TLS() == limits.TLSUnverified {
		level = slog.LevelWarn
	}
	g.log.LogAttrs(context.Background(), level, "limits store",
		slog.String("store", config.StoreRedis),
		slog.String("url", limits.RedactURL(r.URL)),
		slog.String("tls", store.TLS()),
		slog.String("key_prefix", r.KeyPrefix),
		slog.String("timeout", r.Timeout.String()),
		slog.String("failure_mode", r.FailureMode))
	return nil
}

// What became of spend that couldn't be added to the store.
const (
	// spendNotRecorded: certainly not in the counter. Redis answered with an
	// error, the command was never sent, or it was skipped because the store
	// had already failed during the request.
	spendNotRecorded = "not_recorded"
	// spendUnknown: a timeout or a dropped connection after the command was
	// sent; Redis may or may not have added it.
	spendUnknown = "unknown"
)

// PingLimits checks that the limits store answers. The memory store always
// does.
func (g *Gateway) PingLimits(ctx context.Context) error { return g.limits.Ping(ctx) }

// admit applies id's rate limit and daily budget. When the request must not
// go ahead it writes the error response and returns false.
//
// The budget is checked here and the actual cost added by recordSpend once
// the response is in, because the cost is known only then. Requests already
// in flight when a key reaches its budget are still served, on every replica.
//
// Once a store call fails, the request makes no more of them: the failure
// mode applies to the checks left, and its spend isn't recorded, so a
// stalled Redis costs a request one timeout rather than three.
func (g *Gateway) admit(ctx context.Context, w http.ResponseWriter, id auth.Identity, ex *exchange) bool {
	if id.RequestsPerMinute > 0 {
		start := time.Now()
		ok, wait, err := g.limits.Allow(ctx, id.Name, id.RequestsPerMinute)
		g.storeDone(opRateLimit, start, err)
		switch {
		case err != nil:
			ex.limitsFailed = true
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
		if ex.limitsFailed {
			// Only failure_mode open gets here: skip the check, unenforced
			// like the one that failed.
			g.metrics.LimitsErrors.WithLabelValues(opBudgetCheck, "allowed").Inc()
			return true
		}
		start := time.Now()
		spent, err := g.limits.Spent(ctx, id.Name)
		g.storeDone(opBudgetCheck, start, err)
		switch {
		case err != nil:
			ex.limitsFailed = true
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
// Only keys with a budget: nothing reads the others' spend, and their cost
// still reaches switchyard_cost_usd_total. It doesn't use the request's
// context: a client that leaves mid-stream has still been billed by the
// upstream.
func (g *Gateway) recordSpend(id auth.Identity, usd float64, ex *exchange) {
	if usd <= 0 || id.DailyBudgetUSD <= 0 {
		return
	}
	if ex.limitsFailed {
		g.metrics.LimitsErrors.WithLabelValues(opBudgetRecord, spendNotRecorded).Inc()
		g.metrics.LimitsUnrecordedUSD.WithLabelValues(id.Name, spendNotRecorded).Add(usd)
		return
	}
	start := time.Now()
	err := g.limits.Add(context.Background(), id.Name, usd)
	g.storeDone(opBudgetRecord, start, err)
	if err != nil {
		outcome := spendUnknown
		if limits.NotRecorded(err) {
			outcome = spendNotRecorded
		}
		g.metrics.LimitsErrors.WithLabelValues(opBudgetRecord, outcome).Inc()
		g.metrics.LimitsUnrecordedUSD.WithLabelValues(id.Name, outcome).Add(usd)
		g.warnStore(opBudgetRecord, id.Name, outcome, err, slog.Float64("cost_usd", usd))
	}
}

// storeFailed handles a failed check on the request path: it counts and logs
// the failure, then either lets the request go ahead without that check
// (failure_mode open) or answers 503 (closed). It returns whether the
// request may go ahead.
func (g *Gateway) storeFailed(ctx context.Context, w http.ResponseWriter, op, key string, err error) bool {
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		// The client left: nobody is waiting for an answer, and it says
		// nothing about the store.
		return false
	case ctx.Err() != nil || deadlinePassed(ctx):
		// The request's own deadline passed during the call: a timeout like
		// any other, not a store failure.
		writeError(w, http.StatusGatewayTimeout, "upstream_error", "upstream_timeout",
			"The request timed out before any target answered.")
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

// deadlinePassed reports whether ctx's deadline has passed, by the clock. A
// call bounded by the deadline can return before ctx.Err() says so: go-redis
// gives the socket the request's deadline, and the read can time out before
// the context's own timer fires. Context deadlines use the real clock, so
// this reads time.Now, not g.now.
func deadlinePassed(ctx context.Context) bool {
	d, ok := ctx.Deadline()
	return ok && !time.Now().Before(d)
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
