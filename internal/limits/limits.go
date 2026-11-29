// Package limits keeps each client key's rate-limit and daily-budget state,
// either in process memory or in Redis so that every gateway replica shares
// it.
package limits

import (
	"context"
	"net/url"
	"time"

	"github.com/shreyashyadav1/switchyard/internal/ledger"
	"github.com/shreyashyadav1/switchyard/internal/ratelimit"
)

// Store holds a token bucket and a spend counter for the current UTC day per
// key. Memory never fails. Redis returns an error when the server doesn't
// answer in time, and the caller decides whether to fail open or closed.
type Store interface {
	// Allow takes a token from key's bucket, which holds rpm tokens and
	// refills continuously. When the bucket is empty it returns false and how
	// long until the next token. rpm <= 0 means unlimited.
	Allow(ctx context.Context, key string, rpm int) (bool, time.Duration, error)
	// Spent returns key's spend today (UTC) in US dollars.
	Spent(ctx context.Context, key string) (float64, error)
	// Add records usd against key for today (UTC). usd <= 0 is ignored.
	Add(ctx context.Context, key string, usd float64) error
	// Ping checks that the store can be reached.
	Ping(ctx context.Context) error
	// Close releases the store's connections.
	Close() error
}

// Memory is the per-process store: the token buckets of package ratelimit
// and the ledger of package ledger, unchanged. With several replicas each
// one enforces every limit on its own share of the traffic.
type Memory struct {
	limiter *ratelimit.Limiter
	ledger  *ledger.Ledger
}

// NewMemory returns a Memory store using the given clock (time.Now when nil).
func NewMemory(now func() time.Time) *Memory {
	return &Memory{limiter: ratelimit.New(now), ledger: ledger.New(now)}
}

// Allow implements Store.
func (m *Memory) Allow(_ context.Context, key string, rpm int) (bool, time.Duration, error) {
	ok, wait := m.limiter.Allow(key, rpm)
	return ok, wait, nil
}

// Spent implements Store.
func (m *Memory) Spent(_ context.Context, key string) (float64, error) {
	return m.ledger.Spent(key), nil
}

// Add implements Store.
func (m *Memory) Add(_ context.Context, key string, usd float64) error {
	m.ledger.Add(key, usd)
	return nil
}

// Ping implements Store.
func (m *Memory) Ping(context.Context) error { return nil }

// Close implements Store.
func (m *Memory) Close() error { return nil }

// RedactURL returns a Redis URL that is safe to log: the scheme, host and
// database, with any user name and password replaced and the query dropped.
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "(unparsable URL)"
	}
	out := url.URL{Scheme: u.Scheme, Host: u.Host, Path: u.Path}
	if u.User != nil {
		out.User = url.User("redacted")
	}
	return out.String()
}
