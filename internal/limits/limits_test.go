package limits

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// clock is a fake clock. When it has a miniredis server, moving the clock
// moves the server's clock too, so key TTLs run on the same time.
type clock struct {
	mu sync.Mutex
	t  time.Time
	mr *miniredis.Miniredis
}

func newClock(t time.Time, mr *miniredis.Miniredis) *clock {
	c := &clock{t: t, mr: mr}
	if mr != nil {
		mr.SetTime(t)
		mr.ClockTTL(true)
	}
	return c
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	t := c.t
	c.mu.Unlock()
	if c.mr != nil {
		c.mr.SetTime(t)
	}
}

// newStoreFunc returns a fresh, empty store that reads the given clock.
type newStoreFunc func(t *testing.T, c *clock) Store

func memoryStore(_ *testing.T, c *clock) Store { return NewMemory(c.now) }

// miniredisStore runs a miniredis server for the test and keeps its clock in
// step with c.
func miniredisStore(t *testing.T, c *clock) Store {
	mr := miniredis.RunT(t)
	c.mr = mr
	mr.SetTime(c.now())
	mr.ClockTTL(true)
	return newRedisStore(t, "redis://"+mr.Addr(), "test:", c.now)
}

func newRedisStore(t testing.TB, url, prefix string, now func() time.Time) *Redis {
	t.Helper()
	s, err := NewRedis(RedisOptions{URL: url, KeyPrefix: prefix, Timeout: 2 * time.Second, Now: now})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// The contract below is what the gateway relies on. Memory passes it with
// the code it always had (package ratelimit and package ledger); Redis must
// pass it unchanged.

func TestMemoryRateLimit(t *testing.T)  { testRateLimit(t, memoryStore) }
func TestMemoryBudget(t *testing.T)     { testBudget(t, memoryStore) }
func TestRedisRateLimit(t *testing.T)   { testRateLimit(t, miniredisStore) }
func TestRedisBudget(t *testing.T)      { testBudget(t, miniredisStore) }
func TestMemoryNeverFails(t *testing.T) { testNeverFails(t, NewMemory(nil)) }

func testRateLimit(t *testing.T, newStore newStoreFunc) {
	ctx := context.Background()
	c := newClock(time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC), nil)
	s := newStore(t, c)
	allow := func(key string, rpm int) (bool, time.Duration) {
		t.Helper()
		ok, wait, err := s.Allow(ctx, key, rpm)
		if err != nil {
			t.Fatal(err)
		}
		return ok, wait
	}

	for i := range 3 {
		if ok, _ := allow("a", 3); !ok {
			t.Fatalf("request %d should pass within the burst", i)
		}
	}
	ok, wait := allow("a", 3)
	if ok {
		t.Fatal("fourth request should be limited")
	}
	if wait != 20*time.Second {
		t.Errorf("wait = %v, want 20s (3 rpm refills one token every 20s)", wait)
	}
	if ok, _ := allow("b", 3); !ok {
		t.Error("keys must have separate buckets")
	}

	c.advance(5 * time.Second)
	if ok, wait := allow("a", 3); ok || wait != 15*time.Second {
		t.Errorf("after 5s: ok %v wait %v, want false 15s", ok, wait)
	}
	c.advance(15 * time.Second)
	if ok, _ := allow("a", 3); !ok {
		t.Error("a token should have refilled after 20s")
	}
	if ok, _ := allow("a", 3); ok {
		t.Error("only one token should have refilled")
	}

	c.advance(time.Hour)
	for i := range 3 {
		if ok, _ := allow("a", 3); !ok {
			t.Fatalf("request %d: bucket should refill to capacity, not beyond", i)
		}
	}
	if ok, _ := allow("a", 3); ok {
		t.Error("refill must be capped at capacity")
	}

	for range 100 {
		if ok, _ := allow("unlimited", 0); !ok {
			t.Fatal("rpm 0 means unlimited")
		}
	}
}

func testBudget(t *testing.T, newStore newStoreFunc) {
	ctx := context.Background()
	c := newClock(time.Date(2026, 10, 20, 23, 59, 0, 0, time.UTC), nil)
	s := newStore(t, c)
	add := func(key string, usd float64) {
		t.Helper()
		if err := s.Add(ctx, key, usd); err != nil {
			t.Fatal(err)
		}
	}
	spent := func(key string) float64 {
		t.Helper()
		usd, err := s.Spent(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		return usd
	}

	if got := spent("a"); got != 0 {
		t.Errorf("a key with no spend has spent %v", got)
	}
	add("a", 0.25)
	add("a", 0.5)
	add("b", 1)
	add("a", -3) // ignored
	add("a", 0)  // ignored
	if got := spent("a"); math.Abs(got-0.75) > 1e-12 {
		t.Errorf("a spent %v, want 0.75", got)
	}
	if got := spent("b"); got != 1 {
		t.Errorf("b spent %v, want 1", got)
	}

	c.advance(2 * time.Minute) // 00:01 UTC the next day
	if got := spent("a"); got != 0 {
		t.Errorf("spend should reset at midnight UTC, got %v", got)
	}
	if got := spent("b"); got != 0 {
		t.Errorf("every key resets, got %v", got)
	}
	add("a", 0.125)
	if got := spent("a"); got != 0.125 {
		t.Errorf("new day: a spent %v, want 0.125", got)
	}
}

func testNeverFails(t *testing.T, s Store) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := s.Allow(ctx, "a", 1); err != nil {
		t.Error(err)
	}
	if _, err := s.Spent(ctx, "a"); err != nil {
		t.Error(err)
	}
	if err := s.Add(ctx, "a", 1); err != nil {
		t.Error(err)
	}
	if err := s.Ping(ctx); err != nil {
		t.Error(err)
	}
}

// Two replicas sharing one Redis must together stay within one key's limit
// and must not lose each other's spend.
func TestRedisReplicasShareLimits(t *testing.T) {
	mr := miniredis.RunT(t)
	frozen := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	now := func() time.Time { return frozen } // no refill during the test
	replicas := []*Redis{
		newRedisStore(t, "redis://"+mr.Addr(), "test:", now),
		newRedisStore(t, "redis://"+mr.Addr(), "test:", now),
	}
	testReplicasShareLimits(t, replicas[0], replicas[1])
}

func testReplicasShareLimits(t *testing.T, a, b Store) {
	ctx := context.Background()
	const (
		rpm        = 500
		goroutines = 32
		perG       = 50 // 1600 attempts for 500 tokens
		cost       = 0.125
	)
	var allowed, errs sync.Map
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			n, failed := 0, 0
			for i := range perG {
				s := a
				if (g+i)%2 == 1 {
					s = b
				}
				ok, _, err := s.Allow(ctx, "shared", rpm)
				if err != nil {
					failed++
					continue
				}
				if ok {
					n++
				}
				if err := s.Add(ctx, "shared", cost); err != nil {
					failed++
				}
			}
			allowed.Store(g, n)
			errs.Store(g, failed)
		})
	}
	wg.Wait()

	total, failed := 0, 0
	allowed.Range(func(_, v any) bool { total += v.(int); return true })
	errs.Range(func(_, v any) bool { failed += v.(int); return true })
	if failed != 0 {
		t.Fatalf("%d store calls failed", failed)
	}
	if total != rpm {
		t.Errorf("replicas let %d requests through, want exactly %d", total, rpm)
	}
	want := goroutines * perG * cost
	for _, s := range []Store{a, b} {
		got, err := s.Spent(ctx, "shared")
		if err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("spent = %v, want %v: concurrent adds were lost", got, want)
		}
	}
}

// Keys must not outlive their use: a bucket expires once it would be full
// again, and a day's spend a while after the day ends.
func TestRedisKeysExpire(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	c := newClock(time.Date(2026, 10, 20, 23, 59, 0, 0, time.UTC), mr)
	s := newRedisStore(t, "redis://"+mr.Addr(), "sy:", c.now)

	if ok, _, err := s.Allow(ctx, "k", 60); !ok || err != nil {
		t.Fatalf("allow: %v %v", ok, err)
	}
	bucket := "sy:ratelimit:k"
	// One token used at 60 rpm refills in 1s; the key lives 1s longer.
	if ttl := mr.TTL(bucket); ttl != 2*time.Second {
		t.Errorf("bucket TTL = %v, want 2s", ttl)
	}
	c.advance(2 * time.Second)
	if mr.Exists(bucket) {
		t.Error("a full bucket's key should have expired")
	}

	if err := s.Add(ctx, "k", 0.5); err != nil {
		t.Fatal(err)
	}
	day := "sy:spend:2026-10-20:k"
	if got, _ := mr.Get(day); got != "0.5" {
		t.Fatalf("%s = %q, want 0.5", day, got)
	}
	// 23:59:02 UTC: 58s until midnight, plus an hour of grace.
	if ttl := mr.TTL(day); ttl != 58*time.Second+time.Hour {
		t.Errorf("spend TTL = %v, want 1h0m58s", ttl)
	}

	c.advance(time.Minute) // the next UTC day
	if got, err := s.Spent(ctx, "k"); got != 0 || err != nil {
		t.Errorf("new day: spent %v %v, want 0", got, err)
	}
	if !mr.Exists(day) {
		t.Error("yesterday's counter should outlive midnight by the grace period")
	}
	c.advance(time.Hour)
	if mr.Exists(day) {
		t.Error("yesterday's counter should have expired")
	}
}

// A lagging replica (its clock behind the others) can't add tokens by
// moving a bucket's refill time backwards.
func TestRedisClockSkewDoesNotMintTokens(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	t0 := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	ahead := newRedisStore(t, "redis://"+mr.Addr(), "", func() time.Time { return t0 })
	behind := newRedisStore(t, "redis://"+mr.Addr(), "", func() time.Time { return t0.Add(-30 * time.Second) })

	for range 2 {
		if ok, _, _ := ahead.Allow(ctx, "k", 2); !ok {
			t.Fatal("burst of 2 should pass")
		}
	}
	if ok, _, _ := behind.Allow(ctx, "k", 2); ok {
		t.Error("a replica 30s behind must not see a refill")
	}
	if ok, _, _ := ahead.Allow(ctx, "k", 2); ok {
		t.Error("the bucket is still empty")
	}
}

func TestRedactURL(t *testing.T) {
	cases := map[string]string{
		"redis://localhost:6379/0":                   "redis://localhost:6379/0",
		"redis://:s3cret@10.0.0.5:6379":              "redis://redacted@10.0.0.5:6379",
		"rediss://user:s3cret@cache.example.com/2":   "rediss://redacted@cache.example.com/2",
		"rediss://s3cret@cache.example.com":          "rediss://redacted@cache.example.com",
		"redis://host:6379/1?password=s3cret&db=2":   "redis://host:6379/1",
		"unix://user:s3cret@/var/run/redis.sock":     "unix://redacted@/var/run/redis.sock",
		"redis://user:s3cret@host:bad port/0 junk":   "(unparsable URL)",
		"redis://user:pa%2Fss%40word@host:6379/0":    "redis://redacted@host:6379/0",
		"redis://user:s3cret@[::1]:6379/0":           "redis://redacted@[::1]:6379/0",
		"redis://user:s3cret@host:6379/0#fragment":   "redis://redacted@host:6379/0",
		"redis://user:s3cret@host:6379/0?x=s3cret#y": "redis://redacted@host:6379/0",
	}
	for in, want := range cases {
		if got := RedactURL(in); got != want {
			t.Errorf("RedactURL(%q) = %q, want %q", in, got, want)
		}
	}
}

// Lowering a key's limit in a rolling deploy must take effect at once, even
// when the replica with the new limit lags the one that last refilled the
// bucket: its tokens are capped at the new capacity, and the bucket must not
// be deleted (which would hand out a full new bucket).
func TestRedisLoweredLimitWithLaggingClock(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	t0 := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	old := newRedisStore(t, "redis://"+mr.Addr(), "", func() time.Time { return t0 })
	lagging := newRedisStore(t, "redis://"+mr.Addr(), "", func() time.Time { return t0.Add(-50 * time.Millisecond) })

	if ok, _, err := old.Allow(ctx, "k", 100); !ok || err != nil {
		t.Fatalf("allow at 100 rpm: %v %v", ok, err)
	}
	allowed := 0
	for range 20 {
		ok, _, err := lagging.Allow(ctx, "k", 10)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			allowed++
		}
		if !mr.Exists("ratelimit:k") {
			t.Fatal("the bucket was deleted")
		}
	}
	if allowed != 10 {
		t.Errorf("allowed %d requests at the new 10 rpm, want 10", allowed)
	}
}
