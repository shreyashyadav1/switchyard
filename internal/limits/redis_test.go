package limits

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

const password = "s3cret-pass-word"

// stalledServer accepts connections and never answers, like a Redis that
// hangs.
func stalledServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	return ln.Addr().String()
}

// closedAddr is an address where nothing listens.
func closedAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

// Every call must give up within the timeout, whether Redis refuses
// connections or accepts them and never answers, and its error must not
// carry the password.
func TestRedisUnavailable(t *testing.T) {
	const timeout = 50 * time.Millisecond
	for name, addr := range map[string]string{
		"refused": closedAddr(t),
		"stalled": stalledServer(t),
	} {
		t.Run(name, func(t *testing.T) {
			s, err := NewRedis(RedisOptions{
				URL:     "redis://user:" + password + "@" + addr + "/0",
				Timeout: timeout,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			ctx := context.Background()
			calls := map[string]func() error{
				"allow": func() error { _, _, err := s.Allow(ctx, "k", 10); return err },
				"spent": func() error { _, err := s.Spent(ctx, "k"); return err },
				"add":   func() error { return s.Add(ctx, "k", 1) },
				"ping":  func() error { return s.Ping(ctx) },
			}
			for op, call := range calls {
				start := time.Now()
				err := call()
				elapsed := time.Since(start)
				if err == nil {
					t.Fatalf("%s: want an error", op)
				}
				// Generous: the machine running the tests may be busy.
				if elapsed > 20*timeout {
					t.Errorf("%s took %v with a %v timeout", op, elapsed, timeout)
				}
				// A stalled server must be given up on by the timeout, not
				// by some faster failure that would hide a broken deadline.
				if name == "stalled" && elapsed < timeout/2 {
					t.Errorf("%s gave up after %v, before the %v timeout: %v", op, elapsed, timeout, err)
				}
				if strings.Contains(err.Error(), password) {
					t.Errorf("%s error leaks the password: %v", op, err)
				}
			}
		})
	}
}

// A server that goes away and comes back: calls fail while it is down and
// work again once it is back, without a new store.
func TestRedisRecovers(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	s, err := NewRedis(RedisOptions{URL: "redis://" + mr.Addr(), Timeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.Add(ctx, "k", 1); err != nil {
		t.Fatal(err)
	}
	mr.Close()
	if _, err := s.Spent(ctx, "k"); err == nil {
		t.Fatal("want an error while Redis is down")
	}
	if err := mr.Restart(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err := s.Spent(ctx, "k")
		if err == nil {
			if got != 1 {
				t.Errorf("spent = %v after restart, want 1", got)
			}
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("still failing after restart: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestRedisAuth(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	mr.RequireUserAuth("gateway", password)

	good, err := NewRedis(RedisOptions{URL: "redis://gateway:" + password + "@" + mr.Addr(), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer good.Close()
	if err := good.Ping(ctx); err != nil {
		t.Fatalf("ping with the right password: %v", err)
	}

	bad, err := NewRedis(RedisOptions{URL: "redis://gateway:wrong-" + password + "@" + mr.Addr(), Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer bad.Close()
	err = bad.Ping(ctx)
	if err == nil {
		t.Fatal("ping with a wrong password should fail")
	}
	if strings.Contains(err.Error(), password) {
		t.Errorf("error leaks the password: %v", err)
	}
}

func TestMaskedErrorKeepsTheChain(t *testing.T) {
	s := &Redis{password: password}
	err := s.wrap("ping", fmt.Errorf("auth %s failed: %w", password, context.DeadlineExceeded))
	if strings.Contains(err.Error(), password) {
		t.Errorf("error leaks the password: %v", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Error("the masked error must still match the original with errors.Is")
	}
}

func TestNewRedisRejectsBadOptions(t *testing.T) {
	for _, url := range []string{
		"http://localhost:6379",
		"redis://user:" + password + "@host:6379/not-a-db",
		"redis://user:" + password + "@host:bad port",
	} {
		_, err := NewRedis(RedisOptions{URL: url, Timeout: time.Second})
		if err == nil {
			t.Errorf("%q: want an error", url)
			continue
		}
		if strings.Contains(err.Error(), password) {
			t.Errorf("error leaks the password: %v", err)
		}
	}
	if _, err := NewRedis(RedisOptions{URL: "redis://localhost:6379"}); err == nil {
		t.Error("a zero timeout should be rejected")
	}
}

// A store whose server answers with errors (here a replica that lost its
// primary) fails each call instead of returning a zero value.
func TestRedisServerErrors(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	s := newRedisStore(t, "redis://"+mr.Addr(), "", nil)
	mr.SetError("MASTERDOWN Link with MASTER is down")
	if _, _, err := s.Allow(ctx, "k", 1); err == nil {
		t.Error("allow: want an error")
	}
	if _, err := s.Spent(ctx, "k"); err == nil {
		t.Error("spent: want an error")
	}
	if err := s.Add(ctx, "k", 1); err == nil {
		t.Error("add: want an error")
	}
	mr.SetError("")
	if _, _, err := s.Allow(ctx, "k", 1); err != nil {
		t.Errorf("allow after the error cleared: %v", err)
	}
}

// TestRealRedis runs the store contract against a real server. It is
// skipped unless SWITCHYARD_TEST_REDIS_URL is set, for example to
// redis://localhost:6379/15. Keys go under a random prefix that is deleted
// afterwards.
func TestRealRedis(t *testing.T) {
	url := os.Getenv("SWITCHYARD_TEST_REDIS_URL")
	if url == "" {
		t.Skip("set SWITCHYARD_TEST_REDIS_URL to run against a real Redis")
	}
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	prefix := "switchyard-test:" + hex.EncodeToString(b) + ":"
	t.Cleanup(func() { deletePrefix(t, url, prefix) })

	onReal := func(t *testing.T, c *clock) Store {
		// Each subtest gets its own prefix so their keys never meet.
		b := make([]byte, 4)
		_, _ = rand.Read(b)
		return newRedisStore(t, url, prefix+hex.EncodeToString(b)+":", c.now)
	}
	t.Run("rate limit", func(t *testing.T) { testRateLimit(t, onReal) })
	t.Run("budget", func(t *testing.T) { testBudget(t, onReal) })
	t.Run("replicas", func(t *testing.T) {
		frozen := time.Now()
		now := func() time.Time { return frozen }
		testReplicasShareLimits(t,
			newRedisStore(t, url, prefix+"replicas:", now),
			newRedisStore(t, url, prefix+"replicas:", now))
	})
	t.Run("ttl", func(t *testing.T) {
		ctx := context.Background()
		s := newRedisStore(t, url, prefix+"ttl:", nil)
		if err := s.Add(ctx, "k", 1); err != nil {
			t.Fatal(err)
		}
		day, _ := s.day()
		ttl, err := s.client.PTTL(ctx, prefix+"ttl:spend:"+day+":k").Result()
		if err != nil {
			t.Fatal(err)
		}
		if ttl <= spendGrace || ttl > 24*time.Hour+spendGrace {
			t.Errorf("spend TTL = %v, want between %v and %v", ttl, spendGrace, 24*time.Hour+spendGrace)
		}
	})
}

func deletePrefix(t *testing.T, url, prefix string) {
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Error(errors.New("bad SWITCHYARD_TEST_REDIS_URL"))
		return
	}
	c := redis.NewClient(opts)
	defer c.Close()
	ctx := context.Background()
	iter := c.Scan(ctx, 0, prefix+"*", 100).Iterator()
	for iter.Next(ctx) {
		c.Del(ctx, iter.Val())
	}
	if err := iter.Err(); err != nil {
		t.Errorf("cleaning up %s*: %v", prefix, err)
	}
}
