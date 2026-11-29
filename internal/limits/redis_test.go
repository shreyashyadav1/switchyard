package limits

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/logging"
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

// dropReplies proxies connections to addr, and closes a connection instead
// of passing on the reply to its first EVALSHA, so the client never learns
// the outcome of a script the server ran. Everything before that, such as
// the HELLO go-redis sends on connect, passes through.
func dropReplies(t *testing.T, addr string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", addr)
			if err != nil {
				client.Close()
				continue
			}
			var armed atomic.Bool
			go func() {
				buf := make([]byte, 64<<10)
				for {
					n, err := client.Read(buf)
					if n > 0 {
						if bytes.Contains(bytes.ToUpper(buf[:n]), []byte("EVALSHA")) {
							armed.Store(true)
						}
						if _, err := server.Write(buf[:n]); err != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}()
			go func() {
				defer client.Close()
				defer server.Close()
				buf := make([]byte, 64<<10)
				for {
					n, err := server.Read(buf)
					if n > 0 {
						if armed.Load() {
							return // drop the reply and the connection
						}
						if _, err := client.Write(buf[:n]); err != nil {
							return
						}
					}
					if err != nil {
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// A reply lost after Redis ran the spend script must not make the client
// run it again: that would count the spend twice. go-redis retries such
// errors by default, so this pins the store's MaxRetries setting.
func TestRedisLostReplyIsNotRetried(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	direct := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer direct.Close()
	// Loaded, so the first EVALSHA runs the script instead of answering
	// NOSCRIPT.
	if err := addScript.Load(ctx, direct).Err(); err != nil {
		t.Fatal(err)
	}
	day := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	s := newRedisStore(t, "redis://"+dropReplies(t, mr.Addr()), "", func() time.Time { return day })

	err := s.Add(ctx, "k", 1)
	if err == nil {
		t.Fatal("want an error: the reply was dropped")
	}
	if NotRecorded(err) {
		t.Errorf("a dropped reply leaves the outcome unknown, but NotRecorded(%v) is true", err)
	}
	if got, _ := mr.Get("spend:2026-11-29:k"); got != "1" {
		t.Errorf("spend = %q, want 1: the script ran more than once, or not at all", got)
	}
}

// NotRecorded must tell spend that certainly wasn't written from spend that
// may have been.
func TestNotRecorded(t *testing.T) {
	ctx := context.Background()
	errorReply := miniredis.RunT(t)
	errorReply.SetError("MASTERDOWN Link with MASTER is down")
	for name, tc := range map[string]struct {
		url  string
		want bool
	}{
		"error reply":        {"redis://" + errorReply.Addr(), true},
		"connection refused": {"redis://" + closedAddr(t), true},
		"timeout":            {"redis://" + stalledServer(t), false},
	} {
		t.Run(name, func(t *testing.T) {
			s, err := NewRedis(RedisOptions{URL: tc.url, Timeout: 50 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			err = s.Add(ctx, "k", 1)
			if err == nil {
				t.Fatal("want an error")
			}
			if got := NotRecorded(err); got != tc.want {
				t.Errorf("NotRecorded(%v) = %v, want %v", err, got, tc.want)
			}
		})
	}
}

// After SCRIPT FLUSH (or a restart or failover to a server that never saw
// the scripts) EVALSHA answers NOSCRIPT, and the store must send the script
// again rather than fail.
func TestRedisScriptsSurviveFlush(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	day := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	mr.SetTime(day)
	s := newRedisStore(t, "redis://"+mr.Addr(), "", func() time.Time { return day })
	direct := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer direct.Close()

	for round := range 2 {
		if err := direct.ScriptFlush(ctx).Err(); err != nil {
			t.Fatal(err)
		}
		if exists, _ := direct.ScriptExists(ctx, allowScript.Hash(), addScript.Hash()).Result(); exists[0] || exists[1] {
			t.Fatalf("round %d: scripts still loaded after SCRIPT FLUSH", round)
		}
		if ok, _, err := s.Allow(ctx, "k", 10); !ok || err != nil {
			t.Fatalf("round %d: allow after a flush: %v %v", round, ok, err)
		}
		if err := s.Add(ctx, "k", 0.5); err != nil {
			t.Fatalf("round %d: add after a flush: %v", round, err)
		}
	}
	if got, err := s.Spent(ctx, "k"); got != 1 || err != nil {
		t.Errorf("spent = %v %v, want 1", got, err)
	}
}

// TestRealRedis runs the store against a real server, so the Lua scripts run
// on Redis itself and not only on miniredis's interpreter. It is skipped
// unless SWITCHYARD_TEST_REDIS_URL is set, for example to
// redis://localhost:6379/15; CI sets it for a Redis service container. Keys
// go under a random prefix that is deleted afterwards.
func TestRealRedis(t *testing.T) {
	url := os.Getenv("SWITCHYARD_TEST_REDIS_URL")
	if url == "" {
		t.Skip("set SWITCHYARD_TEST_REDIS_URL to run against a real Redis")
	}
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	prefix := "switchyard-test:" + hex.EncodeToString(b) + ":"
	t.Cleanup(func() { deletePrefix(t, url, prefix) })

	// Each subtest gets its own prefix so their keys never meet.
	fresh := func(t *testing.T, now func() time.Time) *Redis {
		b := make([]byte, 4)
		_, _ = rand.Read(b)
		return newRedisStore(t, url, prefix+hex.EncodeToString(b)+":", now)
	}
	// The day comes from the gateway's clock, so the fake clock works here.
	t.Run("budget", func(t *testing.T) {
		testBudget(t, func(t *testing.T, c *clock) Store { return fresh(t, c.now) })
	})
	// Refills use the server's clock, which a test can't move.
	t.Run("rate limit", func(t *testing.T) { testRateLimitRealTime(t, fresh(t, nil)) })
	t.Run("replicas", func(t *testing.T) {
		// At 12 rpm a token takes 5s to refill, far longer than the test.
		p := prefix + "replicas:"
		testReplicasShareLimits(t, newRedisStore(t, url, p, nil), newRedisStore(t, url, p, nil), 12, 16, 10)
	})
	t.Run("lowered limit", func(t *testing.T) {
		ctx := context.Background()
		s := fresh(t, nil)
		if ok, _, err := s.Allow(ctx, "k", 100); !ok || err != nil {
			t.Fatalf("allow at 100 rpm: %v %v", ok, err)
		}
		allowed := 0
		for range 20 {
			if ok, _, _ := s.Allow(ctx, "k", 10); ok {
				allowed++
			}
		}
		if allowed != 10 {
			t.Errorf("allowed %d at the new 10 rpm, want 10", allowed)
		}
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
		if _, _, err := s.Allow(ctx, "k", 60); err != nil {
			t.Fatal(err)
		}
		ttl, err = s.client.PTTL(ctx, prefix+"ttl:ratelimit:k").Result()
		if err != nil {
			t.Fatal(err)
		}
		if ttl <= time.Second || ttl > 2*time.Second {
			t.Errorf("bucket TTL = %v, want just under 2s", ttl)
		}
	})
}

// testRateLimitRealTime checks a bucket on a server whose clock the test
// can't move: a burst, a refusal with the right wait, and one refill.
func testRateLimitRealTime(t *testing.T, s Store) {
	ctx := context.Background()
	allow := func(key string, rpm int) (bool, time.Duration) {
		t.Helper()
		ok, wait, err := s.Allow(ctx, key, rpm)
		if err != nil {
			t.Fatal(err)
		}
		return ok, wait
	}
	// At 3 rpm a token takes 20s, so nothing refills during the burst.
	for i := range 3 {
		if ok, _ := allow("a", 3); !ok {
			t.Fatalf("request %d should pass within the burst", i)
		}
	}
	ok, wait := allow("a", 3)
	if ok {
		t.Fatal("fourth request should be limited")
	}
	if wait <= 19*time.Second || wait > 20*time.Second {
		t.Errorf("wait = %v, want just under 20s", wait)
	}
	if ok, _ := allow("b", 3); !ok {
		t.Error("keys must have separate buckets")
	}

	// At 60 rpm one token refills each second.
	n := 0
	for {
		ok, _ := allow("c", 60)
		if !ok {
			break
		}
		if n++; n > 62 {
			t.Fatal("a 60 rpm bucket let more than 62 requests through at once")
		}
	}
	if n < 60 {
		t.Fatalf("burst of %d, want 60", n)
	}
	time.Sleep(1100 * time.Millisecond)
	if ok, _ := allow("c", 60); !ok {
		t.Error("a token should have refilled after 1.1s")
	}
	if ok, _ := allow("c", 60); ok {
		t.Error("only one token should have refilled")
	}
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

func TestRedisTLS(t *testing.T) {
	for url, want := range map[string]string{
		"redis://cache.internal:6379/0":                     TLSOff,
		"rediss://cache.internal:6380/0":                    TLSOn,
		"rediss://cache.internal:6380/0?skip_verify=true":   TLSUnverified,
		"rediss://cache.internal:6380/0?skip_verify=false":  TLSOn,
		"unix://u:" + password + "@/run/redis/redis.sock":   TLSOff,
		"rediss://u:" + password + "@cache.internal:6380/0": TLSOn,
	} {
		s, err := NewRedis(RedisOptions{URL: url, Timeout: time.Second})
		if err != nil {
			t.Errorf("%s: %v", url, err)
			continue
		}
		if got := s.TLS(); got != want {
			t.Errorf("%s: TLS() = %q, want %q", url, got, want)
		}
		s.Close()
	}
}

// go-redis's own log lines go to slog, with the password masked.
func TestClientLogger(t *testing.T) {
	var buf bytes.Buffer
	var mu sync.Mutex
	log := slog.New(slog.NewJSONHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}), nil))
	clientLogger{log: log, password: password}.Printf(context.Background(), "auth with %s failed: %v", password, "WRONGPASS")
	mu.Lock()
	out := buf.String()
	mu.Unlock()
	if !strings.Contains(out, `"msg":"redis client"`) || !strings.Contains(out, "auth with xxxxx failed: WRONGPASS") {
		t.Errorf("log line = %s", out)
	}
	if strings.Contains(out, password) {
		t.Errorf("the log line leaks the password: %s", out)
	}

	// Installed for the process, it catches go-redis's dial failures.
	SetClientLogger(log, "redis://u:"+password+"@"+closedAddr(t))
	t.Cleanup(logging.Enable) // back to go-redis's default stderr logger
	s, err := NewRedis(RedisOptions{URL: "redis://" + closedAddr(t), Timeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_ = s.Ping(context.Background())
	mu.Lock()
	out = buf.String()
	mu.Unlock()
	if !strings.Contains(out, "failed to dial") {
		t.Errorf("go-redis's dial failure didn't reach slog: %s", out)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
