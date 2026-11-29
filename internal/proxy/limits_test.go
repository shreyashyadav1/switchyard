package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/shreyashyadav1/switchyard/internal/auth"
)

const redisPassword = "s3cret-redis-pass"

// syncBuffer collects log output written from the server's goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// lines returns the decoded log lines whose msg is msg.
func (b *syncBuffer) lines(t *testing.T, msg string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(b.String()), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if m["msg"] == msg {
			out = append(out, m)
		}
	}
	return out
}

// fakeClock is shared by every gateway in a test.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

// replicas starts n gateways with the same keys and limits settings, sharing
// one fake clock, the way several replicas of one deployment would run.
// keys is YAML appended under keys:.
func replicas(t *testing.T, n int, primary *upstream, keys, limitsYAML string, env map[string]string, clock *fakeClock) []*harness {
	t.Helper()
	var hs []*harness
	for range n {
		h := newHarnessEnv(t, primary, newUpstream(t, status(500)), keys+"\n"+limitsYAML, env, &syncBuffer{})
		h.gw.now = clock.now
		hs = append(hs, h)
	}
	return hs
}

// send makes one chat request with token and returns the status code. It is
// safe to call from any goroutine.
func send(h *harness, token string) (int, error) {
	req, err := http.NewRequest("POST", h.srv.URL+"/v1/chat/completions", strings.NewReader(chatBody))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	var e struct {
		Error struct{ Code string } `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&e)
	if resp.StatusCode == http.StatusTooManyRequests && e.Error.Code == "" {
		return 0, fmt.Errorf("429 without an error code")
	}
	return resp.StatusCode, nil
}

// hammer sends goroutines × perG requests with token, spread over hs, and
// returns how many got each status.
func hammer(t *testing.T, hs []*harness, token string, goroutines, perG int) map[int]int {
	t.Helper()
	var mu sync.Mutex
	counts := map[int]int{}
	var failed atomic.Int32
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			for i := range perG {
				code, err := send(hs[(g+i)%len(hs)], token)
				if err != nil {
					failed.Add(1)
					continue
				}
				mu.Lock()
				counts[code]++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if n := failed.Load(); n > 0 {
		t.Fatalf("%d requests failed", n)
	}
	return counts
}

func storeErrors(hs []*harness) float64 {
	var n float64
	for _, h := range hs {
		for _, op := range []string{opRateLimit, opBudgetCheck, opBudgetRecord} {
			for _, result := range []string{"allowed", "rejected", "lost"} {
				n += testutil.ToFloat64(h.gw.metrics.LimitsErrors.WithLabelValues(op, result))
			}
		}
	}
	return n
}

func redisEnv(mr *miniredis.Miniredis) map[string]string {
	return map[string]string{"SWITCHYARD_REDIS_URL": "redis://" + mr.Addr()}
}

// Two replicas with memory stores each enforce the whole limit, so together
// they let twice as many requests through. Sharing Redis, they let exactly
// the limit through, however the requests are spread and interleaved.
func TestReplicasShareRateLimit(t *testing.T) {
	const rpm = 20
	for _, tc := range []struct {
		store string
		want  int
	}{
		{"memory", 2 * rpm},
		{"redis", rpm},
	} {
		t.Run(tc.store, func(t *testing.T) {
			primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
			token, digest, _ := auth.NewToken()
			keys := fmt.Sprintf("  - {name: shared, sha256: %s, requests_per_minute: %d}", digest, rpm)
			limitsYAML, env := "", map[string]string(nil)
			if tc.store == "redis" {
				mr := miniredis.RunT(t)
				limitsYAML, env = "limits: {store: redis, redis: {timeout: 5s}}", redisEnv(mr)
			}
			// The clock stands still, so no token refills during the test.
			clock := &fakeClock{t: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
			hs := replicas(t, 2, primary, keys, limitsYAML, env, clock)

			counts := hammer(t, hs, token, 8, 10)
			if counts[200] != tc.want || counts[429] != 80-tc.want {
				t.Errorf("statuses %v, want %d × 200 and %d × 429", counts, tc.want, 80-tc.want)
			}
			if got := int(primary.calls.Load()); got != tc.want {
				t.Errorf("upstream calls = %d, want %d", got, tc.want)
			}
			if n := storeErrors(hs); n != 0 {
				t.Errorf("%v limits store errors", n)
			}
		})
	}
}

// Budgets are checked before a request and its cost added after, as before.
// Shared through Redis, the two replicas stop together once the key's spend
// reaches the budget, and no spend is lost to concurrent updates.
func TestReplicasShareBudget(t *testing.T) {
	// Each request costs 125,000 input tokens at $1/M = $0.125, exact in
	// binary, so eight of them reach a $1 budget exactly.
	const cost, budget = 0.125, 1.0
	newPrimary := func(t *testing.T) *upstream {
		return newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 125_000, 0) })
	}

	t.Run("one at a time", func(t *testing.T) {
		for _, tc := range []struct {
			store string
			want  int
		}{
			{"memory", 16}, // each replica lets $1 through
			{"redis", 8},
		} {
			t.Run(tc.store, func(t *testing.T) {
				primary := newPrimary(t)
				token, digest, _ := auth.NewToken()
				keys := fmt.Sprintf("  - {name: capped, sha256: %s, daily_budget_usd: %v}", digest, budget)
				limitsYAML, env := "", map[string]string(nil)
				if tc.store == "redis" {
					limitsYAML, env = "limits: {store: redis, redis: {timeout: 5s}}", redisEnv(miniredis.RunT(t))
				}
				clock := &fakeClock{t: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
				hs := replicas(t, 2, primary, keys, limitsYAML, env, clock)

				served := 0
				for i := range 20 {
					code, err := send(hs[i%2], token)
					if err != nil {
						t.Fatal(err)
					}
					if code == 200 {
						served++
					}
				}
				if served != tc.want {
					t.Errorf("served %d requests, want %d", served, tc.want)
				}

				// The budget resets with the UTC day on every replica.
				clock.advance(12 * time.Hour)
				for _, h := range hs {
					if code, _ := send(h, token); code != 200 {
						t.Errorf("after midnight UTC: status %d, want 200", code)
					}
				}
			})
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		primary := newPrimary(t)
		token, digest, _ := auth.NewToken()
		keys := fmt.Sprintf("  - {name: capped, sha256: %s, daily_budget_usd: %v}", digest, budget)
		clock := &fakeClock{t: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
		hs := replicas(t, 2, primary, keys, "limits: {store: redis, redis: {timeout: 5s}}",
			redisEnv(miniredis.RunT(t)), clock)

		const goroutines = 6
		counts := hammer(t, hs, token, goroutines, 10)
		served := counts[200]
		spent := spent(t, hs[0].gw, "capped")
		if want := float64(served) * cost; spent != want {
			t.Errorf("spent $%v for %d served requests, want $%v: an update was lost", spent, served, want)
		}
		if spent < budget {
			t.Errorf("spent $%v, the budget of $%v should have been reached", spent, budget)
		}
		// A request is admitted only while recorded spend is under $1, so at
		// most 7 had been recorded; each goroutine has at most one request in
		// flight, so at most 7 + goroutines were admitted. That overshoot is
		// the documented one; anything past it means a replica ignored the
		// other's spend.
		if served > 7+goroutines {
			t.Errorf("served %d requests, want at most %d", served, 7+goroutines)
		}
		for _, h := range hs {
			if code, _ := send(h, token); code != http.StatusTooManyRequests {
				t.Errorf("after the budget: status %d, want 429", code)
			}
		}
		if n := storeErrors(hs); n != 0 {
			t.Errorf("%v limits store errors", n)
		}
	})
}

// limitedKeys are a key with both limits, one with only a budget, and the
// harness's own "test" key, which has neither.
func limitedKeys(t *testing.T) (both, budgetOnly string, yaml string) {
	both, d1, _ := auth.NewToken()
	budgetOnly, d2, _ := auth.NewToken()
	yaml = fmt.Sprintf("  - {name: both, sha256: %s, requests_per_minute: 100, daily_budget_usd: 10}\n"+
		"  - {name: budget, sha256: %s, daily_budget_usd: 10}", d1, d2)
	return both, budgetOnly, yaml
}

func TestRedisDownFailOpen(t *testing.T) {
	mr := miniredis.RunT(t)
	mr.RequireUserAuth("gateway", redisPassword)
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1000, 0) })
	both, _, keys := limitedKeys(t)
	logs := &syncBuffer{}
	env := map[string]string{"REDIS_URL": "redis://gateway:" + redisPassword + "@" + mr.Addr() + "/0"}
	h := newHarnessEnv(t, primary, newUpstream(t, status(500)),
		keys+"\nlimits: {store: redis, redis: {url_env: REDIS_URL, timeout: 200ms}}", env, logs)
	clock := &fakeClock{t: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)}
	h.gw.now = clock.now
	h.token = both

	if resp := h.post(t, "/v1/chat/completions", chatBody); resp.StatusCode != 200 {
		t.Fatalf("with Redis up: status %d", resp.StatusCode)
	}
	mr.Close()
	for range 3 {
		if resp := h.post(t, "/v1/chat/completions", chatBody); resp.StatusCode != 200 {
			t.Fatalf("failure_mode open: status %d, want 200", resp.StatusCode)
		}
	}
	m := h.gw.metrics.LimitsErrors
	for _, c := range []struct {
		op, result string
		want       float64
	}{
		{opRateLimit, "allowed", 3},
		{opBudgetCheck, "allowed", 3},
		{opBudgetRecord, "lost", 3},
		{opRateLimit, "rejected", 0},
	} {
		if got := testutil.ToFloat64(m.WithLabelValues(c.op, c.result)); got != c.want {
			t.Errorf("errors{%s,%s} = %v, want %v", c.op, c.result, got, c.want)
		}
	}

	// Nine failures, one warning: the rest wait for the next interval.
	warns := logs.lines(t, "limits store unavailable")
	if len(warns) != 1 || warns[0]["level"] != "WARN" || warns[0]["operation"] != opRateLimit ||
		warns[0]["result"] != "allowed" || warns[0]["key"] != "both" {
		t.Fatalf("warnings = %v", warns)
	}
	clock.advance(storeWarnEvery)
	h.post(t, "/v1/chat/completions", chatBody)
	warns = logs.lines(t, "limits store unavailable")
	if len(warns) != 2 || warns[1]["suppressed"] != float64(8) {
		t.Fatalf("second warning = %v, want suppressed 8", warns[len(warns)-1])
	}

	if err := mr.Restart(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for len(logs.lines(t, "limits store reachable again")) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no recovery logged after Redis came back")
		}
		h.post(t, "/v1/chat/completions", chatBody)
		time.Sleep(20 * time.Millisecond)
	}

	out := logs.String()
	if strings.Contains(out, redisPassword) {
		t.Errorf("the logs contain the Redis password:\n%s", out)
	}
	start := logs.lines(t, "limits store")
	if len(start) != 1 || start[0]["url"] != "redis://redacted@"+mr.Addr()+"/0" || start[0]["failure_mode"] != "open" {
		t.Errorf("startup line = %v", start)
	}
}

func TestRedisDownFailClosed(t *testing.T) {
	mr := miniredis.RunT(t)
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1000, 0) })
	both, budgetOnly, keys := limitedKeys(t)
	h := newHarnessEnv(t, primary, newUpstream(t, status(500)),
		keys+"\nlimits: {store: redis, redis: {timeout: 200ms, failure_mode: closed}}", redisEnv(mr), &syncBuffer{})
	unlimited := h.token // the harness's "test" key has no limits
	mr.Close()

	for _, token := range []string{both, budgetOnly} {
		h.token = token
		resp := h.post(t, "/v1/chat/completions", chatBody)
		if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" ||
			errorCode(t, resp) != "limits_unavailable" {
			t.Fatalf("failure_mode closed: status %d retry-after %q", resp.StatusCode, resp.Header.Get("Retry-After"))
		}
	}
	if primary.calls.Load() != 0 {
		t.Error("a rejected request must not reach the upstream")
	}
	m := h.gw.metrics.LimitsErrors
	if got := testutil.ToFloat64(m.WithLabelValues(opRateLimit, "rejected")); got != 1 {
		t.Errorf("rate_limit rejected = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.WithLabelValues(opBudgetCheck, "rejected")); got != 1 {
		t.Errorf("budget_check rejected = %v, want 1", got)
	}

	// A key without limits needs nothing from Redis to be admitted. Its
	// spend can't be recorded, and that is counted.
	h.token = unlimited
	if resp := h.post(t, "/v1/chat/completions", chatBody); resp.StatusCode != 200 {
		t.Errorf("a key without limits: status %d, want 200", resp.StatusCode)
	}
	if got := testutil.ToFloat64(m.WithLabelValues(opBudgetRecord, "lost")); got != 1 {
		t.Errorf("budget_record lost = %v, want 1", got)
	}
}

// stalledRedis accepts connections and never answers, like a Redis that
// hangs. It returns the address.
func stalledRedis(t *testing.T) string {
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

// When the request's own deadline ends a limits check, the client still gets
// an answer: with failure_mode closed a 503, and with open the request goes
// on and times out like any other.
func TestRequestDeadlineDuringLimitsCheck(t *testing.T) {
	addr := stalledRedis(t)
	for _, tc := range []struct {
		mode string
		want int
		code string
	}{
		{"open", http.StatusGatewayTimeout, "upstream_timeout"},
		{"closed", http.StatusServiceUnavailable, "limits_unavailable"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1000, 0) })
			both, _, keys := limitedKeys(t)
			h := newHarnessEnv(t, primary, newUpstream(t, status(500)),
				keys+"\nrequest_timeout: 100ms\nlimits: {store: redis, redis: {timeout: 5s, failure_mode: "+tc.mode+"}}",
				map[string]string{"SWITCHYARD_REDIS_URL": "redis://" + addr}, &syncBuffer{})
			h.token = both
			resp := h.post(t, "/v1/chat/completions", chatBody)
			if resp.StatusCode != tc.want || errorCode(t, resp) != tc.code {
				t.Fatalf("status %d, want %d %s", resp.StatusCode, tc.want, tc.code)
			}
		})
	}
}

// A Redis that accepts connections and never answers must cost each request
// at most the timeout per call, not stall it.
func TestStalledRedisDoesNotStallRequests(t *testing.T) {
	addr := stalledRedis(t)
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1000, 0) })
	both, _, keys := limitedKeys(t)
	h := newHarnessEnv(t, primary, newUpstream(t, status(500)),
		keys+"\nlimits: {store: redis, redis: {timeout: 50ms}}",
		map[string]string{"SWITCHYARD_REDIS_URL": "redis://" + addr}, &syncBuffer{})
	h.token = both

	start := time.Now()
	resp := h.post(t, "/v1/chat/completions", chatBody)
	elapsed := time.Since(start)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d, want 200 (fail open)", resp.StatusCode)
	}
	// Three calls at 50ms each; the bound is loose for a busy machine.
	if elapsed > 2*time.Second {
		t.Errorf("request took %v with a stalled Redis and a 50ms timeout", elapsed)
	}
	if got := testutil.ToFloat64(h.gw.metrics.LimitsErrors.WithLabelValues(opRateLimit, "allowed")); got != 1 {
		t.Errorf("rate_limit allowed = %v, want 1", got)
	}
}
