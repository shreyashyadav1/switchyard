package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/shreyashyadav1/switchyard/internal/auth"
	"github.com/shreyashyadav1/switchyard/internal/config"
	"github.com/shreyashyadav1/switchyard/internal/telemetry"
)

// upstreamLogSize bounds an upstream's request log. Tests send a few dozen
// requests at most; BenchmarkOverhead sends millions, and keeping them all
// grew its process to about 3 GB.
const upstreamLogSize = 1000

// upstream is a fake OpenAI-compatible provider that records what it got:
// the body, headers and path of each request, in a log that holds at most
// upstreamLogSize requests and then starts over.
type upstream struct {
	*httptest.Server
	calls   atomic.Int32
	mu      sync.Mutex
	bodies  []map[string]any
	headers []http.Header
	paths   []string
	respond func(w http.ResponseWriter, call int, body map[string]any)
}

func newUpstream(t testing.TB, respond func(w http.ResponseWriter, call int, body map[string]any)) *upstream {
	u := &upstream{respond: respond}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		n := int(u.calls.Add(1))
		u.mu.Lock()
		if len(u.bodies) == upstreamLogSize {
			// Start over, reusing the arrays: each request is still decoded,
			// copied and stored as before, but the log stops growing.
			clear(u.bodies)
			clear(u.headers)
			clear(u.paths)
			u.bodies, u.headers, u.paths = u.bodies[:0], u.headers[:0], u.paths[:0]
		}
		u.bodies = append(u.bodies, body)
		u.headers = append(u.headers, r.Header.Clone())
		u.paths = append(u.paths, r.URL.Path)
		u.mu.Unlock()
		u.respond(w, n, body)
	}))
	t.Cleanup(u.Close)
	return u
}

func (u *upstream) last() (map[string]any, http.Header) {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.bodies[len(u.bodies)-1], u.headers[len(u.headers)-1]
}

func completion(w http.ResponseWriter, in, out int) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"id":"c1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":%d,"completion_tokens":%d}}`, in, out)
}

func status(code int) func(http.ResponseWriter, int, map[string]any) {
	return func(w http.ResponseWriter, _ int, _ map[string]any) {
		http.Error(w, `{"error":{"message":"nope"}}`, code)
	}
}

type harness struct {
	gw     *Gateway
	srv    *httptest.Server
	token  string
	sleeps []time.Duration
}

// newHarness starts a gateway whose "chat" model falls back from primary to
// secondary. extra is appended to the YAML.
func newHarness(t testing.TB, primary, secondary *upstream, extra string) *harness {
	return newHarnessEnv(t, primary, secondary, extra, nil, io.Discard)
}

// newHarnessEnv is newHarness with more environment variables for the config
// and a writer for the gateway's JSON logs.
func newHarnessEnv(t testing.TB, primary, secondary *upstream, extra string, env map[string]string, logs io.Writer) *harness {
	t.Helper()
	token, digest, err := auth.NewToken()
	if err != nil {
		t.Fatal(err)
	}
	yaml := fmt.Sprintf(`
providers:
  primary: {base_url: %q, api_key_env: PRIMARY_KEY}
  secondary: {base_url: %q}
models:
  - name: chat
    targets:
      - {provider: primary, model: big-model, price: {input: 1.0, output: 2.0}}
      - {provider: secondary, model: small-model, price: {input: 0.5, output: 0.5}}
  - name: embed
    targets:
      - {provider: primary, model: embed-model, price: {input: 0.1}}
retry: {max_attempts: 2, base_delay: 10ms, max_delay: 1s}
keys:
  - {name: test, sha256: %s}
%s`, primary.URL+"/v1", secondary.URL+"/v1/", digest, extra)
	h := startHarness(t, yaml, env, logs)
	h.token = token
	return h
}

// startHarness starts a gateway with the given YAML config. PRIMARY_KEY is
// set in its environment, along with env.
func startHarness(t testing.TB, yaml string, env map[string]string, logs io.Writer) *harness {
	t.Helper()
	cfg, err := config.Parse([]byte(yaml), func(k string) (string, bool) {
		if k == "PRIMARY_KEY" {
			return "sk-primary", true
		}
		v, ok := env[k]
		return v, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{}
	h.gw, err = New(cfg, telemetry.NewMetrics(), slog.New(slog.NewJSONHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.gw.Close() })
	h.gw.sleep = func(_ context.Context, d time.Duration) error {
		h.sleeps = append(h.sleeps, d)
		return nil
	}
	h.srv = httptest.NewServer(h.gw.Handler())
	t.Cleanup(h.srv.Close)
	return h
}

func (h *harness) post(t *testing.T, path, body string, header ...string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest("POST", h.srv.URL+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+h.token)
	for i := 0; i+1 < len(header); i += 2 {
		req.Header.Set(header[i], header[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// budgeted returns a token and the YAML for a key named "budgeted" with a
// large daily budget: spend is only recorded for keys with a budget.
func budgeted(t testing.TB) (token, yaml string) {
	token, digest, err := auth.NewToken()
	if err != nil {
		t.Fatal(err)
	}
	return token, fmt.Sprintf("  - {name: budgeted, sha256: %s, daily_budget_usd: 1000}", digest)
}

// spent reads key's spend for today from the gateway's limits store.
func spent(t testing.TB, gw *Gateway, key string) float64 {
	t.Helper()
	usd, err := gw.limits.Spent(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	return usd
}

func readAll(t *testing.T, resp *http.Response) string {
	t.Helper()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func errorCode(t *testing.T, resp *http.Response) string {
	t.Helper()
	var e struct {
		Error struct{ Code string } `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
		t.Fatal(err)
	}
	return e.Error.Code
}

const chatBody = `{"model":"chat","messages":[{"role":"user","content":"hi"}],"seed":12345678901234567}`

func TestForwardsToFirstTarget(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1000, 500) })
	secondary := newUpstream(t, status(500))
	token, key := budgeted(t)
	h := newHarness(t, primary, secondary, key)
	h.token = token

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 200 {
		t.Fatalf("status %d: %s", resp.StatusCode, readAll(t, resp))
	}
	if got := resp.Header.Get(headerTarget); got != "primary/big-model" {
		t.Errorf("target header = %q", got)
	}
	// 1000 input tokens at $1/M + 500 output tokens at $2/M.
	if got := resp.Header.Get(headerCost); got != "0.002" {
		t.Errorf("cost header = %q, want 0.002", got)
	}
	body, hdr := primary.last()
	if body["model"] != "big-model" {
		t.Errorf("model not rewritten: %v", body["model"])
	}
	if got := hdr.Get("Authorization"); got != "Bearer sk-primary" {
		t.Errorf("upstream auth = %q: the provider key must replace the client key", got)
	}
	if _, ok := body["stream_options"]; ok {
		t.Error("non-streaming requests must not get stream_options")
	}
	if got := spent(t, h.gw, "budgeted"); got != 0.002 {
		t.Errorf("ledger = %v", got)
	}
	if secondary.calls.Load() != 0 {
		t.Error("secondary should not be called")
	}
}

func TestPreservesLargeIntegers(t *testing.T) {
	var raw string
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	primary.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		raw = string(b)
		completion(w, 1, 1)
	})
	h := newHarness(t, primary, newUpstream(t, status(500)), "")
	h.post(t, "/v1/chat/completions", chatBody)
	if !strings.Contains(raw, `"seed":12345678901234567`) {
		t.Errorf("seed changed on the way through: %s", raw)
	}
}

func TestRetriesTransientErrorThenSucceeds(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, call int, _ map[string]any) {
		if call == 1 {
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		completion(w, 10, 10)
	})
	secondary := newUpstream(t, status(500))
	h := newHarness(t, primary, secondary, "")

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 200 || resp.Header.Get(headerTarget) != "primary/big-model" {
		t.Fatalf("status %d target %q", resp.StatusCode, resp.Header.Get(headerTarget))
	}
	if primary.calls.Load() != 2 || secondary.calls.Load() != 0 {
		t.Errorf("calls: primary %d secondary %d", primary.calls.Load(), secondary.calls.Load())
	}
	if len(h.sleeps) != 1 || h.sleeps[0] < 5*time.Millisecond || h.sleeps[0] > 10*time.Millisecond {
		t.Errorf("backoff sleeps = %v, want one in [5ms, 10ms]", h.sleeps)
	}
}

func TestFallsBackAfterRetriesRunOut(t *testing.T) {
	primary := newUpstream(t, status(http.StatusBadGateway))
	secondary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 100, 100) })
	h := newHarness(t, primary, secondary, "")

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 200 || resp.Header.Get(headerTarget) != "secondary/small-model" {
		t.Fatalf("status %d target %q", resp.StatusCode, resp.Header.Get(headerTarget))
	}
	if primary.calls.Load() != 2 {
		t.Errorf("primary should be tried max_attempts=2 times, got %d", primary.calls.Load())
	}
	body, hdr := secondary.last()
	if body["model"] != "small-model" {
		t.Errorf("fallback model = %v", body["model"])
	}
	if hdr.Get("Authorization") != "" {
		t.Error("a provider without api_key_env must get no Authorization header")
	}
	attempts := h.gw.metrics.Attempts
	if got := testutil.ToFloat64(attempts.WithLabelValues("primary/big-model", "retryable")); got != 2 {
		t.Errorf("retryable attempts metric = %v", got)
	}
}

func TestFallsBackImmediatelyOnAuthError(t *testing.T) {
	primary := newUpstream(t, status(http.StatusUnauthorized))
	secondary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	h := newHarness(t, primary, secondary, "")

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 200 || primary.calls.Load() != 1 || len(h.sleeps) != 0 {
		t.Fatalf("status %d, primary calls %d, sleeps %v", resp.StatusCode, primary.calls.Load(), h.sleeps)
	}
}

func TestLongRetryAfterSkipsToNextTarget(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) {
		w.Header().Set("Retry-After", "30")
		http.Error(w, "slow down", http.StatusTooManyRequests)
	})
	secondary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	h := newHarness(t, primary, secondary, "")

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 200 || primary.calls.Load() != 1 || len(h.sleeps) != 0 {
		t.Fatalf("status %d, primary calls %d, sleeps %v", resp.StatusCode, primary.calls.Load(), h.sleeps)
	}
}

func TestShortRetryAfterIsHonored(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, call int, _ map[string]any) {
		if call == 1 {
			w.Header().Set("Retry-After", "0.5")
			http.Error(w, "slow down", http.StatusTooManyRequests)
			return
		}
		completion(w, 1, 1)
	})
	h := newHarness(t, primary, newUpstream(t, status(500)), "")

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 200 || len(h.sleeps) != 1 || h.sleeps[0] != 500*time.Millisecond {
		t.Fatalf("status %d, sleeps %v", resp.StatusCode, h.sleeps)
	}
}

func TestClientErrorIsRelayedWithoutFallback(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"bad messages","code":"invalid_messages"}}`)
	})
	secondary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	h := newHarness(t, primary, secondary, "")

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 400 || errorCode(t, resp) != "invalid_messages" {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if secondary.calls.Load() != 0 || primary.calls.Load() != 1 {
		t.Error("a bad request must not be retried or sent to another target")
	}
}

func TestAllTargetsFailing(t *testing.T) {
	h := newHarness(t, newUpstream(t, status(500)), newUpstream(t, status(404)), "")
	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != http.StatusBadGateway || errorCode(t, resp) != "all_targets_failed" {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestOpenBreakerSkipsFailingTarget(t *testing.T) {
	primary := newUpstream(t, status(http.StatusBadGateway))
	secondary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	h := newHarness(t, primary, secondary, "breaker: {failure_threshold: 2, cooldown: 30s}")

	for range 2 {
		if resp := h.post(t, "/v1/chat/completions", chatBody); resp.StatusCode != 200 {
			t.Fatalf("status %d", resp.StatusCode)
		}
	}
	if primary.calls.Load() != 4 {
		t.Fatalf("primary calls = %d, want 2 requests x 2 attempts", primary.calls.Load())
	}
	sleeps := len(h.sleeps)

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 200 || resp.Header.Get(headerTarget) != "secondary/small-model" {
		t.Fatalf("status %d target %q", resp.StatusCode, resp.Header.Get(headerTarget))
	}
	if primary.calls.Load() != 4 || len(h.sleeps) != sleeps {
		t.Errorf("an open breaker must skip the target without retries: calls %d, sleeps %v", primary.calls.Load(), h.sleeps)
	}
	m := h.gw.metrics
	if got := testutil.ToFloat64(m.BreakerSkips.WithLabelValues("primary/big-model")); got != 1 {
		t.Errorf("skips metric = %v", got)
	}
	if got := testutil.ToFloat64(m.BreakerState.WithLabelValues("primary/big-model")); got != 1 {
		t.Errorf("state metric = %v, want 1 (open)", got)
	}
	if got := testutil.ToFloat64(m.BreakerState.WithLabelValues("secondary/small-model")); got != 0 {
		t.Errorf("secondary state metric = %v, want 0 (closed)", got)
	}
}

func TestAllBreakersOpenFailsFast(t *testing.T) {
	primary, secondary := newUpstream(t, status(500)), newUpstream(t, status(500))
	h := newHarness(t, primary, secondary, "breaker: {failure_threshold: 1, cooldown: 30s}")

	if resp := h.post(t, "/v1/chat/completions", chatBody); resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("first request status %d", resp.StatusCode)
	}
	calls := primary.calls.Load() + secondary.calls.Load()

	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "30" {
		t.Fatalf("status %d, Retry-After %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
	if code := errorCode(t, resp); code != "all_targets_unavailable" {
		t.Errorf("code = %q", code)
	}
	if got := primary.calls.Load() + secondary.calls.Load(); got != calls {
		t.Errorf("upstream calls went from %d to %d while every breaker was open", calls, got)
	}
}

func TestBreakerProbesAfterCooldown(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) {
		if down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		completion(w, 1, 1)
	})
	secondary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	h := newHarness(t, primary, secondary, "breaker: {failure_threshold: 1, cooldown: 30s}")
	now := time.Unix(1_700_000_000, 0)
	h.gw.now = func() time.Time { return now }

	h.post(t, "/v1/chat/completions", chatBody) // trips the primary's breaker
	down.Store(false)
	now = now.Add(10 * time.Second)
	if resp := h.post(t, "/v1/chat/completions", chatBody); resp.Header.Get(headerTarget) != "secondary/small-model" {
		t.Fatalf("during the cooldown target = %q", resp.Header.Get(headerTarget))
	}
	now = now.Add(20 * time.Second)
	if resp := h.post(t, "/v1/chat/completions", chatBody); resp.Header.Get(headerTarget) != "primary/big-model" {
		t.Fatalf("after the cooldown target = %q, want the probe to reach the primary", resp.Header.Get(headerTarget))
	}
	if got := testutil.ToFloat64(h.gw.metrics.BreakerState.WithLabelValues("primary/big-model")); got != 0 {
		t.Errorf("state metric = %v, want 0 (closed) after a good probe", got)
	}
}

func TestClientErrorsDoNotTripBreaker(t *testing.T) {
	primary := newUpstream(t, status(http.StatusBadRequest))
	h := newHarness(t, primary, newUpstream(t, status(500)), "breaker: {failure_threshold: 1}")
	for range 3 {
		if resp := h.post(t, "/v1/chat/completions", chatBody); resp.StatusCode != 400 {
			t.Fatalf("status %d", resp.StatusCode)
		}
	}
	if primary.calls.Load() != 3 {
		t.Errorf("primary calls = %d; a 400 means the target is up", primary.calls.Load())
	}
}

func TestBreakerCanBeDisabled(t *testing.T) {
	primary := newUpstream(t, status(500))
	secondary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	h := newHarness(t, primary, secondary, "breaker: {disabled: true, failure_threshold: 1}")
	for range 3 {
		h.post(t, "/v1/chat/completions", chatBody)
	}
	if primary.calls.Load() != 6 {
		t.Errorf("primary calls = %d, want every request to try it twice", primary.calls.Load())
	}
}

func TestStreamingPassesChunksAndCountsUsage(t *testing.T) {
	chunks := []string{
		`data: {"choices":[{"delta":{"content":"Hel"}}]}`,
		`data: {"choices":[{"delta":{"content":"lo"}}]}`,
		`data: {"choices":[],"usage":{"prompt_tokens":2000,"completion_tokens":1000}}`,
		`data: [DONE]`,
	}
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, c := range chunks {
			fmt.Fprintf(w, "%s\n\n", c)
			w.(http.Flusher).Flush()
		}
	})
	token, key := budgeted(t)
	h := newHarness(t, primary, newUpstream(t, status(500)), key)
	h.token = token

	resp := h.post(t, "/v1/chat/completions",
		`{"model":"chat","stream":true,"stream_options":{"foo":1},"messages":[{"role":"user","content":"hi"}]}`)
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("status %d content-type %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	var got []string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if line := sc.Text(); line != "" {
			got = append(got, line)
		}
	}
	if strings.Join(got, "\n") != strings.Join(chunks, "\n") {
		t.Errorf("client got:\n%s", strings.Join(got, "\n"))
	}
	body, _ := primary.last()
	opts, _ := body["stream_options"].(map[string]any)
	if opts["include_usage"] != true || opts["foo"] != float64(1) {
		t.Errorf("stream_options = %v: include_usage must be added and client options kept", opts)
	}
	// 2000 × $1/M + 1000 × $2/M
	if got := spent(t, h.gw, "budgeted"); got != 0.004 {
		t.Errorf("ledger = %v, want 0.004", got)
	}
}

func TestCache(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 10, 10) })
	h := newHarness(t, primary, newUpstream(t, status(500)), "cache: {enabled: true}")
	deterministic := `{"model":"chat","temperature":0,"messages":[{"role":"user","content":"hi"}]}`

	first := h.post(t, "/v1/chat/completions", deterministic)
	firstBody := readAll(t, first)
	if first.Header.Get(headerCache) != "miss" {
		t.Errorf("first request cache header = %q", first.Header.Get(headerCache))
	}
	second := h.post(t, "/v1/chat/completions", deterministic)
	if second.Header.Get(headerCache) != "hit" || readAll(t, second) != firstBody {
		t.Error("identical temperature-0 request should be served from cache")
	}
	if second.Header.Get(headerCost) != "0" || second.Header.Get(headerTarget) != "primary/big-model" {
		t.Errorf("hit headers: cost %q target %q", second.Header.Get(headerCost), second.Header.Get(headerTarget))
	}
	if primary.calls.Load() != 1 {
		t.Errorf("upstream calls = %d, want 1", primary.calls.Load())
	}

	sampled := h.post(t, "/v1/chat/completions", `{"model":"chat","temperature":0.7,"messages":[]}`)
	if sampled.Header.Get(headerCache) != "" {
		t.Error("sampled requests must bypass the cache")
	}
	h.post(t, "/v1/embeddings", `{"model":"embed","input":"x"}`)
	if h.post(t, "/v1/embeddings", `{"model":"embed","input":"x"}`).Header.Get(headerCache) != "hit" {
		t.Error("embeddings are deterministic and should be cached")
	}
	if got := testutil.ToFloat64(h.gw.metrics.Requests.WithLabelValues("chat", "200", "hit")); got != 1 {
		t.Errorf("cache hit metric = %v", got)
	}
}

func TestCacheableRules(t *testing.T) {
	cases := []struct {
		body   string
		stream bool
		want   bool
	}{
		{`{"temperature":0}`, false, true},
		{`{"temperature":0.0}`, false, true},
		{`{"temperature":0}`, true, false},
		{`{"temperature":0.2}`, false, false},
		{`{}`, false, false},
		{`{"temperature":0,"n":3}`, false, false},
	}
	for _, tc := range cases {
		dec := json.NewDecoder(strings.NewReader(tc.body))
		dec.UseNumber()
		var req map[string]any
		_ = dec.Decode(&req)
		if got := cacheable(chatPath, req, tc.stream); got != tc.want {
			t.Errorf("%s stream=%v: got %v", tc.body, tc.stream, got)
		}
	}
}

// sizedCompletion returns a chat completion with usage that is exactly n
// bytes long.
func sizedCompletion(n int) string {
	head := `{"id":"c1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"`
	tail := `"}}],"usage":{"prompt_tokens":100,"completion_tokens":20}}`
	return head + strings.Repeat("a", n-len(head)-len(tail)) + tail
}

func TestResponseSizeLimit(t *testing.T) {
	const limit = 4096
	const deterministic = `{"model":"chat","temperature":0,"messages":[{"role":"user","content":"hi"}]}`
	cases := []struct {
		name    string
		size    int
		chunked bool // no Content-Length: the gateway finds the size by reading
	}{
		{"at the limit", limit, false},
		{"at the limit, chunked", limit, true},
		{"over the limit", limit + 1, false},
		{"over the limit, chunked", limit + 1, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := sizedCompletion(tc.size)
			primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) {
				w.Header().Set("Content-Type", "application/json")
				if tc.chunked {
					w.(http.Flusher).Flush()
				} else {
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
				}
				io.WriteString(w, body)
			})
			secondary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
			token, key := budgeted(t)
			logs := &syncBuffer{}
			h := newHarnessEnv(t, primary, secondary, key+"\ncache: {enabled: true}", nil, logs)
			h.token = token
			if h.gw.maxResponse != 64<<20 {
				t.Fatalf("default limit = %d, want 64 MiB", h.gw.maxResponse)
			}
			h.gw.maxResponse = limit
			tooLarge := h.gw.metrics.ResponseTooLarge.WithLabelValues("primary/big-model")

			if tc.size <= limit {
				resp := h.post(t, "/v1/chat/completions", deterministic)
				if got := readAll(t, resp); resp.StatusCode != 200 || got != body {
					t.Fatalf("status %d, %d bytes; want 200 and the whole %d-byte body", resp.StatusCode, len(got), len(body))
				}
				if got := resp.Header.Get(headerCost); got != "0.00014" {
					t.Errorf("cost header = %q, want 0.00014", got)
				}
				hit := h.post(t, "/v1/chat/completions", deterministic)
				if hit.Header.Get(headerCache) != "hit" || readAll(t, hit) != body {
					t.Error("the response should be cached whole")
				}
				if got := testutil.ToFloat64(tooLarge); got != 0 {
					t.Errorf("too-large metric = %v, want 0", got)
				}
				return
			}

			// Twice: a refused response must not be cached.
			for range 2 {
				resp := h.post(t, "/v1/chat/completions", deterministic)
				if resp.StatusCode != http.StatusBadGateway || errorCode(t, resp) != "upstream_response_too_large" {
					t.Fatalf("status %d, want 502 upstream_response_too_large", resp.StatusCode)
				}
				if got := resp.Header.Get(headerTarget); got != "primary/big-model" {
					t.Errorf("target header = %q", got)
				}
				if resp.Header.Get(headerCache) != "" || resp.Header.Get(headerCost) != "" {
					t.Error("a refused response must not carry cache or cost headers")
				}
			}
			if primary.calls.Load() != 2 || secondary.calls.Load() != 0 {
				t.Errorf("calls: primary %d, secondary %d; want 2 and 0 (no retry, no fallback, no cache)",
					primary.calls.Load(), secondary.calls.Load())
			}
			if got := testutil.ToFloat64(tooLarge); got != 2 {
				t.Errorf("too-large metric = %v, want 2", got)
			}
			if got := spent(t, h.gw, "budgeted"); got != 0 {
				t.Errorf("spend = %v; the cost of a refused response is unknown", got)
			}
			lines := logs.lines(t, "request")
			if len(lines) != 2 {
				t.Fatalf("got %d request log lines, want 2", len(lines))
			}
			for _, line := range lines {
				if line["status"] != float64(502) || line["level"] != "WARN" ||
					!strings.Contains(fmt.Sprint(line["error"]), "larger than 4096 bytes") {
					t.Errorf("log line = %v, want a 502 warning with the error", line)
				}
			}
		})
	}
}

func TestRateLimit(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	token, digest, _ := auth.NewToken()
	h := newHarness(t, primary, newUpstream(t, status(500)),
		fmt.Sprintf("  - {name: slow, sha256: %s, requests_per_minute: 1}", digest))
	h.token = token

	if resp := h.post(t, "/v1/chat/completions", chatBody); resp.StatusCode != 200 {
		t.Fatalf("first request status %d", resp.StatusCode)
	}
	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") != "60" || errorCode(t, resp) != "rate_limit_exceeded" {
		t.Fatalf("status %d retry-after %q", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

func TestDailyBudget(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1_000_000, 0) })
	token, digest, _ := auth.NewToken()
	h := newHarness(t, primary, newUpstream(t, status(500)),
		fmt.Sprintf("  - {name: capped, sha256: %s, daily_budget_usd: 0.5}", digest))
	h.token = token

	if resp := h.post(t, "/v1/chat/completions", chatBody); resp.StatusCode != 200 {
		t.Fatalf("first request status %d", resp.StatusCode) // costs $1, over the $0.50 budget
	}
	resp := h.post(t, "/v1/chat/completions", chatBody)
	if resp.StatusCode != 429 || errorCode(t, resp) != "insufficient_quota" {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if primary.calls.Load() != 1 {
		t.Error("a request over budget must not reach the upstream")
	}
}

func TestRequestValidation(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	h := newHarness(t, primary, newUpstream(t, status(500)), "max_body_bytes: 200")

	cases := []struct {
		name, body, token string
		status            int
		code              string
	}{
		{"missing key", chatBody, "", 401, "invalid_api_key"},
		{"wrong key", chatBody, "sy_wrong", 401, "invalid_api_key"},
		{"unknown model", `{"model":"gpt-9"}`, h.token, 404, "model_not_found"},
		{"not json", `hello`, h.token, 400, "invalid_json"},
		{"too large", `{"model":"chat","x":"` + strings.Repeat("a", 300) + `"}`, h.token, 413, "request_too_large"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h.token = tc.token
			resp := h.post(t, "/v1/chat/completions", tc.body)
			if resp.StatusCode != tc.status || errorCode(t, resp) != tc.code {
				t.Fatalf("status %d", resp.StatusCode)
			}
		})
	}
	if primary.calls.Load() != 0 {
		t.Error("invalid requests must not reach the upstream")
	}
}

// The trace context and baggage an instrumented caller sends.
const (
	callerTraceID     = "4bf92f3577b34da6a3ce929d0e0e4736"
	callerSpanID      = "00f067aa0ba902b7"
	callerTraceparent = "00-" + callerTraceID + "-" + callerSpanID + "-01"
	callerTracestate  = "vendor=opaque"
)

// newTraceHarness starts a gateway with two models: "hosted", served by a
// provider with default settings, as a hosted API such as Groq would be, and
// "selfhosted", served by one that sets propagate_trace. It sends one request
// to each, with the caller's trace context and baggage.
func newTraceHarness(t *testing.T, logs io.Writer, setup func(*harness)) (hosted, selfHosted *upstream) {
	t.Helper()
	ok := func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) }
	hosted, selfHosted = newUpstream(t, ok), newUpstream(t, ok)
	token, digest, err := auth.NewToken()
	if err != nil {
		t.Fatal(err)
	}
	h := startHarness(t, fmt.Sprintf(`
providers:
  hosted: {base_url: %q}
  selfhosted: {base_url: %q, propagate_trace: true}
models:
  - {name: hosted, targets: [{provider: hosted, model: m}]}
  - {name: selfhosted, targets: [{provider: selfhosted, model: m}]}
keys:
  - {name: test, sha256: %s}
`, hosted.URL+"/v1", selfHosted.URL+"/v1", digest), nil, logs)
	h.token = token
	setup(h)
	for _, model := range []string{"hosted", "selfhosted"} {
		resp := h.post(t, "/v1/chat/completions", `{"model":"`+model+`","messages":[]}`,
			"traceparent", callerTraceparent,
			"tracestate", callerTracestate,
			"baggage", "user.email=someone%40example.com,tenant=acme")
		if resp.StatusCode != 200 {
			t.Fatalf("%s: status %d", model, resp.StatusCode)
		}
	}
	// A provider that doesn't opt in gets no trace headers at all.
	_, hdr := hosted.last()
	for _, name := range []string{"traceparent", "tracestate", "baggage"} {
		if got := hdr.Get(name); got != "" {
			t.Errorf("hosted provider got %s: %q", name, got)
		}
	}
	// The caller's baggage never goes upstream.
	if _, hdr := selfHosted.last(); hdr.Get("baggage") != "" {
		t.Errorf("self-hosted provider got baggage: %q", hdr.Get("baggage"))
	}
	return hosted, selfHosted
}

// Without an OTLP exporter, the gateway's spans don't record and carry the
// caller's span context, so a provider that opts in gets the caller's
// traceparent as sent.
func TestTraceContextOnlyForProvidersThatOptIn(t *testing.T) {
	logs := &syncBuffer{}
	_, selfHosted := newTraceHarness(t, logs, func(*harness) {})

	_, hdr := selfHosted.last()
	if got := hdr.Get("traceparent"); got != callerTraceparent {
		t.Errorf("self-hosted traceparent = %q, want the caller's, %q", got, callerTraceparent)
	}
	if got := hdr.Get("tracestate"); got != callerTracestate {
		t.Errorf("self-hosted tracestate = %q, want %q", got, callerTracestate)
	}
	// The access log still ties both requests to the caller's trace.
	lines := logs.lines(t, "request")
	if len(lines) != 2 {
		t.Fatalf("got %d request log lines, want 2", len(lines))
	}
	for _, line := range lines {
		if line["trace_id"] != callerTraceID {
			t.Errorf("logged trace_id = %v, want the caller's, %s", line["trace_id"], callerTraceID)
		}
	}
}

// With spans exported, they still join the caller's trace, and a provider
// that opts in gets the gateway's client span as its parent.
func TestTraceContextWithExportedSpans(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	_, selfHosted := newTraceHarness(t, io.Discard, func(h *harness) {
		h.gw.tracer = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test")
	})

	var client sdktrace.ReadOnlySpan
	servers := 0
	for _, s := range spans.Ended() {
		if got := s.SpanContext().TraceID().String(); got != callerTraceID {
			t.Errorf("span %q is in trace %s, want the caller's, %s", s.Name(), got, callerTraceID)
		}
		switch s.SpanKind() {
		case trace.SpanKindServer:
			servers++
			if p := s.Parent(); !p.IsRemote() || p.SpanID().String() != callerSpanID {
				t.Errorf("server span's parent = %s (remote %v), want the caller's span %s", p.SpanID(), p.IsRemote(), callerSpanID)
			}
		case trace.SpanKindClient:
			for _, kv := range s.Attributes() {
				if kv.Key == "gen_ai.provider.name" && kv.Value.AsString() == "selfhosted" {
					client = s
				}
			}
		}
	}
	if servers != 2 || client == nil {
		t.Fatalf("recorded %d server spans and self-hosted client span %v, want 2 and one", servers, client)
	}
	_, hdr := selfHosted.last()
	want := "00-" + callerTraceID + "-" + client.SpanContext().SpanID().String() + "-01"
	if got := hdr.Get("traceparent"); got != want {
		t.Errorf("self-hosted traceparent = %q, want %q (the gateway's client span)", got, want)
	}
	if got := hdr.Get("tracestate"); got != callerTracestate {
		t.Errorf("self-hosted tracestate = %q, want %q", got, callerTracestate)
	}
}

func TestListModels(t *testing.T) {
	h := newHarness(t, newUpstream(t, status(500)), newUpstream(t, status(500)), "")
	req, _ := http.NewRequest("GET", h.srv.URL+"/v1/models", nil)
	req.Header.Set("Authorization", "Bearer "+h.token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out struct {
		Data []struct{ ID string } `json:"data"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if len(out.Data) != 2 || out.Data[0].ID != "chat" || out.Data[1].ID != "embed" {
		t.Errorf("models = %+v", out.Data)
	}
}

func TestRetryAfterParsing(t *testing.T) {
	now := time.Date(2026, 10, 20, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"2", 2 * time.Second, true},
		{"0.25", 250 * time.Millisecond, true},
		{now.Add(3 * time.Second).Format(http.TimeFormat), 3 * time.Second, true},
		{"", 0, false},
		{"soon", 0, false},
	}
	for _, tc := range cases {
		got, ok := retryAfter(tc.in, now)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%q: got %v %v", tc.in, got, ok)
		}
	}
}

func TestGroqSDKPathAlias(t *testing.T) {
	primary := newUpstream(t, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 1, 1) })
	h := newHarness(t, primary, newUpstream(t, status(500)), "")

	resp := h.post(t, "/openai/v1/chat/completions", chatBody)
	if resp.StatusCode != 200 || resp.Header.Get(headerTarget) != "primary/big-model" {
		t.Fatalf("status %d target %q", resp.StatusCode, resp.Header.Get(headerTarget))
	}
	// The alias only changes the client-facing path: upstreams still get their own.
	if got := primary.paths[0]; got != "/v1/chat/completions" {
		t.Errorf("upstream path = %q", got)
	}
}
