package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// BenchmarkOverhead compares a request sent straight to a local fake
// upstream with the same request sent through the gateway (auth, limits, JSON
// rewrite, one extra local hop, metrics and logging).
//
// The latency group sends one request at a time, so its ns/op is the time per
// request and gateway minus direct is the latency the gateway adds. The
// throughput group sends from GOMAXPROCS goroutines, so its ns/op is wall time
// divided by requests: the inverse of throughput, not a per-request latency.
func BenchmarkOverhead(b *testing.B) {
	primary := newUpstream(b, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 100, 20) })
	h := newHarness(b, primary, newUpstream(b, status(500)), "")

	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	send := func(b *testing.B, url string) bool {
		req, _ := http.NewRequest("POST", url, strings.NewReader(chatBody))
		req.Header.Set("Authorization", "Bearer "+h.token)
		resp, err := client.Do(req)
		if err != nil {
			b.Error(err)
			return false
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			b.Errorf("status %d", resp.StatusCode)
			return false
		}
		return true
	}
	serial := func(b *testing.B, url string) {
		b.ReportAllocs()
		for b.Loop() {
			if !send(b, url) {
				return
			}
		}
	}
	parallel := func(b *testing.B, url string) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if !send(b, url) {
					return
				}
			}
		})
	}

	direct := primary.URL + "/v1/chat/completions"
	gateway := h.srv.URL + "/v1/chat/completions"
	b.Run("latency/direct", func(b *testing.B) { serial(b, direct) })
	b.Run("latency/gateway", func(b *testing.B) { serial(b, gateway) })
	b.Run("throughput/direct", func(b *testing.B) { parallel(b, direct) })
	b.Run("throughput/gateway", func(b *testing.B) { parallel(b, gateway) })
}

// BenchmarkStreaming compares a streamed chat completion read straight from
// a local fake upstream with the same stream read through the gateway, one
// request at a time. ns/op is the time to read the whole stream, and
// first-event-ns/op is the time from sending the request to reading the end
// of the first event (its data line and the blank line after it), which is
// when an SSE client hands over the first chunk.
//
// The upstream streams the way OpenAI-compatible providers do: a role chunk,
// 20 content chunks, a finish chunk, a usage chunk if the request sets
// stream_options.include_usage, and [DONE]. It writes them back to back with
// a flush after each, so the whole-stream time is relay cost, not generation
// time. The gateway asks every upstream for the usage chunk, so the client
// asks for it too and both paths receive the same 24 events; that is checked
// before timing.
func BenchmarkStreaming(b *testing.B) {
	primary := newQuietUpstream(b, streamCompletion)
	h := newHarness(b, primary, newUpstream(b, status(500)), "")
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	direct := primary.URL + "/v1/chat/completions"
	gateway := h.srv.URL + "/v1/chat/completions"

	open := func(b *testing.B, url string) *http.Response {
		req, _ := http.NewRequest("POST", url, strings.NewReader(streamBody))
		req.Header.Set("Authorization", "Bearer "+h.token)
		resp, err := client.Do(req)
		if err != nil {
			b.Fatal(err)
		}
		if resp.StatusCode != 200 {
			resp.Body.Close()
			b.Fatalf("status %d", resp.StatusCode)
		}
		return resp
	}
	wire := func(url string) []byte {
		resp := open(b, url)
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			b.Fatal(err)
		}
		return data
	}
	if d, g := wire(direct), wire(gateway); !bytes.Equal(d, g) || bytes.Count(d, dataPrefix) != len(usageStream) {
		b.Fatalf("want the same %d events on both paths\ndirect:\n%s\ngateway:\n%s", len(usageStream), d, g)
	}

	br := bufio.NewReader(nil)
	run := func(b *testing.B, url string) {
		b.ReportAllocs()
		var first time.Duration
		for b.Loop() {
			start := time.Now()
			resp := open(b, url)
			br.Reset(resp.Body)
			events, inEvent := 0, false
			for {
				line, err := br.ReadSlice('\n')
				if bytes.HasPrefix(line, dataPrefix) {
					events++
					inEvent = true
				} else if inEvent && string(line) == "\n" {
					inEvent = false
					if events == 1 {
						first += time.Since(start)
					}
				}
				if err == io.EOF {
					break
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			resp.Body.Close()
			if events != len(usageStream) {
				b.Fatalf("got %d events, want %d", events, len(usageStream))
			}
		}
		b.ReportMetric(float64(first)/float64(b.N), "first-event-ns/op")
	}

	b.Run("direct", func(b *testing.B) { run(b, direct) })
	b.Run("gateway", func(b *testing.B) {
		// Every stream's usage chunk must reach the gateway's token accounting.
		tokens := h.gw.metrics.Tokens.WithLabelValues("primary/big-model", "output")
		before := testutil.ToFloat64(tokens)
		run(b, gateway)
		if got := testutil.ToFloat64(tokens) - before; got != float64(20*b.N) {
			b.Errorf("gateway counted %v output tokens over %d streams, want 20 per stream", got, b.N)
		}
	})
}

// BenchmarkCache compares a response-cache hit through the gateway with a
// miss through the gateway and with the same request sent straight to the
// fake upstream, one request at a time, so ns/op is the time per request.
//
// Requests are non-streaming chat completions with temperature 0, which the
// cache serves. Direct and miss requests each ask a question not asked
// before, so none of them can be in the cache; hit requests repeat one
// question that is cached before the timer starts. The loop checks every
// response's X-Switchyard-Cache header, and each run ends by checking the
// upstream call count and the gateway's request metric.
func BenchmarkCache(b *testing.B) {
	primary := newQuietUpstream(b, func(w http.ResponseWriter, _ int, _ map[string]any) { completion(w, 100, 20) })
	h := newHarness(b, primary, newUpstream(b, status(500)), "cache: {enabled: true}")
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 64}}
	direct := primary.URL + "/v1/chat/completions"
	gateway := h.srv.URL + "/v1/chat/completions"

	// send asks question n and returns the response's X-Switchyard-Cache header.
	send := func(b *testing.B, url string, n int) string {
		body := `{"model":"chat","temperature":0,"messages":[{"role":"user","content":"question ` + strconv.Itoa(n) + `"}]}`
		req, _ := http.NewRequest("POST", url, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+h.token)
		resp, err := client.Do(req)
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 200 {
			b.Fatalf("status %d", resp.StatusCode)
		}
		return resp.Header.Get(headerCache)
	}
	// Question 0 is the cached one; the others are each asked once.
	asked := 0
	fresh := func() int { asked++; return asked }
	cached := func() int { return 0 }
	run := func(b *testing.B, url string, question func() int, want string) {
		b.ReportAllocs()
		for b.Loop() {
			if got := send(b, url, question()); got != want {
				b.Fatalf("X-Switchyard-Cache = %q, want %q", got, want)
			}
		}
	}
	requests := func(cache string) float64 {
		return testutil.ToFloat64(h.gw.metrics.Requests.WithLabelValues("chat", "200", cache))
	}
	check := func(b *testing.B, what string, got float64, want int) {
		if got != float64(want) {
			b.Errorf("%s = %v, want %d", what, got, want)
		}
	}

	b.Run("direct", func(b *testing.B) { run(b, direct, fresh, "") })
	b.Run("miss", func(b *testing.B) {
		calls, misses := primary.calls.Load(), requests("miss")
		run(b, gateway, fresh, "miss")
		check(b, "upstream calls", float64(primary.calls.Load()-calls), b.N)
		check(b, "cache misses", requests("miss")-misses, b.N)
	})
	b.Run("hit", func(b *testing.B) {
		send(b, gateway, 0) // cache question 0 before the timer starts
		calls, hits := primary.calls.Load(), requests("hit")
		run(b, gateway, cached, "hit")
		check(b, "upstream calls", float64(primary.calls.Load()-calls), 0)
		check(b, "cache hits", requests("hit")-hits, b.N)
	})
}

// newQuietUpstream is newUpstream without the request log, for the streaming
// and cache benchmarks. BenchmarkOverhead keeps newUpstream, whose log is
// bounded, so the work its upstream does per request is what it was in
// earlier runs.
func newQuietUpstream(b *testing.B, respond func(w http.ResponseWriter, call int, body map[string]any)) *upstream {
	u := &upstream{respond: respond}
	u.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		u.respond(w, int(u.calls.Add(1)), body)
	}))
	b.Cleanup(u.Close)
	return u
}

// streamBody asks for the usage chunk itself, as the gateway does for every
// stream, so the upstream sends the same events on both paths.
const streamBody = `{"model":"chat","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}`

var (
	dataPrefix  = []byte("data: ")
	plainStream = sseEvents(false)
	usageStream = sseEvents(true)
)

// streamCompletion streams a chat completion, with the usage chunk only when
// the request asks for it, like OpenAI's API.
func streamCompletion(w http.ResponseWriter, _ int, body map[string]any) {
	events := plainStream
	if opts, _ := body["stream_options"].(map[string]any); opts["include_usage"] == true {
		events = usageStream
	}
	w.Header().Set("Content-Type", "text/event-stream")
	for _, e := range events {
		_, _ = w.Write(e)
		w.(http.Flusher).Flush()
	}
}

// sseEvents returns the server-sent events of a 20-token chat completion in
// OpenAI's chunk format, with or without the usage chunk.
func sseEvents(usage bool) [][]byte {
	const head = `data: {"id":"chatcmpl-bench","object":"chat.completion.chunk","created":1764374400,"model":"big-model",`
	choice := func(delta, finish string) []byte {
		return []byte(head + `"choices":[{"index":0,"delta":` + delta + `,"finish_reason":` + finish + "}]}\n\n")
	}
	events := [][]byte{choice(`{"role":"assistant","content":""}`, "null")}
	for range 20 {
		events = append(events, choice(`{"content":" token"}`, "null"))
	}
	events = append(events, choice("{}", `"stop"`))
	if usage {
		events = append(events, []byte(head+`"choices":[],"usage":{"prompt_tokens":100,"completion_tokens":20,"total_tokens":120}}`+"\n\n"))
	}
	return append(events, []byte("data: [DONE]\n\n"))
}
