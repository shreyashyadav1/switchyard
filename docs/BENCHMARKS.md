# Benchmarks

## Full re-run on mains power (2026-12-22)

The 2026-11-29 streaming and cache figures were taken in Low Power Mode, and that run's throughput
numbers came from a test process holding about 3 GB (see below). This re-runs every benchmark in
one go with neither problem: on mains power, Low Power Mode off throughout, and with the fake
upstream's request log bounded (c45aa9c).

- Command: `go test -run '^$' -bench . -benchmem -count=10 ./internal/proxy` (unchanged)
- Code: main at 2be0188. Since 2026-11-29 the gateway has gained the optional Redis store (#6),
  trace context only for opted-in providers and the 64 MiB response limit (#7), and the Redis
  timeout fix (#9); the benchmark harness changed only in c45aa9c (bounded log).
- Machine: the same MacBook Air (Apple M3, 8 GB, macOS 27.2.1, go1.27.3), on mains power,
  `pmset` reporting `lowpowermode 0` before and after; load average 1.86 before, 3.43 after
- Raw output: [benchmarks/2026-12-22-ac-power.txt](benchmarks/2026-12-22-ac-power.txt) (the
  power state and load are recorded in its header and footer)

**The bounded log did what was expected.** The whole run took 112 s, against 622 s on 2026-11-29
and 607 s on 2026-11-04. The test process's resident memory, sampled every 10 s with `ps`, peaked
at 37 MB, where the 2026-11-29 run reached about 3 GB. The throughput runs also became steady:
the gateway's range over 10 runs is 24.2–24.8 µs, where it was 23.0–46.6 µs.

| Benchmark | Direct, median (range) | Through the gateway, median (range) | Added by the gateway |
| --- | --- | --- | --- |
| Latency, one request at a time | 34.4 µs (32.6–34.9) | 80.8 µs (80.2–89.6) | **≈ 46 µs** |
| Throughput, 8 goroutines | 10.5 µs (10.4–10.5) | 24.4 µs (24.2–24.8) | about 2.3× the CPU |
| Stream, first event | 35.4 µs (35.3–35.6) | 80.0 µs (79.5–81.3) | **≈ 45 µs** |
| Stream, whole (24 events) | 66.1 µs (66.0–66.8) | 173.0 µs (172.8–174.1) | ≈ 107 µs |
| Cache miss | 33.9 µs (33.8–34.1) | 82.2 µs (82.0–82.8) | ≈ 48 µs |
| Cache hit | 33.9 µs (33.8–34.1) | 40.7 µs (40.6–40.8) | ≈ 7 µs |

The direct column for the cache rows is the same direct request in both rows. Allocations per
request: latency 115 direct and 311 through the gateway; stream 122 and 381; cache 115 direct,
331 on a miss and 161 on a hit.

What changed against 2026-11-29:

- **Latency overhead held:** ≈ 46 µs, against ≈ 45 µs on 2026-11-29 and ≈ 44 µs on 2026-11-04,
  within the spread of the runs. The Redis store is off by default, as in this benchmark.
- **Low Power Mode cost about 1.5×, as estimated.** The same non-streaming gateway request took
  122.3 µs in Low Power Mode and 80.8 µs here (1.51×). On mains power the first stream event
  arrives ≈ 45 µs later through the gateway (69 µs in Low Power Mode): again about what a whole
  non-streaming request costs. The other 23 events add about 62 µs, 2.7 µs each (4.5 µs in
  Low Power Mode). A cache hit takes 40.7 µs (61.8 µs), half a miss as before, and 7 µs more
  than going straight to the fake upstream.
- **Allocations rose slightly:** 311 per gateway request, against 306; streams 381 against 378;
  cache misses 331 against 329 and hits 161 against 159. The gateway code changed between the
  two runs (#6, #7, #9), and I haven't traced which change adds them. Bytes per request moved by
  under 3 KB.

As before, the upstream is a fake on loopback: provider latency, network jitter, real model pacing
of streams and the Redis store's round trips are not measured.

## Gateway overhead, streaming and response cache (2026-11-29)

The overhead benchmark again, now that the gateway has circuit breakers, and the first numbers for
streamed responses and response-cache hits. The upstream is still a local fake on loopback, so
provider latency and network jitter are left out: these are the gateway's own costs.

- Command: `go test -run '^$' -bench . -benchmem -count=10 ./internal/proxy`
- Code: `internal/proxy/bench_test.go` at commit 1f5da11 (gateway code as on main at 8b7d7a7, with
  the circuit breakers). `BenchmarkOverhead` is unchanged since 2c325bc.
- Machine: MacBook Air, Apple M3, 8 cores (4 performance, 4 efficiency), 8 GB, macOS 27.2.1,
  go1.27.3, on battery; load average 1.8 before the run and 6.1 after (up to 11.3 during the
  throughput runs)
- Raw output: [benchmarks/2026-11-29-overhead-stream-cache.txt](benchmarks/2026-11-29-overhead-stream-cache.txt)

**Low Power Mode came on during the run.** About 8½ minutes in, macOS switched to Low Power Mode,
which puts the processor on a 5 W power budget (the kernel logged "Low Power Mode is now enabled
(budget: 5.0W)"). By then the latency runs and nearly all the throughput runs were done; the
streaming and cache runs came after. Low Power Mode makes these benchmarks about 1.5× slower on
this machine, so those numbers can't be set against the latency table. To compare like with like, the latency,
streaming and cache benchmarks were then run again together, all in Low Power Mode, with
`-bench 'Overhead/latency|Streaming|Cache'` (load average 2.97 before, 3.5 after; raw output:
[benchmarks/2026-11-29-low-power-mode.txt](benchmarks/2026-11-29-low-power-mode.txt)). The
streaming and cache tables below come from that run, next to its own latency numbers. The full
run's streaming and cache medians were within 7 % of them.

### Latency (one request at a time)

From the full run, before Low Power Mode came on: the same benchmark, request and command as on
2026-11-04.

| Path | Median per request | Range over 10 runs | Allocations | 2026-11-04 median |
| --- | --- | --- | --- | --- |
| Direct to upstream | 35.1 µs | 34.4–37.5 µs | 115 allocs, ~9.5 KB | 34.7 µs |
| Through the gateway | 79.9 µs | 79.6–81.8 µs | 306 allocs, ~24 KB | 78.9 µs |
| **Added by the gateway** | **≈ 45 µs** | | +191 allocs, +14.5 KB | ≈ 44 µs |

The circuit breakers haven't changed the overhead measurably: it is about 0.5 µs above the
2026-11-04 figure, well within the spread of either path's runs. The gateway now makes 306
allocations per request, 2 more than then, but the 2026-11-04 code (2c325bc) also makes 306
today, so the change isn't in the code; I haven't found its cause.

### Throughput (8 goroutines)

Wall time divided by requests: median 9.9 µs direct and 25.8 µs through the gateway (11.8 and
30.4 µs on 2026-11-04), ranges 9.4–13.5 µs and 23.0–46.6 µs. These runs use every core, and the
load average rose to 11; Low Power Mode came on during the last of them, so the last gateway run
(46.6 µs) probably ran in it. As before, treat them as a rough ratio (the gateway costs about 2.6×
the CPU of a bare proxy hop), not a capacity figure.

### Streaming (one stream at a time, Low Power Mode)

Each request is a `/v1/chat/completions` call with `"stream": true`. The fake upstream answers the
way OpenAI-compatible providers do: a role chunk, 20 content chunks, a finish chunk, the usage
chunk and `data: [DONE]`, 24 events and 4,139 bytes, written back to back with a flush after each.
The gateway adds `stream_options.include_usage` to every streamed request, and the upstream sends
the usage chunk only when asked, so the client sets it too: both paths then receive the same 24
events. The benchmark checks that byte for byte before timing, and checks that the gateway counted
the usage of every stream.

*First event* is the time from sending the request to reading the blank line that ends the first
event, which is when an SSE client such as the OpenAI SDKs hands over the first chunk. *Whole
stream* runs to the end of the response.

| Path | First event, median | Range | Whole stream, median | Range | Allocations |
| --- | --- | --- | --- | --- | --- |
| Direct to upstream | 54.4 µs | 54.1–58.3 µs | 108.1 µs | 107.8–115.4 µs | 122 allocs, ~9.9 KB |
| Through the gateway | 123.2 µs | 121.8–127.4 µs | 280.5 µs | 279.8–288.3 µs | 378 allocs, ~66 KB |
| **Added by the gateway** | **≈ 69 µs** | | **≈ 172 µs** | | +256 allocs, +56 KB |

In the same run a non-streaming request took 52.6 µs direct and 122.3 µs through the gateway, so
the gateway added 70 µs: the first event costs about what a whole non-streaming request does
(auth, limits, the JSON rewrite and the extra hop). After it, the gateway reads the upstream line by line
and writes and flushes each line, including the blank line between events, and the other 23 events
add about 104 µs, 4.5 µs each. They arrive back to back, so the gateway can read several with one
system call; a stream paced by a real model may cost more per event, which isn't measured. A
32 KiB buffer that the gateway reads each stream with accounts for over half of the extra memory.

### Response cache (one request at a time, Low Power Mode)

Each request is a non-streaming chat completion with `"temperature": 0`, which the cache serves.
Embeddings go through the same lookup; streamed requests, and chat requests without
`temperature: 0` or with `n` other than 1, skip it. Direct and miss requests each ask a question not
asked before, so a miss pays for the lookup, the upstream call and storing the answer; after the
first 1,000 misses the cache is full, so each store also evicts the oldest entry. Hit requests
repeat one question that is cached before the timer starts. The benchmark checks every gateway
response's `X-Switchyard-Cache` header and, after each run, that hits made no upstream calls and
that `switchyard_requests_total` counted each hit and miss.

| Request | Median per request | Range over 10 runs | Allocations |
| --- | --- | --- | --- |
| Direct to upstream | 51.1 µs | 50.9–51.3 µs | 115 allocs, ~9.8 KB |
| Through the gateway, cache miss | 127.4 µs | 126.9–129.2 µs | 329 allocs, ~28 KB |
| Through the gateway, cache hit | 61.8 µs | 61.3–62.1 µs | 159 allocs, ~14 KB |

A hit skips the upstream call and takes about half as long as a miss. It is still 11 µs slower than
going straight to the fake upstream: on a hit, the gateway's own work (auth and limits, parsing the
request and hashing it into the cache key, metrics and logging) costs more than this fake's whole
answer. Against a hosted provider a hit also saves the provider's latency, usually hundreds of
milliseconds, and its price; neither is measured here.

### BenchmarkOverhead's fake upstream keeps every request

The fake upstream in `BenchmarkOverhead` (`newUpstream` in `proxy_test.go`) keeps every request it
receives, about 1.3 KB each, and over its 40 runs the benchmark sends about 2.3 million. By the last
throughput runs the test process holds about 3 GB (free memory on the Mac fell from 60 % to 31 %),
and the garbage collection that the testing package runs before each run has to go through all of
it. That is the likely reason the throughput runs took about 8 minutes for under 30 seconds of
timed work. The benchmark is left as it was so its numbers compare with 2026-11-04, when the same
growth was there (that run took 607 s). The streaming and cache benchmarks use an upstream that
keeps nothing.

**Changed after this run: the log is now bounded.** `newUpstream`'s log holds at most 1,000
requests: when it is full, it is emptied and filled again in the same arrays. This changes the
test harness, not the gateway, and `BenchmarkOverhead` itself is unchanged. The fake upstream still
decodes, copies and stores each request as before, so the work and the number of allocations per
request are the same, and the results should stay comparable with both runs in this file. What
goes away is the growth: the process should stay small, so the throughput runs should take far
less than the 8 minutes above, and since they ran with the largest heap, they may also come out
faster or with a narrower range. That was an expectation when written; the 2026-12-22 re-run at
the top of this file confirmed it (112 s in all, 37 MB peak, gateway throughput range 24.2–24.8 µs).

## Gateway overhead (2026-11-04)

How much latency Switchyard adds to a chat completion, measured against a local fake upstream
so provider latency and network jitter are left out.

- Command: `go test -run '^$' -bench . -benchmem -count=10 ./internal/proxy`
- Code: `internal/proxy/bench_test.go` at commit 2c325bc (gateway code as on main at 2232b74)
- Machine: Apple M3, 8 cores, macOS, go1.27.3; load average 1.5 before the run
- Raw output: [benchmarks/2026-11-04-overhead.txt](benchmarks/2026-11-04-overhead.txt)

Each request is a non-streaming `/v1/chat/completions` call with a bearer key, sent over
loopback keep-alive connections. The upstream returns a fixed completion with usage. The gateway
path includes auth, rate-limit and budget checks, the JSON rewrite, the extra local hop, metrics
and logging (to a discarded handler).

### Latency (one request at a time)

| Path | Median per request | Range over 10 runs | Allocations |
| --- | --- | --- | --- |
| Direct to upstream | 34.7 µs | 33.3–35.7 µs | 115 allocs, ~9.5 KB |
| Through the gateway | 78.9 µs | 78.2–79.6 µs | 304 allocs, ~24 KB |
| **Added by the gateway** | **≈ 44 µs** | | +189 allocs, +14.5 KB |

Against real provider calls, which take hundreds of milliseconds or more, this is well under
0.1 % of the request time.

### Throughput (8 goroutines)

Wall time divided by requests: median 11.8 µs direct and 30.4 µs through the gateway. These runs
use every core, and the load average rose to about 10 while they ran, so the later runs are
slower (direct 10.6–28.1 µs, gateway 26.9–41.2 µs). Treat them as a rough ratio (about 2.6×
more CPU per request than a bare proxy hop), not a capacity figure.

## Not measured

- Retries and failover between targets.
- A deployed instance: Cloud Run adds its own front-end and network hops.
- Streaming and the cache at full CPU speed: on 2026-11-29 both ran in Low Power Mode.
- Streams paced like a model's output (the fake upstream sends all its events at once), and long
  streams.
- The cache under concurrent load, for embeddings, or with large responses.
