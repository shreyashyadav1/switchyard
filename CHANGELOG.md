# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- OpenAI-compatible `POST /v1/chat/completions` (streaming and non-streaming),
  `POST /v1/embeddings` and `GET /v1/models`; the same routes under `/openai/v1` for
  Groq-SDK clients.
- Named models mapped to ordered provider targets, with retries (jittered backoff,
  `Retry-After`) and fallback between targets.
- API keys stored as SHA-256 digests, per-key token-bucket rate limits and daily USD budgets.
- Cost accounting from provider `usage`, including streamed responses.
- Per-key exact-match LRU response cache for embeddings and `temperature: 0` chat requests.
- JSON access logs, Prometheus metrics on a private listener, and OpenTelemetry spans that
  continue the caller's W3C trace context.
- Per-target circuit breakers (`breaker.failure_threshold`, `breaker.cooldown`): a target that
  keeps failing is skipped until a probe request succeeds; when every target is open the gateway
  answers `503 all_targets_unavailable` with `Retry-After`. New metrics
  `switchyard_breaker_state` and `switchyard_breaker_skips_total`.
- Distroless container image and a Terraform module for Google Cloud Run.
- Kustomize manifests for Kubernetes: hardened single-replica Deployment, separate API and
  metrics Services, NetworkPolicy, and a CI check with kubeconform.
- Optional Redis limits store (`limits.store: redis`): every replica shares each key's
  rate-limit bucket and daily spend, and both survive gateway restarts and scale-to-zero as long
  as Redis keeps its data (a Redis restart or failover without persistence starts the day over).
  The token bucket, refilled on Redis's own clock, and spend updates run as atomic Lua scripts;
  every Redis call has a deadline (`limits.redis.timeout`, default 100ms, at most 5s) and no
  retries, and a request stops calling Redis after its first failure. `limits.redis.failure_mode`
  (`open` by default, or `closed`) decides whether a request is served or answered
  `503 limits_unavailable` when Redis can't answer; failed spend writes aren't retried, so the
  counter can undercount in either mode. The URL comes from `SWITCHYARD_REDIS_URL` (or
  `limits.redis.url_env`), must name a host, and is logged only with its credentials redacted.
  New metrics `switchyard_limits_store_errors_total`,
  `switchyard_limits_unrecorded_spend_usd_total` and `switchyard_limits_store_duration_seconds`.
  The memory store stays the default; spend is now recorded only for keys with a budget, which
  were the only ones it was read for. Breakers and the cache stay per process.

### Fixed

- A non-streaming upstream response over 64 MiB is answered `502 upstream_response_too_large`
  and counted in the new metric `switchyard_upstream_response_too_large_total`. Until now the
  gateway relayed only the first 64 MiB, with the upstream's success status, and cached the
  truncated body when the request was cacheable.

### Security

- Upstreams get the caller's W3C trace context (`traceparent`, `tracestate`) only when their
  provider sets the new `propagate_trace: true`, meant for self-hosted servers. Until now every
  upstream, hosted providers such as Groq included, received it, together with any W3C `baggage`
  the caller sent. The caller's baggage is now never read or forwarded, to any provider, and the
  propagator `serve` installs no longer handles baggage.
- `golang.org/x/net` v0.59.0 → v0.62.0, the first release that fixes all seven advisories against
  v0.59.0 (GO-2026-6603, GO-2026-6610, GO-2026-6611, GO-2026-6612, GO-2026-6617, GO-2026-6860,
  GO-2026-6866); with it `golang.org/x/sys` v0.49.0 and `golang.org/x/text` v0.43.0. `go.mod`
  now names `toolchain go1.26.11`, so CI builds and tests with Go 1.26.11 instead of 1.26.0.
