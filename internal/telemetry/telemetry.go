// Package telemetry sets up Prometheus metrics and OpenTelemetry tracing.
package telemetry

import (
	"context"
	"os"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Metrics are the gateway's Prometheus series.
type Metrics struct {
	Registry *prometheus.Registry

	// Requests counts client requests by model name, status code and cache
	// result (hit, miss or bypass).
	Requests *prometheus.CounterVec
	// Attempts counts upstream calls by target and outcome.
	Attempts *prometheus.CounterVec
	Tokens   *prometheus.CounterVec
	CostUSD  *prometheus.CounterVec
	Duration *prometheus.HistogramVec
	// ResponseTooLarge counts non-streaming responses, by target, that were
	// refused because they were larger than the gateway buffers.
	ResponseTooLarge *prometheus.CounterVec
	// BreakerState is each target's circuit breaker: 0 closed, 1 open, 2 half-open.
	BreakerState *prometheus.GaugeVec
	// BreakerSkips counts requests that skipped a target because its breaker was open.
	BreakerSkips *prometheus.CounterVec
	// LimitsErrors counts limits store checks and writes that failed, or were
	// skipped after an earlier failure in the same request, by operation
	// (rate_limit, budget_check, budget_record) and result: allowed
	// (failure_mode open), rejected (closed), not_recorded or unknown (spend).
	LimitsErrors *prometheus.CounterVec
	// LimitsUnrecordedUSD is spend that couldn't be added to a key's counter,
	// by key and outcome: not_recorded (certainly missing) or unknown (Redis
	// may have added it before the reply was lost).
	LimitsUnrecordedUSD *prometheus.CounterVec
	// LimitsDuration is how long limits store calls take, by operation.
	LimitsDuration *prometheus.HistogramVec
}

// NewMetrics registers the gateway's series on a fresh registry.
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := &Metrics{
		Registry: reg,
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_requests_total",
			Help: "Client requests by model name, HTTP status and cache result.",
		}, []string{"model", "status", "cache"}),
		Attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_upstream_attempts_total",
			Help: "Upstream calls by target and outcome.",
		}, []string{"target", "outcome"}),
		Tokens: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_tokens_total",
			Help: "Tokens reported by upstreams, by target and direction.",
		}, []string{"target", "direction"}),
		CostUSD: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_cost_usd_total",
			Help: "Estimated spend in US dollars by client key and target.",
		}, []string{"key", "target"}),
		Duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "switchyard_request_duration_seconds",
			Help:    "Client request duration, including retries, fallbacks and streaming.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120},
		}, []string{"model", "stream"}),
		ResponseTooLarge: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_upstream_response_too_large_total",
			Help: "Non-streaming upstream responses refused with 502 because they were over 64 MiB, by target.",
		}, []string{"target"}),
		BreakerState: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "switchyard_breaker_state",
			Help: "Circuit breaker state by target: 0 closed, 1 open, 2 half-open.",
		}, []string{"target"}),
		BreakerSkips: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_breaker_skips_total",
			Help: "Requests that skipped a target because its circuit breaker was open.",
		}, []string{"target"}),
		LimitsErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_limits_store_errors_total",
			Help: "Rate-limit and budget store calls that failed or were skipped after a failure, by operation and what the gateway did instead.",
		}, []string{"operation", "result"}),
		LimitsUnrecordedUSD: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "switchyard_limits_unrecorded_spend_usd_total",
			Help: "Spend in US dollars that could not be added to a key's daily counter, by key and outcome (not_recorded or unknown).",
		}, []string{"key", "outcome"}),
		LimitsDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "switchyard_limits_store_duration_seconds",
			Help:    "Rate-limit and budget store call duration by operation.",
			Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		}, []string{"operation"}),
	}
	reg.MustRegister(m.Requests, m.Attempts, m.Tokens, m.CostUSD, m.Duration, m.BreakerState, m.BreakerSkips,
		m.LimitsErrors, m.LimitsUnrecordedUSD, m.LimitsDuration, m.ResponseTooLarge)
	return m
}

// SetupTracing installs the W3C trace-context propagator and, when
// OTEL_EXPORTER_OTLP_ENDPOINT or OTEL_EXPORTER_OTLP_TRACES_ENDPOINT is set,
// an OTLP/HTTP exporter. The returned function flushes and stops it.
//
// The propagator leaves W3C baggage out: a caller's baggage can hold
// arbitrary data and must not travel further. The gateway's own handler
// doesn't use the global propagator (see proxy.traceContext); this one is
// for any library that does.
func SetupTracing(ctx context.Context, version string) (func(context.Context) error, error) {
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" && os.Getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") == "" {
		return func(context.Context) error { return nil }, nil
	}
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(
		attribute.String("service.name", serviceName()),
		attribute.String("service.version", version),
	))
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res))
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

func serviceName() string {
	if n := os.Getenv("OTEL_SERVICE_NAME"); n != "" {
		return n
	}
	return "switchyard"
}
