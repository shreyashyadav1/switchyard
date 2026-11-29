// Package config loads and validates the gateway's YAML configuration.
package config

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"gopkg.in/yaml.v3"
)

// Config is the whole gateway configuration.
type Config struct {
	Listen string `yaml:"listen"`
	// AllowAnonymous lets requests without an API key through. It must be set
	// explicitly when no keys are configured, so a missing keys section never
	// silently opens the gateway.
	AllowAnonymous bool                `yaml:"allow_anonymous"`
	Providers      map[string]Provider `yaml:"providers"`
	Models         []Model             `yaml:"models"`
	Keys           []Key               `yaml:"keys"`
	Cache          Cache               `yaml:"cache"`
	Retry          Retry               `yaml:"retry"`
	Breaker        Breaker             `yaml:"breaker"`
	Limits         Limits              `yaml:"limits"`
	// UpstreamTimeout bounds the wait for an upstream's response headers.
	UpstreamTimeout time.Duration `yaml:"upstream_timeout"`
	// RequestTimeout bounds a whole client request, including retries,
	// fallbacks and the streamed body.
	RequestTimeout time.Duration `yaml:"request_timeout"`
	MaxBodyBytes   int64         `yaml:"max_body_bytes"`
}

// Provider is an OpenAI-compatible upstream API.
type Provider struct {
	BaseURL string `yaml:"base_url"`
	// APIKeyEnv names the environment variable holding the provider's key.
	// Leave it empty for upstreams without auth, such as a local vLLM server.
	APIKeyEnv string            `yaml:"api_key_env"`
	Headers   map[string]string `yaml:"headers"`
	// PropagateTrace sends the W3C trace context (traceparent and
	// tracestate) with every request to this provider, so a self-hosted
	// upstream's spans join the caller's trace. It is off by default so trace
	// ids don't reach hosted providers. The caller's baggage is never sent.
	PropagateTrace bool `yaml:"propagate_trace"`

	APIKey string `yaml:"-"`
}

// Model is a name clients send in the "model" field, served by an ordered
// list of targets. Later targets are fallbacks for earlier ones.
type Model struct {
	Name    string   `yaml:"name"`
	Targets []Target `yaml:"targets"`
}

// Target is one provider/model pair behind a model name.
type Target struct {
	Provider string `yaml:"provider"`
	Model    string `yaml:"model"`
	Price    Price  `yaml:"price"`
}

// Label identifies the target in logs, metrics and response headers.
func (t Target) Label() string { return t.Provider + "/" + t.Model }

// Price is in US dollars per million tokens.
type Price struct {
	Input  float64 `yaml:"input"`
	Output float64 `yaml:"output"`
}

// Key is a client API key. Only the SHA-256 digest of the token is stored.
type Key struct {
	Name              string  `yaml:"name"`
	SHA256            string  `yaml:"sha256"`
	RequestsPerMinute int     `yaml:"requests_per_minute"`
	DailyBudgetUSD    float64 `yaml:"daily_budget_usd"`
}

// Cache configures the exact-match response cache.
type Cache struct {
	Enabled    bool          `yaml:"enabled"`
	TTL        time.Duration `yaml:"ttl"`
	MaxEntries int           `yaml:"max_entries"`
}

// Retry configures retries against a single target before falling back.
type Retry struct {
	MaxAttempts int           `yaml:"max_attempts"`
	BaseDelay   time.Duration `yaml:"base_delay"`
	MaxDelay    time.Duration `yaml:"max_delay"`
}

// Breaker configures the per-target circuit breakers. A target whose calls
// fail FailureThreshold times in a row (after their retries) is skipped for
// Cooldown, then one probe request decides whether it is back.
type Breaker struct {
	Disabled         bool          `yaml:"disabled"`
	FailureThreshold int           `yaml:"failure_threshold"`
	Cooldown         time.Duration `yaml:"cooldown"`
}

// Limit stores.
const (
	StoreMemory = "memory"
	StoreRedis  = "redis"
)

// Failure modes for the Redis store.
const (
	FailOpen   = "open"
	FailClosed = "closed"
)

// DefaultRedisURLEnv is the environment variable read for the Redis URL when
// limits.redis.url_env is not set.
const DefaultRedisURLEnv = "SWITCHYARD_REDIS_URL"

// MaxRedisTimeout bounds limits.redis.timeout: the timeout is there so that
// a slow Redis can't hold requests up.
const MaxRedisTimeout = 5 * time.Second

// Limits says where per-key rate-limit and daily-budget state lives.
type Limits struct {
	// Store is "memory" (the default), which keeps the state in each process,
	// or "redis", which shares it between every replica.
	Store string `yaml:"store"`
	// Redis is used only when Store is "redis".
	Redis *Redis `yaml:"redis"`
}

// Redis configures the shared limits store.
type Redis struct {
	// URLEnv names the environment variable that holds the redis://,
	// rediss:// or unix:// URL, so a password never sits in the config file.
	URLEnv string `yaml:"url_env"`
	// KeyPrefix starts every key the gateway writes, so several gateways (or
	// other applications) can share one Redis database.
	KeyPrefix string `yaml:"key_prefix"`
	// Timeout bounds each Redis call, including connecting and waiting for a
	// pooled connection. 0 means the default, 100ms, as with the other
	// durations; at most MaxRedisTimeout.
	Timeout time.Duration `yaml:"timeout"`
	// FailureMode decides what happens to a request when Redis doesn't answer
	// within Timeout: "open" serves it without the check that failed, "closed"
	// rejects it with 503.
	FailureMode string `yaml:"failure_mode"`

	// URL is read from URLEnv. It may hold a password: never log it as is.
	URL string `yaml:"-"`
}

// Load reads, defaults and validates the file at path, and resolves provider
// keys from the environment.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(data, os.LookupEnv)
}

// Parse is Load without the file read; lookupEnv resolves provider keys.
func Parse(data []byte, lookupEnv func(string) (string, bool)) (*Config, error) {
	var c Config
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	c.applyDefaults()
	if err := c.validate(); err != nil {
		return nil, err
	}
	for name, p := range c.Providers {
		if p.APIKeyEnv == "" {
			continue
		}
		key, ok := lookupEnv(p.APIKeyEnv)
		if !ok || key == "" {
			return nil, fmt.Errorf("provider %q: environment variable %s is not set", name, p.APIKeyEnv)
		}
		p.APIKey = key
		c.Providers[name] = p
	}
	if r := c.Limits.Redis; c.Limits.Store == StoreRedis {
		raw, ok := lookupEnv(r.URLEnv)
		// A secret written with echo or read from a file often ends in a
		// newline; no valid URL starts or ends with white space.
		raw = strings.TrimSpace(raw)
		if !ok || raw == "" {
			return nil, fmt.Errorf("limits.redis: environment variable %s is not set", r.URLEnv)
		}
		if err := checkRedisURL(raw); err != nil {
			return nil, fmt.Errorf("limits.redis: %s: %w", r.URLEnv, err)
		}
		r.URL = raw
	}
	return &c, nil
}

// checkRedisURL reports whether go-redis can use raw. Its errors never quote
// the URL, which may hold a password: url.Parse's errors repeat the whole
// string, and go-redis's can repeat part of a password that wasn't
// percent-encoded.
func checkRedisURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("not a valid URL; percent-encode special characters in the password")
	}
	switch u.Scheme {
	case "redis", "rediss":
		// go-redis would quietly use localhost for a URL without a host,
		// such as redis:host:6379 or redis:///0.
		if u.Opaque != "" || u.Hostname() == "" {
			return errors.New("the URL has no host; write it as redis://host:6379/0 or rediss://host:6380/0")
		}
	case "unix":
		if u.Opaque != "" || u.Path == "" {
			return errors.New("the URL has no socket path; write it as unix:///path/to/redis.sock")
		}
	default:
		return errors.New("the URL scheme must be redis, rediss or unix")
	}
	if _, err := redis.ParseURL(raw); err != nil {
		return errors.New("not a valid Redis URL (redis://user:password@host:port/db); percent-encode special characters in the password")
	}
	return nil
}

func (c *Config) applyDefaults() {
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.Retry.MaxAttempts == 0 {
		c.Retry.MaxAttempts = 2
	}
	if c.Retry.BaseDelay == 0 {
		c.Retry.BaseDelay = 250 * time.Millisecond
	}
	if c.Retry.MaxDelay == 0 {
		c.Retry.MaxDelay = 4 * time.Second
	}
	if c.Breaker.FailureThreshold == 0 {
		c.Breaker.FailureThreshold = 5
	}
	if c.Breaker.Cooldown == 0 {
		c.Breaker.Cooldown = 30 * time.Second
	}
	if c.UpstreamTimeout == 0 {
		c.UpstreamTimeout = 30 * time.Second
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 5 * time.Minute
	}
	if c.MaxBodyBytes == 0 {
		c.MaxBodyBytes = 4 << 20
	}
	if c.Limits.Store == "" {
		c.Limits.Store = StoreMemory
	}
	if c.Limits.Store == StoreRedis {
		if c.Limits.Redis == nil {
			c.Limits.Redis = &Redis{}
		}
		r := c.Limits.Redis
		if r.URLEnv == "" {
			r.URLEnv = DefaultRedisURLEnv
		}
		if r.KeyPrefix == "" {
			r.KeyPrefix = "switchyard:"
		}
		if r.Timeout == 0 {
			r.Timeout = 100 * time.Millisecond
		}
		if r.FailureMode == "" {
			r.FailureMode = FailOpen
		}
	}
	if c.Cache.Enabled {
		if c.Cache.TTL == 0 {
			c.Cache.TTL = 10 * time.Minute
		}
		if c.Cache.MaxEntries == 0 {
			c.Cache.MaxEntries = 1000
		}
	}
}

func (c *Config) validate() error {
	var errs []error
	if len(c.Providers) == 0 {
		errs = append(errs, errors.New("at least one provider is required"))
	}
	for name, p := range c.Providers {
		u, err := url.Parse(p.BaseURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			errs = append(errs, fmt.Errorf("provider %q: base_url must be an http(s) URL", name))
		}
	}
	if len(c.Models) == 0 {
		errs = append(errs, errors.New("at least one model is required"))
	}
	seenModels := map[string]bool{}
	for i, m := range c.Models {
		if m.Name == "" {
			errs = append(errs, fmt.Errorf("models[%d]: name is required", i))
		}
		if seenModels[m.Name] {
			errs = append(errs, fmt.Errorf("model %q is defined twice", m.Name))
		}
		seenModels[m.Name] = true
		if len(m.Targets) == 0 {
			errs = append(errs, fmt.Errorf("model %q: at least one target is required", m.Name))
		}
		for j, t := range m.Targets {
			if _, ok := c.Providers[t.Provider]; !ok {
				errs = append(errs, fmt.Errorf("model %q target %d: unknown provider %q", m.Name, j, t.Provider))
			}
			if t.Model == "" {
				errs = append(errs, fmt.Errorf("model %q target %d: model is required", m.Name, j))
			}
			if t.Price.Input < 0 || t.Price.Output < 0 {
				errs = append(errs, fmt.Errorf("model %q target %d: prices cannot be negative", m.Name, j))
			}
		}
	}
	if len(c.Keys) == 0 && !c.AllowAnonymous {
		errs = append(errs, errors.New("no keys configured: add keys or set allow_anonymous: true"))
	}
	seenKeys := map[string]bool{}
	for i, k := range c.Keys {
		if k.Name == "" {
			errs = append(errs, fmt.Errorf("keys[%d]: name is required", i))
		}
		if seenKeys[k.Name] {
			errs = append(errs, fmt.Errorf("key %q is defined twice", k.Name))
		}
		seenKeys[k.Name] = true
		if b, err := hex.DecodeString(k.SHA256); err != nil || len(b) != 32 {
			errs = append(errs, fmt.Errorf("key %q: sha256 must be 64 hex characters", k.Name))
		}
		if k.RequestsPerMinute < 0 || k.DailyBudgetUSD < 0 {
			errs = append(errs, fmt.Errorf("key %q: limits cannot be negative", k.Name))
		}
	}
	if c.Retry.MaxAttempts < 1 {
		errs = append(errs, errors.New("retry.max_attempts must be at least 1"))
	}
	if c.Breaker.FailureThreshold < 1 {
		errs = append(errs, errors.New("breaker.failure_threshold must be at least 1"))
	}
	if c.Breaker.Cooldown < 0 {
		errs = append(errs, errors.New("breaker.cooldown cannot be negative"))
	}
	if c.Cache.Enabled && c.Cache.MaxEntries < 0 {
		errs = append(errs, errors.New("cache.max_entries cannot be negative"))
	}
	switch c.Limits.Store {
	case StoreMemory:
		if c.Limits.Redis != nil {
			// Settings that would be silently ignored make it look as if
			// replicas share limits when they don't.
			errs = append(errs, errors.New("limits.redis is set but limits.store is not redis"))
		}
	case StoreRedis:
		r := c.Limits.Redis
		if r.Timeout < 0 || r.Timeout > MaxRedisTimeout {
			errs = append(errs, fmt.Errorf("limits.redis.timeout must be between 0 (the default, 100ms) and %v", MaxRedisTimeout))
		}
		if r.FailureMode != FailOpen && r.FailureMode != FailClosed {
			errs = append(errs, fmt.Errorf("limits.redis.failure_mode must be open or closed, not %q", r.FailureMode))
		}
	default:
		errs = append(errs, fmt.Errorf("limits.store must be memory or redis, not %q", c.Limits.Store))
	}
	return errors.Join(errs...)
}
