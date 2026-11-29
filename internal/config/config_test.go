package config

import (
	"strings"
	"testing"
	"time"
)

const digest = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"

func env(vars map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := vars[k]
		return v, ok
	}
}

func TestParseValidConfig(t *testing.T) {
	cfg, err := Parse([]byte(`
providers:
  groq:
    base_url: https://api.groq.com/openai/v1
    api_key_env: GROQ_API_KEY
  local:
    base_url: http://localhost:8000/v1
    propagate_trace: true
models:
  - name: fast
    targets:
      - provider: groq
        model: openai/gpt-oss-120b
        price: {input: 0.15, output: 0.60}
      - provider: local
        model: qwen
keys:
  - name: opspilot
    sha256: `+digest+`
    requests_per_minute: 60
    daily_budget_usd: 1.5
cache:
  enabled: true
retry:
  base_delay: 100ms
`), env(map[string]string{"GROQ_API_KEY": "gsk_test"}))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Providers["groq"].APIKey; got != "gsk_test" {
		t.Errorf("groq key = %q", got)
	}
	if cfg.Providers["local"].APIKey != "" {
		t.Error("provider without api_key_env should have no key")
	}
	if cfg.Providers["groq"].PropagateTrace || !cfg.Providers["local"].PropagateTrace {
		t.Errorf("propagate_trace: groq %v, local %v; want it off unless set",
			cfg.Providers["groq"].PropagateTrace, cfg.Providers["local"].PropagateTrace)
	}
	if cfg.Listen != ":8080" || cfg.Retry.MaxAttempts != 2 || cfg.Retry.BaseDelay != 100*time.Millisecond {
		t.Errorf("defaults not applied: %+v", cfg)
	}
	if cfg.Cache.TTL != 10*time.Minute || cfg.Cache.MaxEntries != 1000 {
		t.Errorf("cache defaults not applied: %+v", cfg.Cache)
	}
	if cfg.Breaker.Disabled || cfg.Breaker.FailureThreshold != 5 || cfg.Breaker.Cooldown != 30*time.Second {
		t.Errorf("breaker defaults not applied: %+v", cfg.Breaker)
	}
	if got := cfg.Models[0].Targets[0].Label(); got != "groq/openai/gpt-oss-120b" {
		t.Errorf("label = %q", got)
	}
}

func TestParseRejectsBadConfig(t *testing.T) {
	cases := map[string]struct {
		yaml string
		want string
	}{
		"unknown field": {`
providers: {p: {base_url: "http://x"}}
models: [{name: m, targets: [{provider: p, model: x}]}]
allow_anonymous: true
retires: {}
`, "field retires not found"},
		"no keys": {`
providers: {p: {base_url: "http://x"}}
models: [{name: m, targets: [{provider: p, model: x}]}]
`, "no keys configured"},
		"unknown provider": {`
providers: {p: {base_url: "http://x"}}
models: [{name: m, targets: [{provider: q, model: x}]}]
allow_anonymous: true
`, `unknown provider "q"`},
		"bad url": {`
providers: {p: {base_url: "ftp://x"}}
models: [{name: m, targets: [{provider: p, model: x}]}]
allow_anonymous: true
`, "base_url must be"},
		"duplicate model": {`
providers: {p: {base_url: "http://x"}}
models:
  - {name: m, targets: [{provider: p, model: x}]}
  - {name: m, targets: [{provider: p, model: y}]}
allow_anonymous: true
`, "defined twice"},
		"bad digest": {`
providers: {p: {base_url: "http://x"}}
models: [{name: m, targets: [{provider: p, model: x}]}]
keys: [{name: k, sha256: abc}]
`, "64 hex characters"},
		"missing env": {`
providers: {p: {base_url: "http://x", api_key_env: NOPE}}
models: [{name: m, targets: [{provider: p, model: x}]}]
allow_anonymous: true
`, "NOPE is not set"},
		"negative breaker threshold": {`
providers: {p: {base_url: "http://x"}}
models: [{name: m, targets: [{provider: p, model: x}]}]
allow_anonymous: true
breaker: {failure_threshold: -1}
`, "failure_threshold must be at least 1"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.yaml), env(nil))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
		})
	}
}

const minimal = `
providers: {p: {base_url: "http://x"}}
models: [{name: m, targets: [{provider: p, model: x}]}]
allow_anonymous: true
`

func TestParseLimits(t *testing.T) {
	cfg, err := Parse([]byte(minimal), env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Limits.Store != StoreMemory || cfg.Limits.Redis != nil {
		t.Errorf("the default store should be memory: %+v", cfg.Limits)
	}

	url := "rediss://gateway:s3cret@cache.example.com:6380/2"
	cfg, err = Parse([]byte(minimal+"limits: {store: redis}"), env(map[string]string{"SWITCHYARD_REDIS_URL": url}))
	if err != nil {
		t.Fatal(err)
	}
	want := Redis{URLEnv: "SWITCHYARD_REDIS_URL", KeyPrefix: "switchyard:", Timeout: 100 * time.Millisecond,
		FailureMode: FailOpen, URL: url}
	if r := cfg.Limits.Redis; r == nil || *r != want {
		t.Errorf("redis defaults = %+v, want %+v", r, want)
	}

	cfg, err = Parse([]byte(minimal+`
limits:
  store: redis
  redis: {url_env: CACHE_URL, key_prefix: "gw-eu:", timeout: 25ms, failure_mode: closed}
`), env(map[string]string{"CACHE_URL": "redis://localhost:6379"}))
	if err != nil {
		t.Fatal(err)
	}
	want = Redis{URLEnv: "CACHE_URL", KeyPrefix: "gw-eu:", Timeout: 25 * time.Millisecond,
		FailureMode: FailClosed, URL: "redis://localhost:6379"}
	if r := cfg.Limits.Redis; *r != want {
		t.Errorf("redis = %+v, want %+v", r, want)
	}

	// A trailing newline (echo, a secret file) is trimmed; a unix socket
	// needs only a path.
	for raw, want := range map[string]string{
		"rediss://u:p@cache.internal:6380/1\n": "rediss://u:p@cache.internal:6380/1",
		"  redis://cache.internal \t":          "redis://cache.internal",
		"unix:///run/redis/redis.sock":         "unix:///run/redis/redis.sock",
		"unix://u:p@/run/redis.sock?db=2":      "unix://u:p@/run/redis.sock?db=2",
	} {
		cfg, err := Parse([]byte(minimal+"limits: {store: redis}"), env(map[string]string{"SWITCHYARD_REDIS_URL": raw}))
		if err != nil {
			t.Errorf("%q: %v", raw, err)
			continue
		}
		if got := cfg.Limits.Redis.URL; got != want {
			t.Errorf("%q: URL = %q, want %q", raw, got, want)
		}
	}
}

func TestParseRejectsBadLimits(t *testing.T) {
	const password = "s3cret-pw"
	withURL := func(u string) map[string]string { return map[string]string{"SWITCHYARD_REDIS_URL": u} }
	cases := map[string]struct {
		limits string
		env    map[string]string
		want   string
	}{
		"unknown store": {"limits: {store: memcached}", nil, "limits.store must be memory or redis"},
		"url not set":   {"limits: {store: redis}", nil, "SWITCHYARD_REDIS_URL is not set"},
		"url empty":     {"limits: {store: redis}", withURL(""), "SWITCHYARD_REDIS_URL is not set"},
		"redis settings without the redis store": {"limits: {redis: {timeout: 1s}}", nil,
			"limits.redis is set but limits.store is not redis"},
		"failure mode": {"limits: {store: redis, redis: {failure_mode: maybe}}", withURL("redis://h"),
			`failure_mode must be open or closed, not "maybe"`},
		"negative timeout": {"limits: {store: redis, redis: {timeout: -1s}}", withURL("redis://h"),
			"limits.redis.timeout must be between 0 (the default, 100ms) and 5s"},
		"timeout too long": {"limits: {store: redis, redis: {timeout: 6s}}", withURL("redis://h"),
			"limits.redis.timeout must be between"},
		// go-redis would connect to localhost for each of these.
		"opaque url": {"limits: {store: redis}", withURL("redis:u:" + password + "@myredis.internal:6379"),
			"the URL has no host"},
		"no host":                {"limits: {store: redis}", withURL("redis://"), "the URL has no host"},
		"no host, database only": {"limits: {store: redis}", withURL("redis:///3"), "the URL has no host"},
		"port only":              {"limits: {store: redis}", withURL("rediss://:" + password + "@:6380"), "the URL has no host"},
		"unix without a path": {"limits: {store: redis}", withURL("unix://u:" + password + "@"),
			"the URL has no socket path"},
		"space inside": {"limits: {store: redis}", withURL("redis://u:" + password + "@my host:6379"),
			"not a valid URL"},
		"scheme": {"limits: {store: redis}", withURL("https://u:" + password + "@h"),
			"scheme must be redis, rediss or unix"},
		"unparsable url": {"limits: {store: redis}", withURL("redis://u:" + password + "@h:port"),
			"SWITCHYARD_REDIS_URL: not a valid URL"},
		"bad database": {"limits: {store: redis}", withURL("redis://u:" + password + "@h:6379/x"),
			"not a valid Redis URL"},
		// An unencoded "/" in a password splits it into host and path.
		"unencoded password": {"limits: {store: redis}", withURL("redis://u:12/" + password + "@h"),
			"not a valid"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(minimal+tc.limits), env(tc.env))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want it to contain %q", err, tc.want)
			}
			if strings.Contains(err.Error(), password) {
				t.Errorf("the error leaks the password: %v", err)
			}
		})
	}
}
