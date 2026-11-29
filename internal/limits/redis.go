package limits

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// allowScript is the token bucket of package ratelimit, run inside Redis so
// that reading a bucket, refilling it and taking a token is one atomic step
// for every replica. The bucket is a hash: t is the token count and ts the
// time of the last refill in microseconds, from the caller's clock (ARGV[2]).
// ts never moves backwards, so a replica whose clock lags a little can delay
// a refill but never add tokens. Tokens are capped at the caller's capacity
// on every call, so a lowered limit applies at once. A missing key is a full
// bucket, so the key may expire once the bucket would have refilled.
//
// KEYS[1] bucket; ARGV[1] capacity (requests per minute); ARGV[2] now in µs.
// Returns {1, 0} when a token was taken, or {0, µs until the next token}.
var allowScript = redis.NewScript(`
local capacity = tonumber(ARGV[1])
local now = tonumber(ARGV[2])
local state = redis.call('HMGET', KEYS[1], 't', 'ts')
local tokens = tonumber(state[1])
local last = tonumber(state[2])
if tokens == nil or last == nil then
  tokens = capacity
  last = now
end
if now > last then
  tokens = tokens + (now - last) * capacity / 60000000
  last = now
end
-- Also caps a bucket left over from a higher limit.
tokens = math.min(capacity, tokens)
local allowed = 0
local wait = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  wait = math.ceil((1 - tokens) * 60000000 / capacity)
end
redis.call('HSET', KEYS[1], 't', tokens, 'ts', last)
redis.call('PEXPIRE', KEYS[1], math.max(0, math.ceil((capacity - tokens) * 60000 / capacity)) + 1000)
return {allowed, wait}
`)

// addScript adds to one day's spend counter and makes sure it expires: an
// INCRBYFLOAT and a PEXPIRE that no other client can come between.
//
// KEYS[1] counter; ARGV[1] US dollars; ARGV[2] time to live in ms.
var addScript = redis.NewScript(`
local spent = redis.call('INCRBYFLOAT', KEYS[1], ARGV[1])
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return spent
`)

// spendGrace keeps a day's spend counter for this long after the day ends,
// so a replica whose clock runs a little behind still finds it.
const spendGrace = time.Hour

// RedisOptions configures a Redis store.
type RedisOptions struct {
	// URL is a redis://, rediss:// or unix:// URL and may hold a password.
	URL string
	// KeyPrefix starts every key the store writes.
	KeyPrefix string
	// Timeout bounds each call, connecting included.
	Timeout time.Duration
	// Now is the clock for token refills and the UTC day (time.Now when nil).
	Now func() time.Time
}

// Redis is a Store shared by every gateway replica that points at the same
// Redis database and key prefix. Each operation is a single command or Lua
// script, so concurrent replicas can't lose each other's updates.
type Redis struct {
	client   *redis.Client
	prefix   string
	timeout  time.Duration
	now      func() time.Time
	password string
}

// NewRedis returns a Redis store. It doesn't connect: connections are opened
// by the first calls, and Ping checks the server.
func NewRedis(o RedisOptions) (*Redis, error) {
	opts, err := redis.ParseURL(o.URL)
	if err != nil {
		// Don't wrap err: it can quote the URL, password included.
		return nil, errors.New("limits: not a valid Redis URL")
	}
	if o.Timeout <= 0 {
		return nil, errors.New("limits: the Redis timeout must be positive")
	}
	// Every wait is bounded by Timeout, whatever the URL's query says.
	opts.DialTimeout = o.Timeout
	opts.ReadTimeout = o.Timeout
	opts.WriteTimeout = o.Timeout
	opts.PoolTimeout = o.Timeout
	opts.ContextTimeoutEnabled = true
	// No retries: one more attempt would double the worst-case wait, and the
	// gateway already has a policy (fail open or closed) for a failed call.
	opts.MaxRetries = -1
	opts.DialerRetries = 1
	// RESP2 and no CLIENT SETINFO or maintenance notifications on connect:
	// nothing here needs them, and they cost round trips on every new
	// connection.
	opts.Protocol = 2
	opts.DisableIdentity = true
	opts.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}

	now := o.Now
	if now == nil {
		now = time.Now
	}
	return &Redis{
		client:   redis.NewClient(opts),
		prefix:   o.KeyPrefix,
		timeout:  o.Timeout,
		now:      now,
		password: opts.Password,
	}, nil
}

// Allow implements Store.
func (s *Redis) Allow(ctx context.Context, key string, rpm int) (bool, time.Duration, error) {
	if rpm <= 0 {
		return true, 0, nil
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	res, err := allowScript.Run(ctx, s.client, []string{s.bucketKey(key)},
		rpm, s.now().UnixMicro()).Int64Slice()
	if err != nil {
		return false, 0, s.wrap("rate limit", err)
	}
	if len(res) != 2 {
		return false, 0, fmt.Errorf("redis rate limit: unexpected reply %v", res)
	}
	if res[0] == 1 {
		return true, 0, nil
	}
	return false, time.Duration(res[1]) * time.Microsecond, nil
}

// Spent implements Store.
func (s *Redis) Spent(ctx context.Context, key string) (float64, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	day, _ := s.day()
	spent, err := s.client.Get(ctx, s.spendKey(day, key)).Float64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	if err != nil {
		return 0, s.wrap("budget check", err)
	}
	return spent, nil
}

// Add implements Store.
func (s *Redis) Add(ctx context.Context, key string, usd float64) error {
	if usd <= 0 || math.IsNaN(usd) || math.IsInf(usd, 0) {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	day, ttl := s.day()
	err := addScript.Run(ctx, s.client, []string{s.spendKey(day, key)},
		strconv.FormatFloat(usd, 'f', -1, 64), ttl.Milliseconds()).Err()
	if err != nil {
		return s.wrap("budget record", err)
	}
	return nil
}

// Ping implements Store.
func (s *Redis) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	if err := s.client.Ping(ctx).Err(); err != nil {
		return s.wrap("ping", err)
	}
	return nil
}

// Close implements Store.
func (s *Redis) Close() error { return s.client.Close() }

// day returns today's date in UTC, the boundary the in-memory ledger uses,
// and how long its counter should live: until the day ends plus spendGrace.
func (s *Redis) day() (string, time.Duration) {
	now := s.now().UTC()
	midnight := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, time.UTC)
	return now.Format(time.DateOnly), midnight.Sub(now) + spendGrace
}

func (s *Redis) bucketKey(key string) string { return s.prefix + "ratelimit:" + key }

func (s *Redis) spendKey(day, key string) string { return s.prefix + "spend:" + day + ":" + key }

// wrap names the failed operation. go-redis errors carry addresses, not
// credentials, but the password is masked anyway in case one ever does.
func (s *Redis) wrap(op string, err error) error {
	wrapped := fmt.Errorf("redis %s: %w", op, err)
	if msg := wrapped.Error(); s.password != "" && strings.Contains(msg, s.password) {
		return &maskedError{msg: strings.ReplaceAll(msg, s.password, "xxxxx"), err: wrapped}
	}
	return wrapped
}

// maskedError has a message with the password masked; errors.Is and
// errors.As still see the original error.
type maskedError struct {
	msg string
	err error
}

func (e *maskedError) Error() string { return e.msg }
func (e *maskedError) Unwrap() error { return e.err }
