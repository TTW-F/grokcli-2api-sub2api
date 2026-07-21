package redis

import (
	"context"
	"math"
	"strconv"
	"strings"
	"time"
)

const (
	InflightTTLSeconds = 90
	SoftUsedTTLSeconds = 45
	runtimeQualityTTL  = time.Hour
	runtimeEWMAAlpha   = 0.2
)

type RuntimeQuality struct {
	ErrorEWMA float64
	TTFTEWMA  float64
	Samples   int64
	UpdatedAt time.Time
}

func (c *Client) RRNext(ctx context.Context) (int64, error) {
	return c.Incr(ctx, c.key("rr", "index"))
}

func (c *Client) MarkInflight(ctx context.Context, accountID string, ttlSeconds int) (int64, error) {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return 0, nil
	}
	if ttlSeconds <= 0 {
		ttlSeconds = InflightTTLSeconds
	}
	key := c.key("inflight", accountID)
	// Single RTT: INCR + EXPIRE on one pooled connection.
	results, err := c.pipeline(ctx, [][]string{
		{"INCR", key},
		{"EXPIRE", key, strconv.Itoa(ttlSeconds)},
	})
	if err != nil {
		// Fallback to sequential path if pipeline unavailable.
		value, ierr := c.Incr(ctx, key)
		if ierr != nil {
			return 0, ierr
		}
		_ = c.Expire(ctx, key, ttlSeconds)
		return value, nil
	}
	if len(results) == 0 {
		return 0, nil
	}
	switch v := results[0].(type) {
	case int64:
		return v, nil
	case string:
		n, _ := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		return n, nil
	default:
		return 0, nil
	}
}

// MarkPoolPick records inflight and soft-used state atomically in one Redis RTT.
func (c *Client) MarkPoolPick(ctx context.Context, accountID string, inflightTTL, softUsedTTL int, now time.Time) (int64, error) {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return 0, nil
	}
	if inflightTTL <= 0 {
		inflightTTL = InflightTTLSeconds
	}
	if softUsedTTL <= 0 {
		softUsedTTL = SoftUsedTTLSeconds
	}
	if now.IsZero() {
		now = time.Now()
	}
	script := `
local n = redis.call('incr', KEYS[1])
redis.call('expire', KEYS[1], ARGV[1])
redis.call('set', KEYS[2], ARGV[3], 'EX', ARGV[2])
return n`
	raw, err := c.command(ctx, "EVAL", script, "2",
		c.key("inflight", accountID), c.key("soft_used", accountID),
		strconv.Itoa(inflightTTL), strconv.Itoa(softUsedTTL),
		strconv.FormatFloat(float64(now.UnixNano())/1e9, 'f', 6, 64),
	)
	if err != nil {
		value, markErr := c.MarkInflight(ctx, accountID, inflightTTL)
		if markErr != nil {
			return 0, markErr
		}
		_, _ = c.MarkSoftUsed(ctx, accountID, softUsedTTL, now)
		return value, nil
	}
	return strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
}

func (c *Client) ReleaseInflight(ctx context.Context, accountID string) error {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return nil
	}
	key := c.key("inflight", accountID)
	script := `
local n = tonumber(redis.call('get', KEYS[1]) or '0')
if n <= 1 then
  redis.call('del', KEYS[1])
  return 0
end
n = redis.call('decr', KEYS[1])
redis.call('expire', KEYS[1], ARGV[1])
return n`
	_, err := c.command(ctx, "EVAL", script, "1", key, strconv.Itoa(InflightTTLSeconds))
	if err == nil {
		return nil
	}
	// Best-effort compatibility fallback for Redis variants without EVAL.
	n, getErr := c.GetInflight(ctx, accountID)
	if getErr != nil || n <= 1 {
		return c.Del(ctx, key)
	}
	_, decrErr := c.Decr(ctx, key)
	if decrErr != nil {
		return decrErr
	}
	return c.Expire(ctx, key, InflightTTLSeconds)
}

func (c *Client) GetInflight(ctx context.Context, accountID string) (int64, error) {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return 0, nil
	}
	value, err := c.Get(ctx, c.key("inflight", accountID))
	if err != nil || strings.TrimSpace(value) == "" {
		return 0, err
	}
	n, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil || n < 0 {
		return 0, nil
	}
	return n, nil
}

func (c *Client) MarkSoftUsed(ctx context.Context, accountID string, ttlSeconds int, now time.Time) (float64, error) {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return 0, nil
	}
	if ttlSeconds <= 0 {
		ttlSeconds = SoftUsedTTLSeconds
	}
	if now.IsZero() {
		now = time.Now()
	}
	stamp := float64(now.UnixNano()) / 1e9
	err := c.SetEX(ctx, c.key("soft_used", accountID), strconv.FormatFloat(stamp, 'f', 6, 64), ttlSeconds)
	return stamp, err
}

func (c *Client) MirrorCooldown(ctx context.Context, accountID string, until time.Time) error {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return nil
	}
	key := c.key("cooldown", accountID)
	if until.IsZero() || !until.After(time.Now()) {
		return c.Del(ctx, key)
	}
	ttl := int(time.Until(until).Seconds())
	if ttl < 1 {
		ttl = 1
	}
	// Python stores float unix seconds as string.
	return c.SetEX(ctx, key, strconv.FormatFloat(float64(until.Unix()), 'f', 0, 64), ttl)
}

type PoolStatsTouch struct {
	Success          bool
	Error            string
	CooldownUntil    *time.Time
	ClearCooldown    bool
	ConsecutiveFails *int64
	LastStatusCode   *int
	CooldownSec      *float64
}

// TouchStats mirrors Python pool_redis.touch_stats hot counters.
func (c *Client) TouchStats(ctx context.Context, accountID string, touch PoolStatsTouch) (map[string]any, error) {
	accountID = strings.TrimSpace(accountID)
	if !c.Enabled() || accountID == "" {
		return nil, nil
	}
	k := c.key("stats", accountID)
	if _, err := c.HIncrBy(ctx, k, "request_count", 1); err != nil {
		return nil, err
	}
	if touch.Success {
		_, _ = c.HIncrBy(ctx, k, "success_count", 1)
	} else {
		_, _ = c.HIncrBy(ctx, k, "fail_count", 1)
	}
	mapping := map[string]string{
		"last_used_at": strconv.FormatFloat(float64(time.Now().UnixNano())/1e9, 'f', 6, 64),
	}
	if strings.TrimSpace(touch.Error) != "" {
		errText := strings.TrimSpace(touch.Error)
		if len(errText) > 500 {
			errText = errText[:500]
		}
		mapping["last_error"] = errText
	}
	if touch.Success {
		mapping["consecutive_fails"] = "0"
	} else if touch.ConsecutiveFails != nil {
		mapping["consecutive_fails"] = strconv.FormatInt(*touch.ConsecutiveFails, 10)
	}
	if touch.LastStatusCode != nil {
		mapping["last_status_code"] = strconv.Itoa(*touch.LastStatusCode)
	}
	if touch.CooldownSec != nil {
		mapping["cooldown_sec"] = strconv.FormatFloat(*touch.CooldownSec, 'f', 3, 64)
	}
	_ = c.HSetMap(ctx, k, mapping)
	if touch.CooldownUntil != nil {
		_ = c.MirrorCooldown(ctx, accountID, *touch.CooldownUntil)
	}
	if touch.ClearCooldown {
		_ = c.MirrorCooldown(ctx, accountID, time.Time{})
		_ = c.HSetMap(ctx, k, map[string]string{"consecutive_fails": "0", "cooldown_sec": "0"})
	}
	return c.GetStats(ctx, accountID)
}

// RecordRuntimeQuality atomically updates recent error-rate and TTFT EWMAs.
func (c *Client) RecordRuntimeQuality(ctx context.Context, accountID string, success bool, ttftMS int) error {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" || !c.Enabled() {
		return nil
	}
	errorSample := "1"
	if success {
		errorSample = "0"
	}
	ttftSample := "-1"
	if ttftMS > 0 {
		ttftSample = strconv.Itoa(ttftMS)
	}
	script := `
local account = ARGV[1]
local alpha = tonumber(ARGV[2])
local error_sample = tonumber(ARGV[3])
local ttft_sample = tonumber(ARGV[4])
local now = ARGV[5]
local previous_error = tonumber(redis.call('hget', KEYS[1], account))
local next_error = error_sample
if previous_error then
  next_error = alpha * error_sample + (1 - alpha) * previous_error
end
redis.call('hset', KEYS[1], account, next_error)
if ttft_sample >= 0 then
  local previous_ttft = tonumber(redis.call('hget', KEYS[2], account))
  local next_ttft = ttft_sample
  if previous_ttft then
    next_ttft = alpha * ttft_sample + (1 - alpha) * previous_ttft
  end
  redis.call('hset', KEYS[2], account, next_ttft)
end
redis.call('hincrby', KEYS[3], account, 1)
redis.call('hset', KEYS[4], account, now)
return 1`
	_, err := c.command(ctx, "EVAL", script, "4",
		c.key("runtime", "error_ewma"), c.key("runtime", "ttft_ewma"),
		c.key("runtime", "samples"), c.key("runtime", "updated_at"),
		accountID, strconv.FormatFloat(runtimeEWMAAlpha, 'f', 2, 64),
		errorSample, ttftSample,
		strconv.FormatFloat(float64(time.Now().UnixNano())/1e9, 'f', 6, 64),
	)
	return err
}

func (c *Client) GetStats(ctx context.Context, accountID string) (map[string]any, error) {
	accountID = strings.TrimSpace(accountID)
	if !c.Enabled() || accountID == "" {
		return map[string]any{}, nil
	}
	raw, err := c.HGetAll(ctx, c.key("stats", accountID))
	if err != nil {
		return nil, err
	}
	out := map[string]any{}
	for _, field := range []string{"request_count", "success_count", "fail_count", "consecutive_fails", "last_status_code"} {
		if v, ok := raw[field]; ok {
			if n, err := strconv.ParseFloat(v, 64); err == nil {
				out[field] = int64(n)
			}
		}
	}
	if v, ok := raw["cooldown_sec"]; ok {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			out["cooldown_sec"] = n
		}
	}
	if v, ok := raw["last_used_at"]; ok {
		if n, err := strconv.ParseFloat(v, 64); err == nil {
			out["last_used_at"] = n
		}
	}
	if v := strings.TrimSpace(raw["last_error"]); v != "" {
		out["last_error"] = v
	}
	if cdRaw, err := c.Get(ctx, c.key("cooldown", accountID)); err == nil && strings.TrimSpace(cdRaw) != "" {
		if n, err := strconv.ParseFloat(cdRaw, 64); err == nil {
			out["cooldown_until"] = n
		}
	}
	return out, nil
}

func (c *Client) GetInflightMany(ctx context.Context, accountIDs []string) map[string]int64 {
	out := map[string]int64{}
	ids := make([]string, 0, len(accountIDs))
	keys := make([]string, 0, len(accountIDs))
	for _, id := range accountIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		ids = append(ids, id)
		keys = append(keys, c.key("inflight", id))
	}
	if len(keys) == 0 {
		return out
	}
	// One MGET round-trip instead of N GETs (each GET currently dials Redis).
	args := append([]string{"MGET"}, keys...)
	values, err := c.commandArray(ctx, args...)
	if err != nil || len(values) == 0 {
		// Fallback best-effort individual reads if MGET unsupported/fails.
		for _, id := range ids {
			if n, e := c.GetInflight(ctx, id); e == nil && n > 0 {
				out[id] = n
			}
		}
		return out
	}
	for i, id := range ids {
		if i >= len(values) {
			break
		}
		raw := strings.TrimSpace(values[i])
		if raw == "" {
			continue
		}
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n <= 0 {
			continue
		}
		out[id] = n
	}
	return out
}

// GetSchedulingState reads the next shared pick sequence and all inflight
// counters in one Redis round-trip.
func (c *Client) GetSchedulingState(ctx context.Context, accountIDs []string) (map[string]int64, map[string]RuntimeQuality, uint64) {
	out := map[string]int64{}
	quality := map[string]RuntimeQuality{}
	ids := make([]string, 0, len(accountIDs))
	keys := make([]string, 0, len(accountIDs))
	for _, id := range accountIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		ids = append(ids, id)
		keys = append(keys, c.key("inflight", id))
	}
	commands := [][]string{{"INCR", c.key("rr", "index")}}
	if len(keys) > 0 {
		commands = append(commands,
			append([]string{"MGET"}, keys...),
			append([]string{"HMGET", c.key("runtime", "error_ewma")}, ids...),
			append([]string{"HMGET", c.key("runtime", "ttft_ewma")}, ids...),
			append([]string{"HMGET", c.key("runtime", "samples")}, ids...),
			append([]string{"HMGET", c.key("runtime", "updated_at")}, ids...),
		)
	}
	results, err := c.pipeline(ctx, commands)
	if err != nil || len(results) == 0 {
		return c.GetInflightMany(ctx, ids), quality, 0
	}
	var sequence uint64
	switch value := results[0].(type) {
	case int64:
		if value > 0 {
			sequence = uint64(value)
		}
	case string:
		parsed, _ := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
		sequence = parsed
	}
	if len(results) < 2 {
		return out, quality, sequence
	}
	values, _ := results[1].([]string)
	for i, id := range ids {
		if i >= len(values) {
			break
		}
		n, parseErr := strconv.ParseInt(strings.TrimSpace(values[i]), 10, 64)
		if parseErr == nil && n > 0 {
			out[id] = n
		}
	}
	if len(results) >= 6 {
		errorsRaw, _ := results[2].([]string)
		ttftsRaw, _ := results[3].([]string)
		samplesRaw, _ := results[4].([]string)
		updatedRaw, _ := results[5].([]string)
		cutoff := time.Now().Add(-runtimeQualityTTL)
		for i, id := range ids {
			if i >= len(updatedRaw) {
				break
			}
			updatedUnix, parseErr := strconv.ParseFloat(strings.TrimSpace(updatedRaw[i]), 64)
			if parseErr != nil {
				continue
			}
			updatedAt := time.Unix(0, int64(updatedUnix*1e9))
			if updatedAt.Before(cutoff) {
				continue
			}
			item := RuntimeQuality{UpdatedAt: updatedAt}
			if i < len(errorsRaw) {
				item.ErrorEWMA, _ = strconv.ParseFloat(strings.TrimSpace(errorsRaw[i]), 64)
				item.ErrorEWMA = math.Max(0, math.Min(1, item.ErrorEWMA))
			}
			if i < len(ttftsRaw) {
				item.TTFTEWMA, _ = strconv.ParseFloat(strings.TrimSpace(ttftsRaw[i]), 64)
				item.TTFTEWMA = math.Max(0, item.TTFTEWMA)
			}
			if i < len(samplesRaw) {
				item.Samples, _ = strconv.ParseInt(strings.TrimSpace(samplesRaw[i]), 10, 64)
				if item.Samples < 0 {
					item.Samples = 0
				}
			}
			quality[id] = item
		}
	}
	return out, quality, sequence
}
