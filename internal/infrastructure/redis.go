package infrastructure

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"payment-orch/internal/domain"
)

const (
	routingWeightsKey   = "payment:routing:base-weights"
	routingOutcomesKey  = "payment:routing:outcomes"
	outcomeQueueKey     = "payment:routing:outcome-queue"
	routingWindowPrefix = "payment:routing:window:"

	// Values returned per provider by the routing script: id, base weight, then
	// SUCCESS, FAILED and UNKNOWN for the current and previous windows.
	routingFields = 8
	routingPrior  = 5
)

func RedisSetNX(ctx context.Context, address, key, value string, ttl time.Duration) (bool, error) {
	seconds := max(1, int(ttl.Seconds()))
	result, err := redisCommand(ctx, address, "SET", key, value, "NX", "EX", strconv.Itoa(seconds))
	if err != nil {
		return false, err
	}
	return result == "OK", nil
}

// RedisSeedRoutingWeights sets configured weights once; database weights remain the fallback.
func RedisSeedRoutingWeights(ctx context.Context, address string, weights map[string]int) error {
	for id, weight := range weights {
		if _, err := redisCommand(ctx, address, "HSETNX", routingWeightsKey, id, strconv.Itoa(weight)); err != nil {
			return err
		}
	}
	return nil
}

// RedisRoutingWeights adjusts configured weights using durably aggregated Redis outcomes.
func RedisRoutingWeights(ctx context.Context, address string, fallback map[string]int) (map[string]int, error) {
	currentBucket := time.Now().Unix() / 300
	currentKey := routingWindowPrefix + strconv.FormatInt(currentBucket, 10)
	previousKey := routingWindowPrefix + strconv.FormatInt(currentBucket-1, 10)
	const script = `
local result={}
for i=1,#ARGV,2 do
  local id=ARGV[i]
  local fallback=ARGV[i+1]
  redis.call('HSET',KEYS[1],id,fallback)
  table.insert(result,id)
  table.insert(result,redis.call('HGET',KEYS[1],id) or fallback)
  table.insert(result,redis.call('HGET',KEYS[2],id..':SUCCESS') or '0')
  table.insert(result,redis.call('HGET',KEYS[2],id..':FAILED') or '0')
  table.insert(result,redis.call('HGET',KEYS[2],id..':UNKNOWN') or '0')
  table.insert(result,redis.call('HGET',KEYS[3],id..':SUCCESS') or '0')
  table.insert(result,redis.call('HGET',KEYS[3],id..':FAILED') or '0')
  table.insert(result,redis.call('HGET',KEYS[3],id..':UNKNOWN') or '0')
end
return result`
	args := []string{"EVAL", script, "3", routingWeightsKey, currentKey, previousKey}
	for id, weight := range fallback {
		args = append(args, id, strconv.Itoa(weight))
	}
	value, err := redisCommand(ctx, address, args...)
	if err != nil {
		return nil, err
	}
	values, ok := value.([]any)
	if !ok || len(values) != routingFields*len(fallback) {
		return nil, errors.New("invalid Redis routing response")
	}
	result := make(map[string]int, len(fallback))
	for i := 0; i < len(values); i += routingFields {
		id := fmt.Sprint(values[i])
		defaultWeight := fallback[id]
		base := defaultWeight
		if parsed, parseErr := strconv.Atoi(fmt.Sprint(values[i+1])); parseErr == nil && parsed > 0 {
			base = parsed
		}
		counts := make([]int, routingFields-2)
		for j := range counts {
			counts[j] = parseCounter(fmt.Sprint(values[i+2+j]))
		}
		success := counts[0] + counts[3]
		unhealthy := counts[1] + counts[2] + counts[4] + counts[5]
		result[id] = adjustedWeight(base, success, unhealthy)
	}
	return result, nil
}

// adjustedWeight scales a configured weight by the recent success rate. Unhealthy outcomes
// are both FAILED and UNKNOWN: a provider that times out must lose traffic too.
//
// routingPrior acts as that many assumed successes, so one early failure does not swing
// routing. A provider never drops below a tenth of its weight, which leaves enough probe
// traffic to notice when it recovers.
func adjustedWeight(base, success, unhealthy int) int {
	floor := max(1, base/10)
	return max(floor, base*(success+routingPrior)/(success+unhealthy+routingPrior))
}

func RedisProviderMetrics(ctx context.Context, address string) (map[string]domain.ProviderRoutingMetrics, error) {
	bucket := time.Now().Unix() / 300
	current, err := redisHash(ctx, address, routingWindowPrefix+strconv.FormatInt(bucket, 10))
	if err != nil {
		return nil, err
	}
	previous, err := redisHash(ctx, address, routingWindowPrefix+strconv.FormatInt(bucket-1, 10))
	if err != nil {
		return nil, err
	}
	all := make(map[string]int64)
	for _, window := range []map[string]string{previous, current} {
		for key, value := range window {
			parts := strings.SplitN(key, ":", 2)
			if len(parts) != 2 {
				continue
			}
			count, parseErr := strconv.ParseInt(value, 10, 64)
			if parseErr != nil || count < 0 {
				continue
			}
			all[key] += count
		}
	}
	metrics := make(map[string]domain.ProviderRoutingMetrics)
	for key, count := range all {
		parts := strings.SplitN(key, ":", 2)
		if len(parts) != 2 || (parts[1] != "SUCCESS" && parts[1] != "FAILED" && parts[1] != "UNKNOWN") {
			continue
		}
		metric := metrics[parts[0]]
		if parts[1] == "SUCCESS" {
			metric.SuccessRate += float64(count)
		} else {
			metric.ErrorRate += float64(count)
		}
		metric.Outcomes += count
		metrics[parts[0]] = metric
	}
	for id, metric := range metrics {
		if metric.Outcomes > 0 {
			metric.SuccessRate = metric.SuccessRate / float64(metric.Outcomes) * 100
			metric.ErrorRate = metric.ErrorRate / float64(metric.Outcomes) * 100
		}
		metrics[id] = metric
	}
	return metrics, nil
}

// RedisRecordOutcome appends an outcome to a bounded queue. The oldest batch is aggregated
// atomically before adding an event when the queue reaches capacity. Repeated calls can count twice.
func RedisRecordOutcome(ctx context.Context, address, providerID, outcome string) error {
	outcome = strings.ToUpper(outcome)
	if outcome != "SUCCESS" && outcome != "FAILED" && outcome != "UNKNOWN" {
		return errors.New("invalid provider outcome")
	}
	const script = `
local function flush(limit)
  local now=redis.call('TIME')[1]
  local window=ARGV[2]..math.floor(tonumber(now)/300)
  for i=1,limit do
    local event=redis.call('RPOP',KEYS[1])
    if not event then break end
    local provider,status=string.match(event,'^([^|]+)|([^|]+)$')
    if provider and status then
      redis.call('HINCRBY',KEYS[2],provider..':'..status,1)
      redis.call('HINCRBY',window,provider..':'..status,1)
      redis.call('EXPIRE',window,86400)
    end
  end
end
if redis.call('LLEN',KEYS[1]) >= 2048 then flush(256) end
redis.call('LPUSH',KEYS[1],ARGV[1])
return 1`
	_, err := redisCommand(ctx, address, "EVAL", script, "2", outcomeQueueKey, routingOutcomesKey,
		providerID+"|"+outcome, routingWindowPrefix)
	return err
}

// RedisAggregateOutcomes atomically acknowledges a bounded batch and updates routing counters.
func RedisAggregateOutcomes(ctx context.Context, address string, limit int) error {
	if limit < 1 || limit > 2048 {
		return errors.New("outcome batch must be between 1 and 2048")
	}
	const script = `
for i=1,tonumber(ARGV[1]) do
  local now=redis.call('TIME')[1]
  local window=ARGV[2]..math.floor(tonumber(now)/300)
  local event=redis.call('RPOP',KEYS[1])
  if not event then break end
  local provider,status=string.match(event,'^([^|]+)|([^|]+)$')
  if provider and status then
    redis.call('HINCRBY',KEYS[2],provider..':'..status,1)
    redis.call('HINCRBY',window,provider..':'..status,1)
    redis.call('EXPIRE',window,86400)
  end
end
return redis.call('LLEN',KEYS[1])`
	_, err := redisCommand(ctx, address, "EVAL", script, "2", outcomeQueueKey, routingOutcomesKey, strconv.Itoa(limit), routingWindowPrefix)
	return err
}

func redisHash(ctx context.Context, address, key string) (map[string]string, error) {
	value, err := redisCommand(ctx, address, "HGETALL", key)
	if err != nil {
		return nil, err
	}
	pairs, ok := value.([]any)
	if !ok || len(pairs)%2 != 0 {
		return nil, errors.New("invalid Redis hash response")
	}
	result := make(map[string]string, len(pairs)/2)
	for i := 0; i < len(pairs); i += 2 {
		result[fmt.Sprint(pairs[i])] = fmt.Sprint(pairs[i+1])
	}
	return result, nil
}

func parseCounter(value string) int {
	count, err := strconv.Atoi(value)
	if err != nil || count < 0 {
		return 0
	}
	return count
}

const redisPoolSize = 32

type redisConnPool struct {
	idle  chan net.Conn
	slots chan struct{}
}

var redisPools sync.Map

func redisPool(address string) *redisConnPool {
	pool := &redisConnPool{idle: make(chan net.Conn, redisPoolSize), slots: make(chan struct{}, redisPoolSize)}
	actual, _ := redisPools.LoadOrStore(address, pool)
	return actual.(*redisConnPool)
}

func (p *redisConnPool) acquire(ctx context.Context, address string) (net.Conn, error) {
	select {
	case conn := <-p.idle:
		return conn, nil
	default:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case conn := <-p.idle:
		return conn, nil
	case p.slots <- struct{}{}:
		dialer := net.Dialer{Timeout: 150 * time.Millisecond}
		conn, err := dialer.DialContext(ctx, "tcp", address)
		if err != nil {
			<-p.slots
			return nil, err
		}
		return conn, nil
	}
}

func (p *redisConnPool) release(conn net.Conn, reusable bool) {
	if reusable && conn.SetDeadline(time.Time{}) == nil {
		select {
		case p.idle <- conn:
			return
		default:
		}
	}
	_ = conn.Close()
	<-p.slots
}

func redisCommand(parent context.Context, address string, args ...string) (any, error) {
	ctx, cancel := context.WithTimeout(parent, 150*time.Millisecond)
	defer cancel()
	pool := redisPool(address)
	conn, err := pool.acquire(ctx, address)
	if err != nil {
		return nil, err
	}
	reusable := false
	defer func() { pool.release(conn, reusable) }()
	deadline, _ := ctx.Deadline()
	if err = conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	var request strings.Builder
	fmt.Fprintf(&request, "*%d\r\n", len(args))
	for _, arg := range args {
		fmt.Fprintf(&request, "$%d\r\n%s\r\n", len(arg), arg)
	}
	if _, err = conn.Write([]byte(request.String())); err != nil {
		return nil, err
	}
	result, err := readRESP(bufio.NewReader(conn))
	if err != nil {
		return nil, err
	}
	reusable = true
	return result, nil
}

func readRESP(reader *bufio.Reader) (any, error) {
	prefix, err := reader.ReadByte()
	if err != nil {
		return nil, err
	}
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(strings.TrimSuffix(line, "\n"), "\r")
	switch prefix {
	case '+':
		return line, nil
	case '-':
		return nil, errors.New(line)
	case ':':
		return strconv.ParseInt(line, 10, 64)
	case '$':
		n, parseErr := strconv.Atoi(line)
		if parseErr != nil {
			return nil, parseErr
		}
		if n == -1 {
			return nil, nil
		}
		data := make([]byte, n+2)
		if _, err = io.ReadFull(reader, data); err != nil {
			return nil, err
		}
		return string(data[:n]), nil
	case '*':
		n, parseErr := strconv.Atoi(line)
		if parseErr != nil {
			return nil, parseErr
		}
		if n == -1 {
			return nil, nil
		}
		items := make([]any, n)
		for i := range items {
			items[i], err = readRESP(reader)
			if err != nil {
				return nil, err
			}
		}
		return items, nil
	default:
		return nil, fmt.Errorf("unsupported Redis response type %q", prefix)
	}
}
