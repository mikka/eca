// Package redis persists ingestion run status and sender counts in Redis.
package redis

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/mikka/eca/internal/store"
)

// ErrLockLost indicates that the active Redis run lock expired or moved to another runner.
var ErrLockLost = errors.New("redis run lock lost")

const (
	defaultKeyPrefix = "eca"
	defaultLockTTL   = 30 * time.Second
	minHeartbeatWait = 20 * time.Millisecond
)

var tryStartScript = goredis.NewScript(`
if redis.call("EXISTS", KEYS[1]) == 1 then
	return 0
end
redis.call("SET", KEYS[1], ARGV[1], "PX", ARGV[2])
redis.call("DEL", KEYS[3], KEYS[4])
redis.call("DEL", KEYS[2])
redis.call("HSET", KEYS[2],
	"state", "running",
	"total_messages", "0",
	"duplicate_messages", "0",
	"failed_messages", "0",
	"started_at", ARGV[3],
	"finished_at", "",
	"error", ""
)
return 1
`)

var recordBatchScript = goredis.NewScript(`
if ARGV[1] == "" or redis.call("GET", KEYS[4]) ~= ARGV[1] then
	return {-1, 0}
end

local failed = tonumber(ARGV[2]) or 0
local dups = tonumber(ARGV[3]) or 0
local processed = 0
local senderCounts = {}

for i = 4, #ARGV, 2 do
	local fp = ARGV[i]
	local sender = ARGV[i + 1]
	if fp == "" or redis.call("SADD", KEYS[3], fp) == 1 then
		processed = processed + 1
		senderCounts[sender] = (senderCounts[sender] or 0) + 1
	else
		dups = dups + 1
	end
end

if processed > 0 then
	redis.call("HINCRBY", KEYS[1], "total_messages", processed)
	for sender, count in pairs(senderCounts) do
		redis.call("ZINCRBY", KEYS[2], count, sender)
	end
end
if dups > 0 then
	redis.call("HINCRBY", KEYS[1], "duplicate_messages", dups)
end
if failed > 0 then
	redis.call("HINCRBY", KEYS[1], "failed_messages", failed)
end

return {processed, dups}
`)

var renewLockScript = goredis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)

var finishScript = goredis.NewScript(`
if ARGV[1] == "" or redis.call("GET", KEYS[1]) ~= ARGV[1] then
	return 0
end
redis.call("HSET", KEYS[2],
	"state", ARGV[2],
	"finished_at", ARGV[3],
	"error", ARGV[4]
)
redis.call("DEL", KEYS[1])
return 1
`)

// Option configures a Redis Store.
type Option func(*Store)

// WithKeyPrefix sets the namespace prefix for all Redis keys.
func WithKeyPrefix(prefix string) Option {
	return func(s *Store) {
		if trimmed := strings.TrimSpace(prefix); trimmed != "" {
			s.prefix = trimmed
		}
	}
}

// WithLockTTL sets the expiration duration for the active run lock lease.
func WithLockTTL(ttl time.Duration) Option {
	return func(s *Store) {
		if ttl > 0 {
			s.lockTTL = ttl
		}
	}
}

// WithLogger sets the structured logger for Redis background operations.
func WithLogger(l *slog.Logger) Option {
	return func(s *Store) {
		if l != nil {
			s.logger = l
		}
	}
}

// Store stores ingestion status and sender rankings in Redis.
type Store struct {
	client  *goredis.Client
	prefix  string
	lockTTL time.Duration
	logger  *slog.Logger

	mu            sync.Mutex
	activeToken   string
	stopHeartbeat context.CancelFunc
	heartbeatDone chan struct{}
}

// NewStore creates a Redis-backed Store with the given client and options.
func NewStore(client *goredis.Client, opts ...Option) *Store {
	s := &Store{
		client:  client,
		prefix:  defaultKeyPrefix,
		lockTTL: defaultLockTTL,
		logger:  slog.New(slog.DiscardHandler),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s
}

// Check verifies that Redis responds to a PING command.
func (s *Store) Check(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis ping failed: %w", err)
	}
	return nil
}

// Close stops any active lock heartbeat and closes the Redis client.
func (s *Store) Close() error {
	_ = s.stopHeartbeatAndTakeToken()
	return s.client.Close()
}

// TryStart acquires the run lock atomically and clears prior run data.
// If another run holds the lock, TryStart returns false without changes.
func (s *Store) TryStart(ctx context.Context, startedAt time.Time) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}

	token, err := newRunToken()
	if err != nil {
		return false, fmt.Errorf("cannot create run lock token: %w", err)
	}

	res, err := tryStartScript.Run(
		ctx,
		s.client,
		[]string{s.lockKey(), s.runKey(), s.sendersKey(), s.seenKey()},
		token,
		s.lockTTL.Milliseconds(),
		startedAt.UTC().Format(time.RFC3339Nano),
	).Int()
	if err != nil {
		return false, fmt.Errorf("cannot start redis ingestion run: %w", err)
	}
	if res == 0 {
		return false, nil
	}

	s.startHeartbeat(token)
	return true, nil
}

// RecordBatch deduplicates messages and updates totals and sender rankings atomically.
// If this store no longer owns the active run lock, RecordBatch returns ErrLockLost.
func (s *Store) RecordBatch(ctx context.Context, batch store.Batch) (store.BatchResult, error) {
	if err := ctx.Err(); err != nil {
		return store.BatchResult{}, err
	}
	if len(batch.Messages) == 0 && batch.Duplicates == 0 && batch.Failed == 0 {
		return store.BatchResult{}, nil
	}

	token := s.currentToken()
	if token == "" {
		return store.BatchResult{}, ErrLockLost
	}

	args := make([]any, 0, 3+len(batch.Messages)*2)
	args = append(args, token, batch.Failed, batch.Duplicates)
	for _, msg := range batch.Messages {
		args = append(args, msg.Fingerprint, msg.Sender)
	}

	counts, err := recordBatchScript.Run(
		ctx,
		s.client,
		[]string{s.runKey(), s.sendersKey(), s.seenKey(), s.lockKey()},
		args...,
	).Int64Slice()
	if err != nil {
		return store.BatchResult{}, fmt.Errorf("cannot write batch to redis: %w", err)
	}
	if len(counts) != 2 {
		return store.BatchResult{}, fmt.Errorf("unexpected redis batch result length: %d", len(counts))
	}
	if counts[0] < 0 {
		_ = s.stopHeartbeatAndTakeToken()
		return store.BatchResult{}, ErrLockLost
	}

	return store.BatchResult{
		Processed:  counts[0],
		Duplicates: counts[1],
		Failed:     batch.Failed,
	}, nil
}

// Finish writes the final run state and releases the run lock.
// If this store no longer owns the active run lock, Finish returns ErrLockLost without modifying Redis.
func (s *Store) Finish(ctx context.Context, state store.State, finishedAt time.Time, errMsg string) error {
	token := s.stopHeartbeatAndTakeToken()

	if err := ctx.Err(); err != nil {
		return err
	}
	if token == "" {
		return ErrLockLost
	}

	updated, err := finishScript.Run(
		ctx,
		s.client,
		[]string{s.lockKey(), s.runKey()},
		token,
		string(state),
		finishedAt.UTC().Format(time.RFC3339Nano),
		errMsg,
	).Int()
	if err != nil {
		return fmt.Errorf("cannot finish redis ingestion run: %w", err)
	}
	if updated == 0 {
		return ErrLockLost
	}
	return nil
}

// Status reads the current ingestion state and counters from Redis.
// If state is running but the lock lease expired, Status reports a failed run.
func (s *Store) Status(ctx context.Context) (store.RunStatus, error) {
	if err := ctx.Err(); err != nil {
		return store.RunStatus{}, err
	}

	pipe := s.client.Pipeline()
	fieldsCmd := pipe.HGetAll(ctx, s.runKey())
	lockCmd := pipe.Exists(ctx, s.lockKey())
	if _, err := pipe.Exec(ctx); err != nil {
		return store.RunStatus{}, fmt.Errorf("cannot read run status from redis: %w", err)
	}

	fields := fieldsCmd.Val()
	if len(fields) == 0 {
		return store.RunStatus{State: store.StateIdle}, nil
	}

	state := store.State(fields["state"])
	if state == "" {
		state = store.StateIdle
	}

	totalMessages, err := parseInt64Field(fields["total_messages"])
	if err != nil {
		return store.RunStatus{}, fmt.Errorf("cannot parse total_messages: %w", err)
	}
	duplicateMessages, err := parseInt64Field(fields["duplicate_messages"])
	if err != nil {
		return store.RunStatus{}, fmt.Errorf("cannot parse duplicate_messages: %w", err)
	}
	failedMessages, err := parseInt64Field(fields["failed_messages"])
	if err != nil {
		return store.RunStatus{}, fmt.Errorf("cannot parse failed_messages: %w", err)
	}
	startedAt, err := parseTimeField(fields["started_at"])
	if err != nil {
		return store.RunStatus{}, fmt.Errorf("cannot parse started_at: %w", err)
	}
	finishedAt, err := parseTimeField(fields["finished_at"])
	if err != nil {
		return store.RunStatus{}, fmt.Errorf("cannot parse finished_at: %w", err)
	}

	errMsg := fields["error"]
	if state == store.StateRunning && lockCmd.Val() == 0 {
		state = store.StateFailed
		if errMsg == "" {
			errMsg = "previous ingestion run lease expired"
		}
	}

	return store.RunStatus{
		State:             state,
		Finished:          state == store.StateCompleted,
		TotalMessages:     totalMessages,
		DuplicateMessages: duplicateMessages,
		FailedMessages:    failedMessages,
		StartedAt:         startedAt,
		FinishedAt:        finishedAt,
		Error:             errMsg,
	}, nil
}

// TopSenders returns at most limit senders ordered by count descending,
// then sender address ascending for deterministic ties.
func (s *Store) TopSenders(ctx context.Context, limit int) ([]store.SenderCount, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return []store.SenderCount{}, nil
	}

	top, err := s.client.ZRevRangeWithScores(ctx, s.sendersKey(), 0, int64(limit-1)).Result()
	if err != nil {
		return nil, fmt.Errorf("cannot read top senders from redis: %w", err)
	}
	if len(top) == 0 {
		return []store.SenderCount{}, nil
	}

	minCount := int64(math.Round(top[len(top)-1].Score))

	result := make([]store.SenderCount, 0, len(top))
	if len(top) < limit {
		for _, z := range top {
			result = append(result, senderCountFromZ(z))
		}
	} else {
		for _, z := range top {
			sc := senderCountFromZ(z)
			if sc.Count > minCount {
				result = append(result, sc)
			}
		}

		scoreStr := strconv.FormatInt(minCount, 10)
		ties, err := s.client.ZRangeByScoreWithScores(ctx, s.sendersKey(), &goredis.ZRangeBy{
			Min: scoreStr,
			Max: scoreStr,
		}).Result()
		if err != nil {
			return nil, fmt.Errorf("cannot read tied senders from redis: %w", err)
		}
		for _, z := range ties {
			result = append(result, senderCountFromZ(z))
		}
	}

	slices.SortFunc(result, func(a, b store.SenderCount) int {
		if c := cmp.Compare(b.Count, a.Count); c != 0 {
			return c
		}
		return strings.Compare(a.Sender, b.Sender)
	})

	if len(result) > limit {
		result = result[:limit]
	}
	return result, nil
}

func (s *Store) runKey() string     { return s.prefix + ":run" }
func (s *Store) lockKey() string    { return s.prefix + ":run:lock" }
func (s *Store) sendersKey() string { return s.prefix + ":senders" }
func (s *Store) seenKey() string    { return s.prefix + ":seen" }

func (s *Store) currentToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.activeToken
}

func (s *Store) clearTokenIfMatch(token string) {
	s.mu.Lock()
	if s.activeToken == token {
		s.activeToken = ""
	}
	s.mu.Unlock()
}

func (s *Store) startHeartbeat(token string) {
	_ = s.stopHeartbeatAndTakeToken()

	hbCtx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	s.mu.Lock()
	s.activeToken = token
	s.stopHeartbeat = cancel
	s.heartbeatDone = done
	s.mu.Unlock()

	go s.runHeartbeat(hbCtx, done, token)
}

func (s *Store) stopHeartbeatAndTakeToken() string {
	s.mu.Lock()
	token := s.activeToken
	cancel := s.stopHeartbeat
	done := s.heartbeatDone
	s.activeToken = ""
	s.stopHeartbeat = nil
	s.heartbeatDone = nil
	s.mu.Unlock()

	if cancel != nil {
		cancel()
		<-done
	}
	return token
}

func (s *Store) runHeartbeat(ctx context.Context, done chan struct{}, token string) {
	defer close(done)

	interval := max(s.lockTTL/3, minHeartbeatWait)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reqCtx, cancel := context.WithTimeout(ctx, interval)
			renewed, err := renewLockScript.Run(
				reqCtx,
				s.client,
				[]string{s.lockKey()},
				token,
				s.lockTTL.Milliseconds(),
			).Int()
			cancel()

			if err != nil {
				if ctx.Err() != nil {
					return
				}
				s.logger.Warn("cannot renew redis run lock", "error", err)
				continue
			}
			if renewed == 0 {
				s.clearTokenIfMatch(token)
				s.logger.Warn("redis run lock lost during heartbeat")
				return
			}
		}
	}
}

func senderCountFromZ(z goredis.Z) store.SenderCount {
	sender, _ := z.Member.(string)
	return store.SenderCount{
		Sender: sender,
		Count:  int64(math.Round(z.Score)),
	}
}

func parseInt64Field(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	return strconv.ParseInt(raw, 10, 64)
}

func parseTimeField(raw string) (*time.Time, error) {
	if raw == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return nil, err
	}
	u := t.UTC()
	return &u, nil
}

func newRunToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
