package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// BackendKey is the PostgreSQL BackendKeyData pair (process id and secret)
// a client presents in a CancelRequest.
type BackendKey struct {
	PID    uint32 `json:"pid"`
	Secret uint32 `json:"secret"`
}

// CancelTarget is the backend address a cancel key routes to.
type CancelTarget struct {
	Address string `json:"address"`
}

// CancelStore shares cancel-key mappings between gateway replicas.
type CancelStore interface {
	Put(ctx context.Context, key BackendKey, target CancelTarget, ttl time.Duration) error
	Get(ctx context.Context, key BackendKey) (CancelTarget, bool, error)
}

// ErrCancelNotFound means the cancel key is unknown or expired. Postgres cancel
// requests are best effort, so the caller ignores it.
var ErrCancelNotFound = errors.New("cancel key not found")

// MemoryCancelStore is a single-replica store, used when no shared store is
// configured and in tests.
type MemoryCancelStore struct {
	mu      sync.Mutex
	entries map[BackendKey]memoryCancelEntry
	now     func() time.Time
}

type memoryCancelEntry struct {
	target  CancelTarget
	expires time.Time
}

func NewMemoryCancelStore() *MemoryCancelStore {
	return &MemoryCancelStore{entries: make(map[BackendKey]memoryCancelEntry), now: time.Now}
}

func (s *MemoryCancelStore) Put(_ context.Context, key BackendKey, target CancelTarget, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	if len(s.entries) > 1024 {
		for k, entry := range s.entries {
			if !entry.expires.After(now) {
				delete(s.entries, k)
			}
		}
	}
	s.entries[key] = memoryCancelEntry{target: target, expires: now.Add(ttl)}
	return nil
}

func (s *MemoryCancelStore) Get(_ context.Context, key BackendKey) (CancelTarget, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return CancelTarget{}, false, nil
	}
	if !entry.expires.After(s.now()) {
		delete(s.entries, key)
		return CancelTarget{}, false, nil
	}
	return entry.target, true, nil
}

// RedisCancelStore shares cancel mappings through the platform Valkey/Redis.
type RedisCancelStore struct {
	client *redis.Client
	prefix string
}

func NewRedisCancelStore(ctx context.Context, rawURL string) (*RedisCancelStore, error) {
	opts, err := redis.ParseURL(rawURL)
	if err != nil {
		return nil, fmt.Errorf("parse cancel store URL: %w", err)
	}
	client := redis.NewClient(opts)
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("connect cancel store: %w", err)
	}
	return &RedisCancelStore{client: client, prefix: "supatype:gateway:cancel:"}, nil
}

func (s *RedisCancelStore) Close() error { return s.client.Close() }

func (s *RedisCancelStore) key(key BackendKey) string {
	return fmt.Sprintf("%s%d:%d", s.prefix, key.PID, key.Secret)
}

func (s *RedisCancelStore) Put(ctx context.Context, key BackendKey, target CancelTarget, ttl time.Duration) error {
	data, err := json.Marshal(target)
	if err != nil {
		return err
	}
	return s.client.Set(ctx, s.key(key), data, ttl).Err()
}

func (s *RedisCancelStore) Get(ctx context.Context, key BackendKey) (CancelTarget, bool, error) {
	data, err := s.client.Get(ctx, s.key(key)).Bytes()
	if errors.Is(err, redis.Nil) {
		return CancelTarget{}, false, nil
	}
	if err != nil {
		return CancelTarget{}, false, err
	}
	var target CancelTarget
	if err := json.Unmarshal(data, &target); err != nil {
		return CancelTarget{}, false, err
	}
	return target, true, nil
}
