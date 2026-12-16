package session

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

func TestRedisCancelStore(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	store, err := NewRedisCancelStore(ctx, "redis://"+mr.Addr()+"/0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = store.Close() }()

	key := BackendKey{PID: 7, Secret: 99}
	if err := store.Put(ctx, key, CancelTarget{Address: "pgbouncer.project-abc.svc:6432"}, time.Hour); err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.Get(ctx, key)
	if err != nil || !ok || got.Address != "pgbouncer.project-abc.svc:6432" {
		t.Fatalf("Get got %+v ok=%v err=%v", got, ok, err)
	}
	if ttl := mr.TTL("supatype:gateway:cancel:7:99"); ttl <= 0 {
		t.Fatalf("expected a TTL on the cancel key, got %s", ttl)
	}
	mr.FastForward(2 * time.Hour)
	if _, ok, err := store.Get(ctx, key); err != nil || ok {
		t.Fatalf("expired key still found: ok=%v err=%v", ok, err)
	}
}
