package session

import (
	"context"
	"encoding/binary"
	"testing"
	"time"
)

func TestMemoryCancelStore(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1000, 0)
	store := NewMemoryCancelStore()
	store.now = func() time.Time { return now }

	key := BackendKey{PID: 42, Secret: 0xdeadbeef}
	if err := store.Put(ctx, key, CancelTarget{Address: "pgbouncer.project-abc.svc:6432"}, time.Minute); err != nil {
		t.Fatal(err)
	}
	got, ok, err := store.Get(ctx, key)
	if err != nil || !ok || got.Address != "pgbouncer.project-abc.svc:6432" {
		t.Fatalf("Get got %+v ok=%v err=%v", got, ok, err)
	}

	now = now.Add(2 * time.Minute)
	if _, ok, err := store.Get(ctx, key); err != nil || ok {
		t.Fatalf("expired key still found: ok=%v err=%v", ok, err)
	}
}

func backendMessage(msgType byte, payload []byte) []byte {
	out := make([]byte, 1+4+len(payload))
	out[0] = msgType
	binary.BigEndian.PutUint32(out[1:5], uint32(4+len(payload)))
	copy(out[5:], payload)
	return out
}

func TestBackendKeyScanner(t *testing.T) {
	var calls [][2]uint32
	scanner := newBackendKeyScanner(func(pid, secret uint32) {
		calls = append(calls, [2]uint32{pid, secret})
	})
	authOK := backendMessage('R', []byte{0, 0, 0, 0})
	payload := make([]byte, 8)
	binary.BigEndian.PutUint32(payload[0:4], 9876)
	binary.BigEndian.PutUint32(payload[4:8], 0x01020304)
	key := backendMessage('K', payload)
	ready := backendMessage('Z', []byte{'I'})
	stream := append(append(append([]byte{}, authOK...), key...), ready...)

	// Feed one byte at a time to prove chunk boundaries do not matter.
	for _, b := range stream {
		n, err := scanner.Write([]byte{b})
		if err != nil || n != 1 {
			t.Fatalf("Write returned n=%d err=%v", n, err)
		}
	}
	if len(calls) != 1 || calls[0] != [2]uint32{9876, 0x01020304} {
		t.Fatalf("calls got %+v", calls)
	}
}

func TestBackendKeyScannerIgnoresMalformedStream(t *testing.T) {
	called := false
	scanner := newBackendKeyScanner(func(uint32, uint32) { called = true })
	scanner.Write([]byte{'K', 0xff, 0xff, 0xff, 0xff})
	if _, err := scanner.Write([]byte("more")); err != nil {
		t.Fatal(err)
	}
	if called {
		t.Fatal("malformed message should not call onKey")
	}
}
