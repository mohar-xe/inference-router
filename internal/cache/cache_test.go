package cache

import (
	"testing"
	"time"
)

func TestSetGet(t *testing.T) {
	c := New(10, 1024)
	c.Set("k", []byte("hello"), 200, nil, time.Minute)
	it, ok := c.Get("k")
	if !ok {
		t.Fatal("expected hit")
	}
	if string(it.Body) != "hello" {
		t.Fatalf("body = %q", it.Body)
	}
	if it.Status != 200 {
		t.Fatalf("status = %d", it.Status)
	}
}

func TestExpiry(t *testing.T) {
	now := time.Now()
	c := New(10, 1024)
	c.now = func() time.Time { return now }
	c.Set("k", []byte("x"), 200, nil, time.Minute)
	// Advance past TTL.
	c.now = func() time.Time { return now.Add(2 * time.Minute) }
	if _, ok := c.Get("k"); ok {
		t.Fatal("expected expiry")
	}
}

func TestMaxBytesSkips(t *testing.T) {
	c := New(10, 16) // max 16 bytes
	ok := c.Set("k", []byte("this is longer than sixteen bytes"), 200, nil, time.Minute)
	if ok {
		t.Fatal("oversized entry should be rejected")
	}
	if _, ok := c.Get("k"); ok {
		t.Fatal("oversized entry must not be cached")
	}
}

func TestEviction(t *testing.T) {
	c := New(4, 1024)
	for i := 0; i < 10; i++ {
		c.Set(string(rune('a'+i%26))+string(rune('0'+i)), []byte("x"), 200, nil, time.Minute)
	}
	if c.Len() > 4 {
		t.Fatalf("cache should be bounded at 4, has %d", c.Len())
	}
}

func BenchmarkCacheSetGet(b *testing.B) {
	c := New(100_000, 1<<20)
	key := "bench-key"
	body := []byte(`{"id":"cmpl-1"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set(key, body, 200, nil, time.Minute)
		c.Get(key)
	}
}

func BenchmarkCacheSetEvict(b *testing.B) {
	c := New(1024, 1<<20)
	body := []byte(`{"id":"cmpl-1"}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.Set("key-"+string(rune('a'+i%26))+string(rune('0'+i%10)), body, 200, nil, time.Minute)
	}
}
