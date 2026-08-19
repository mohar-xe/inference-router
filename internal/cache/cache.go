// Package cache provides a TTL-based exact-match response cache with bounded
// size and entry size. It is a plain concurrent map guarded by a mutex — the
// router's read-through traffic is bounded by upstream concurrency anyway, and
// keeping the dependency surface stdlib-only is a deliberate trade.
package cache

import (
	"sync"
	"time"
)

// Item is a single cached response.
type Item struct {
	Body    []byte
	Status  int
	Headers map[string][]string
	Expires time.Time
}

// Cache is a bounded TTL cache keyed by request hash.
type Cache struct {
	mu       sync.RWMutex
	m        map[string]*Item
	maxSize  int
	maxBytes int64
	now      func() time.Time
}

// New creates a cache. maxSize bounds the entry count (LRU-ish eviction by
// insertion age keeps it simple); maxBytes skips caching larger responses.
func New(maxSize int, maxBytes int64) *Cache {
	if maxSize <= 0 {
		maxSize = 1000
	}
	return &Cache{
		m:        make(map[string]*Item),
		maxSize:  maxSize,
		maxBytes: maxBytes,
		now:      time.Now,
	}
}

// Get returns the item for key if present and not expired. Expired entries
// are removed lazily.
func (c *Cache) Get(key string) (*Item, bool) {
	c.mu.RLock()
	it, ok := c.m[key]
	c.mu.RUnlock()
	if !ok {
		return nil, false
	}
	if c.now().After(it.Expires) {
		c.mu.Lock()
		delete(c.m, key)
		c.mu.Unlock()
		return nil, false
	}
	return it, true
}

// Set stores an item under key if it fits the size budget.
func (c *Cache) Set(key string, body []byte, status int, headers map[string][]string, ttl time.Duration) bool {
	if c.maxBytes > 0 && int64(len(body)) > c.maxBytes {
		return false
	}
	it := &Item{
		Body:    body,
		Status:  status,
		Headers: headers,
		Expires: c.now().Add(ttl),
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[key]; !ok && len(c.m) >= c.maxSize {
		c.evictLocked()
	}
	c.m[key] = it
	return true
}

// Delete removes an entry.
func (c *Cache) Delete(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.m, key)
}

// Len returns the number of entries.
func (c *Cache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.m)
}

// evictLocked removes up to half the entries (oldest by insertion) to free
// space. Must hold mu.
func (c *Cache) evictLocked() {
	// Simple approach: drop expired entries first, then clear the oldest
	// 25% by expiry time.
	now := c.now()
	for k, it := range c.m {
		if now.After(it.Expires) {
			delete(c.m, k)
		}
	}
	if len(c.m) < c.maxSize {
		return
	}
	// Remove the 25% with the earliest expiry.
	target := len(c.m) / 4
	if target < 1 {
		target = 1
	}
	type kt struct {
		k string
		t time.Time
	}
	keys := make([]kt, 0, len(c.m))
	for k, it := range c.m {
		keys = append(keys, kt{k, it.Expires})
	}
	// Selection-sort-lite: find and remove the target earliest.
	for removed := 0; removed < target; removed++ {
		oldest := 0
		for i := 1; i < len(keys); i++ {
			if keys[i].t.Before(keys[oldest].t) {
				oldest = i
			}
		}
		delete(c.m, keys[oldest].k)
		keys = append(keys[:oldest], keys[oldest+1:]...)
	}
}
