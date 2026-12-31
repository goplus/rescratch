package query

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
)

// Cache validated data only. Never retain signed URLs or failures.
type workCache[T any] struct {
	mu      sync.Mutex
	entries map[string]workEntry[T]
	used    int
	loads   singleflight.Group
}

type workEntry[T any] struct {
	value   T
	size    int
	expires time.Time
}

func (c *workCache[T]) lookup(key string) (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	return e.value, ok && time.Now().Before(e.expires)
}

func (c *workCache[T]) load(ctx context.Context, key string, limit int, ttl time.Duration, fetch func(context.Context) (T, int, error)) (T, error) {
	if v, ok := c.lookup(key); ok {
		return v, nil
	}
	result := c.loads.DoChan(key, func() (any, error) {
		if v, ok := c.lookup(key); ok {
			return v, nil
		}
		// A caller can leave without cancelling the load for other waiters.
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 20*time.Second)
		defer cancel()
		v, size, err := fetch(fetchCtx)
		if err != nil || size > limit {
			return v, err
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.entries == nil {
			c.entries = make(map[string]workEntry[T])
		}
		c.used -= c.entries[key].size
		delete(c.entries, key)
		size = max(1, size)
		for len(c.entries) >= 256 || c.used+size > limit {
			var oldest string
			var expiry time.Time
			for k, e := range c.entries {
				if expiry.IsZero() || e.expires.Before(expiry) {
					oldest, expiry = k, e.expires
				}
			}
			c.used -= c.entries[oldest].size
			delete(c.entries, oldest)
		}
		c.used += size
		c.entries[key] = workEntry[T]{v, size, time.Now().Add(ttl)}
		return v, nil
	})
	var zero T
	select {
	case <-ctx.Done():
		return zero, ctx.Err()
	case r := <-result:
		if r.Err != nil {
			return zero, r.Err
		}
		return r.Val.(T), nil
	}
}
