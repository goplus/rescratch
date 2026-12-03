package webserver

import (
	"context"
	"sync"
	"time"
)

// queryCache 仅在本服务内复用短期只读结果，并合并同一键的并发查询。
// 不缓存客户端取消；失败最多复用一秒。返回值由调用方只读使用。
type queryCache[T any] struct {
	mu      sync.Mutex
	entries map[string]*queryCacheEntry[T]
}

type queryCacheEntry[T any] struct {
	value   T
	err     error
	expires time.Time
	loading chan struct{}
}

func (c *queryCache[T]) load(ctx context.Context, key string, capacity int, ttl time.Duration, fetch func(context.Context) (T, error)) (T, error) {
	for {
		if err := ctx.Err(); err != nil {
			var zero T
			return zero, err
		}
		c.mu.Lock()
		if c.entries == nil {
			c.entries = make(map[string]*queryCacheEntry[T])
		}
		now := time.Now()
		if entry, ok := c.entries[key]; ok {
			if entry.loading != nil {
				wait := entry.loading
				c.mu.Unlock()
				select {
				case <-wait:
					continue
				case <-ctx.Done():
					var zero T
					return zero, ctx.Err()
				}
			}
			if now.Before(entry.expires) {
				value, err := entry.value, entry.err
				c.mu.Unlock()
				return value, err
			}
			delete(c.entries, key)
		}
		// 限制历史运行缓存的数量，不因不断访问新 runId 而持续增长。
		if len(c.entries) >= capacity {
			var oldestKey string
			var oldest *queryCacheEntry[T]
			for k, e := range c.entries {
				if e.loading == nil && (oldest == nil || e.expires.Before(oldest.expires)) {
					oldestKey, oldest = k, e
				}
			}
			if oldest != nil {
				delete(c.entries, oldestKey)
			} else {
				c.mu.Unlock()
				return fetch(ctx)
			}
		}
		entry := &queryCacheEntry[T]{loading: make(chan struct{})}
		c.entries[key] = entry
		c.mu.Unlock()
		value, err := fetch(ctx)
		c.mu.Lock()
		if ctx.Err() != nil {
			err = ctx.Err()
			delete(c.entries, key)
		} else {
			cacheFor := ttl
			if err != nil {
				cacheFor = time.Second
			}
			entry.value, entry.err, entry.expires = value, err, time.Now().Add(cacheFor)
		}
		close(entry.loading)
		entry.loading = nil
		c.mu.Unlock()
		return value, err
	}
}
