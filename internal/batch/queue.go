// Package batch coalesces concurrent calls without a resident background worker.
package batch

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

type call[I, O any] struct {
	ctx   context.Context
	input I
	done  chan result[O]
}
type result[O any] struct {
	value O
	err   error
}

type Queue[I, O any] struct {
	mu      sync.Mutex
	pending []call[I, O]
	timer   *time.Timer
	send    func(context.Context, []I) ([]O, error)
	limit   int
	wait    time.Duration
}

func New[I, O any](limit int, wait time.Duration, send func(context.Context, []I) ([]O, error)) *Queue[I, O] {
	return &Queue[I, O]{limit: limit, wait: wait, send: send}
}

func (q *Queue[I, O]) Do(ctx context.Context, in I) (O, error) {
	var zero O
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	c := call[I, O]{ctx, in, make(chan result[O], 1)}
	q.mu.Lock()
	q.pending = append(q.pending, c)
	if len(q.pending) == 1 {
		var timer *time.Timer
		timer = time.AfterFunc(q.wait, func() {
			q.mu.Lock()
			if q.timer != timer {
				q.mu.Unlock()
				return
			}
			items := q.take()
			q.mu.Unlock()
			q.flush(items)
		})
		q.timer = timer
	}
	if len(q.pending) >= q.limit {
		q.timer.Stop()
		items := q.take()
		go q.flush(items)
	}
	q.mu.Unlock()
	select {
	case r := <-c.done:
		return r.value, r.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func (q *Queue[I, O]) take() []call[I, O] {
	items := q.pending
	q.pending = nil
	q.timer = nil
	return items
}

func (q *Queue[I, O]) flush(items []call[I, O]) {
	active := items[:0]
	var inputs []I
	for _, c := range items {
		if c.ctx.Err() == nil {
			active = append(active, c)
			inputs = append(inputs, c.input)
		}
	}
	if len(active) == 0 {
		return
	}
	// One cancelled member must not abort an unrelated upload.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var left atomic.Int32
	left.Store(int32(len(active)))
	for _, c := range active {
		stop := context.AfterFunc(c.ctx, func() {
			if left.Add(-1) == 0 {
				cancel()
			}
		})
		defer stop()
	}
	values, err := q.send(ctx, inputs)
	if err == nil && len(values) != len(active) {
		err = errors.New("unexpected batch response length")
	}
	for i, c := range active {
		var r result[O]
		r.err = err
		if err == nil {
			r.value = values[i]
		}
		c.done <- r
	}
}
