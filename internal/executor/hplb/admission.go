package hplb

import (
	"context"
	"sync"
)

type admission struct {
	mu         sync.Mutex
	max        int
	used       int
	queued     int
	byClass    map[Class]int
	classQueue map[Class]int
	classMax   map[Class]int
	notify     chan struct{}
}

func newAdmission(max int, classes map[Class]ClassConfig) *admission {
	classMax := make(map[Class]int, len(classes))
	for class, cfg := range classes {
		classMax[class] = cfg.MaxInFlight
	}
	return &admission{
		max:        max,
		classMax:   classMax,
		byClass:    make(map[Class]int),
		classQueue: make(map[Class]int),
		notify:     make(chan struct{}),
	}
}

func (a *admission) limit(class Class) int {
	if max := a.classMax[class]; max > 0 {
		return max
	}
	return a.max
}

func (a *admission) acquire(ctx context.Context, class Class) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.mu.Lock()
	a.queued++
	a.classQueue[class]++
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.queued--
		a.classQueue[class]--
		a.mu.Unlock()
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		a.mu.Lock()
		if a.used < a.max && a.byClass[class] < a.limit(class) {
			a.used++
			a.byClass[class]++
			a.mu.Unlock()
			return nil
		}
		wait := a.notify
		a.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wait:
		}
	}
}

func (a *admission) wait(ctx context.Context, class Class) error {
	for {
		a.mu.Lock()
		if a.used < a.max && a.byClass[class] < a.limit(class) {
			a.mu.Unlock()
			return nil
		}
		wait := a.notify
		a.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wait:
		}
	}
}

func (a *admission) release(class Class) {
	a.mu.Lock()
	if a.used > 0 {
		a.used--
	}
	if a.byClass[class] > 0 {
		a.byClass[class]--
	}
	close(a.notify)
	a.notify = make(chan struct{})
	a.mu.Unlock()
}

type admissionSnapshot struct {
	inFlight int
	queued   int
}

func (a *admission) snapshot() admissionSnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	return admissionSnapshot{inFlight: a.used, queued: a.queued}
}

func (a *admission) classSnapshot(class Class) admissionSnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	return admissionSnapshot{inFlight: a.byClass[class], queued: a.classQueue[class]}
}
