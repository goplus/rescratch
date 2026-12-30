package batch

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var sizes []int
		q := New(64, time.Second, func(_ context.Context, in []int) ([]int, error) {
			sizes = append(sizes, len(in))
			for i := range in {
				in[i] *= 2
			}
			return in, nil
		})
		var wg sync.WaitGroup
		for i := range 65 {
			wg.Go(func() {
				v, e := q.Do(t.Context(), i)
				if e != nil || v != 2*i {
					t.Error(v, e, i)
				}
			})
		}
		synctest.Wait()
		if len(sizes) != 1 || sizes[0] != 64 {
			t.Fatal(sizes)
		}
		wg.Wait()
		if len(sizes) != 2 || sizes[1] != 1 {
			t.Fatal(sizes)
		}
	})
}

func TestCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan context.Context, 1)
		q := New(2, time.Second, func(ctx context.Context, in []int) ([]int, error) {
			started <- ctx
			<-ctx.Done()
			return nil, ctx.Err()
		})
		a, stopA := context.WithCancel(t.Context())
		b, stopB := context.WithCancel(t.Context())
		go q.Do(a, 1)
		go q.Do(b, 2)
		ctx := <-started
		stopA()
		synctest.Wait()
		if ctx.Err() != nil {
			t.Fatal("peer cancelled")
		}
		stopB()
		synctest.Wait()
		if ctx.Err() != context.Canceled {
			t.Fatal(ctx.Err())
		}
	})
}

func TestMissingResult(t *testing.T) {
	q := New(1, time.Second, func(context.Context, []int) ([]int, error) { return nil, nil })
	if _, err := q.Do(t.Context(), 1); err == nil {
		t.Fatal("accepted empty reply")
	}
}
