package collect

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

// 占满上传位时，下一份正文可下载，命中缓存的作品也能完成查重。
func TestAssetStagesIndependent(t *testing.T) {
	up := newParallelUpstream(t, 3, 0)
	srv := httptest.NewTLSServer(up.handler(t))
	defer srv.Close()
	a := &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}
	w := Worker{collector: up.collector(srv, a, nil), AssetCheckWorkers: 1, AssetUploadWorkers: 1}
	w.ApplyExecutorLimits(0, 2)
	c := w.collector
	if cap(c.bodySlots) != 3 || cap(c.uploadSlots) != 1 || cap(c.checkSlots) != 1 {
		t.Fatal("stage limits")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	c.uploadSlots <- struct{}{}
	done := make(chan error, 3)
	for _, name := range up.names {
		go func() {
			_, _, err := c.asset(ctx, scratch.RequestKey{Project: parallelProject}, "repo", name, nil)
			done <- err
		}()
	}
	for len(c.bodySlots) != 3 || len(c.assetSlots) != 0 || up.hit(up.names[0])+up.hit(up.names[1])+up.hit(up.names[2]) != 3 {
		if ctx.Err() != nil {
			t.Fatal("downloads blocked by upload")
		}
		time.Sleep(time.Millisecond)
	}
	const cached = "00000000000000000000000000000000"
	a.mu.Lock()
	a.md5[cached] = objectOf([]byte("cached"))
	a.mu.Unlock()
	obj, _, err := c.asset(ctx, scratch.RequestKey{}, "repo", cached+".png", nil)
	if err != nil || obj.SHA256 == "" {
		t.Fatal(obj, err)
	}
	cancel()
	for range 3 {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	<-c.uploadSlots
	if len(c.bodySlots)+len(c.checkSlots)+len(c.assetSlots)+len(c.uploadSlots) != 0 {
		t.Fatal("leaked stage slot")
	}
	obj, _, err = c.asset(t.Context(), scratch.RequestKey{Project: parallelProject}, "repo", up.names[0], nil)
	if err != nil || obj.SHA256 == "" {
		t.Fatal(obj, err)
	}
}

func TestAssetBufferBudget(t *testing.T) {
	up := newParallelUpstream(t, 2, 0)
	srv := httptest.NewTLSServer(up.handler(t))
	defer srv.Close()
	a := &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}
	const budget = 1 << 20
	w := Worker{collector: up.collector(srv, a, nil), AssetBufferBytes: budget}
	w.ApplyExecutorLimits(0, 2)
	c := w.collector
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for range cap(c.uploadSlots) {
		c.uploadSlots <- struct{}{}
	}
	done := make(chan error, 2)
	start := func(name string) {
		go func() {
			_, _, err := c.asset(ctx, scratch.RequestKey{Project: parallelProject}, "repo", name, nil)
			done <- err
		}()
	}
	start(up.names[0])
	for up.hit(up.names[0]) == 0 || len(c.assetSlots) > 0 {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	// 第一份正文等待上传时只占实际大小，下一份仍须预留完整下载预算。
	spare := int64(budget - len(up.data[up.names[0]]))
	if err := c.bodyBytes.Acquire(ctx, spare); err != nil {
		t.Fatal(err)
	}
	if c.bodyBytes.TryAcquire(1) {
		t.Fatal("upload body not accounted for")
	}
	c.bodyBytes.Release(spare)
	start(up.names[1])
	for len(c.bodySlots) != 2 {
		if ctx.Err() != nil {
			t.Fatal(ctx.Err())
		}
		time.Sleep(time.Millisecond)
	}
	if up.hit(up.names[1]) != 0 {
		t.Fatal("download bypassed byte limit")
	}
	cancel()
	for range 2 {
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	if !c.bodyBytes.TryAcquire(budget) {
		t.Fatal("leaked byte budget")
	}
	c.bodyBytes.Release(budget)
}
