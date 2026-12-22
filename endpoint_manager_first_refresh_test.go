package httpx

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/oekit/httpx/loadbalance"
)

// blockingResolver 首次 Resolve 阻塞直到 release（或刷新循环 ctx 取消），
// 用于钉住动态 EndpointManager 首刷未完成窗口的 Pick 等待语义。
type blockingResolver struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
	result  []string
}

func newBlockingResolver(endpoints ...string) *blockingResolver {
	return &blockingResolver{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		result:  endpoints,
	}
}

func (r *blockingResolver) Resolve(ctx context.Context) ([]string, error) {
	r.once.Do(func() { close(r.entered) })
	select {
	case <-r.release:
		return r.result, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// TestEndpointManager_PickWaitsFirstRefresh_ShortCtxDeadlineExceeded 回归：
// 动态 manager 构造后立即请求、首轮异步刷新尚未完成且节点为空时，Pick 必须
// 按 ctx 等待首刷——短 ctx 应返回 context.DeadlineExceeded，而不是立刻返回
// loadbalance.ErrNoAvailable（旧行为偶发失败根因）。
func TestEndpointManager_PickWaitsFirstRefresh_ShortCtxDeadlineExceeded(t *testing.T) {
	r := newBlockingResolver("http://10.0.0.1:8080")
	m := NewEndpointManager(r, nil, time.Hour)
	defer m.Stop()
	select {
	case <-r.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("resolver first refresh never started")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err := m.Pick(ctx, "/x")
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Pick err = %v, want context.DeadlineExceeded（首刷未完成应按 ctx 等待）", err)
	}
	if errors.Is(err, loadbalance.ErrNoAvailable) {
		t.Fatalf("Pick err = %v must not be ErrNoAvailable while first refresh is pending", err)
	}
	if elapsed < 40*time.Millisecond {
		t.Fatalf("Pick returned after %s, want it to wait for first refresh/ctx", elapsed)
	}

	// 放行首刷：后续 Pick（无 deadline）应等到首刷完成并拿到节点。
	close(r.release)
	addr, done, err := m.Pick(context.Background(), "/x")
	if err != nil {
		t.Fatalf("Pick after first refresh: %v", err)
	}
	if addr != "http://10.0.0.1:8080" {
		t.Fatalf("addr = %q, want http://10.0.0.1:8080", addr)
	}
	if done == nil {
		t.Fatal("done func = nil, want non-nil")
	}
}

// TestEndpointManager_SetNodes_TerminatesFirstRefreshWait 保留 SetNodes 既有
// 行为：显式注入/清空节点即当前可信视图，不得再挂等异步首刷。
func TestEndpointManager_SetNodes_TerminatesFirstRefreshWait(t *testing.T) {
	r := newBlockingResolver("http://10.0.0.1:8080")
	m := NewEndpointManager(r, nil, time.Hour)
	defer m.Stop()
	select {
	case <-r.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("resolver first refresh never started")
	}

	m.SetNodes(nil) // 显式清空：立即给出 ErrNoAvailable，不等待阻塞首刷
	_, _, err := m.Pick(context.Background(), "/x")
	if !errors.Is(err, loadbalance.ErrNoAvailable) {
		t.Fatalf("Pick after SetNodes(nil) err = %v, want ErrNoAvailable", err)
	}
}
