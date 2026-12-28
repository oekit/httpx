package httpx

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/oekit/concurrency/breaker"
	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/registry"
)

// #452：构造期 nil 守卫必须识别 typed-nil（(*T)(nil) 装箱进接口后 != nil）。
// 本文件用「方法会解引用接收者」的假实现验证：typed-nil 与无类型 nil 同判，
// 不再构造成功后懒 panic（NNSClient / Selector / Breaker / ServiceResolver）。

type typedNilNNSClient struct{ calls int }

func (c *typedNilNNSClient) GetInstances(_ context.Context, _ string) ([]registry.Instance, error) {
	c.calls++
	return nil, nil
}

type typedNilResolver struct{ calls int }

func (r *typedNilResolver) Resolve(_ context.Context) ([]string, error) {
	r.calls++
	return []string{"http://10.0.0.1:8080"}, nil
}

type typedNilSelector struct{ picks int }

func (s *typedNilSelector) Select(_ context.Context, nodes []loadbalance.Node, _ ...loadbalance.SelectOption) (loadbalance.Node, loadbalance.DoneFunc, error) {
	s.picks++
	if len(nodes) == 0 {
		return nil, nil, loadbalance.ErrNoAvailable
	}
	return nodes[0], func(context.Context, loadbalance.DoneInfo) {}, nil
}

// typedNilBreaker 嵌入 Breaker 接口获得方法集；nil 指针装箱后即 typed-nil。
type typedNilBreaker struct{ breaker.Breaker }

func TestNewNNSResolver_TypedNilPanics(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("NewNNSResolver(typed-nil nnsClient) must panic at construction")
		}
	}()
	NewNNSResolver("svc", (*typedNilNNSClient)(nil))
}

func TestWithNNS_TypedNilReturnsConstructError(t *testing.T) {
	_, err := NewClient("svc", WithNNS("svc", (*typedNilNNSClient)(nil)))
	if err == nil {
		t.Fatal("NewClient(WithNNS(typed-nil)) must return construct error")
	}
	if !strings.Contains(err.Error(), "WithNNS") {
		t.Errorf("err = %v, want WithNNS construct error", err)
	}
}

func TestWithCircuitBreaker_TypedNilReturnsConstructError(t *testing.T) {
	_, err := NewClient("svc", WithCircuitBreaker((*typedNilBreaker)(nil)))
	if err == nil {
		t.Fatal("NewClient(WithCircuitBreaker(typed-nil)) must return construct error")
	}
	if !strings.Contains(err.Error(), "WithCircuitBreaker") {
		t.Errorf("err = %v, want WithCircuitBreaker construct error", err)
	}
}

// TestNewEndpointManager_TypedNilResolver 钉住 E3：typed-nil resolver 与无类型
// nil 同判（不启动刷新的静态 manager）——Pick 立即返回 ErrNoAvailable，而不是
// 首刷 panic 后刷新循环静默死亡、首刷信号永不关闭导致 Pick 等满 ctx。
func TestNewEndpointManager_TypedNilResolver(t *testing.T) {
	m := NewEndpointManager((*typedNilResolver)(nil), nil, time.Second)
	defer m.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, _, err := m.Pick(ctx, "")
	if !errors.Is(err, loadbalance.ErrNoAvailable) {
		t.Fatalf("Pick(typed-nil resolver manager) err = %v, want ErrNoAvailable", err)
	}
}

// TestNewEndpointManager_TypedNilSelectorFallsBackRoundRobin typed-nil selector
// 与无类型 nil 同判：回退 roundrobin，SetNodes 后 Pick 正常选中而不是裸 panic。
func TestNewEndpointManager_TypedNilSelectorFallsBackRoundRobin(t *testing.T) {
	m := NewEndpointManager(nil, (*typedNilSelector)(nil), 0)
	m.SetNodes(NodesFromEndpoints([]string{"http://10.0.0.1:8080"}))
	addr, done, err := m.Pick(context.Background(), "")
	if err != nil {
		t.Fatalf("Pick with typed-nil selector fallback err = %v", err)
	}
	if addr == "" {
		t.Fatal("Pick returned empty address, want selected node")
	}
	if done != nil {
		done(context.Background(), loadbalance.DoneInfo{})
	}
}

// TestWithSelector_TypedNilIgnored WithSelector 的 typed-nil 与无类型 nil 同判
// （忽略选项）：不得把 typed-nil 覆盖进既有 endpointManager.selector。
func TestWithSelector_TypedNilIgnored(t *testing.T) {
	c, err := NewClient("svc", WithEndpoints("http://10.0.0.1:8080"))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	WithSelector((*typedNilSelector)(nil))(c)
	if isNilInterface(c.endpointManager.selector) {
		t.Fatal("WithSelector(typed-nil) must be ignored, not overwrite selector with typed-nil")
	}
	addr, done, err := c.endpointManager.Pick(context.Background(), "")
	if err != nil || addr == "" {
		t.Fatalf("Pick after ignored typed-nil WithSelector = (%q, %v), want node", addr, err)
	}
	if done != nil {
		done(context.Background(), loadbalance.DoneInfo{})
	}
}
