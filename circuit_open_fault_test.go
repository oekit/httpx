package httpx

import (
	"context"
	"errors"
	"sync"
	"testing"

	breaker "github.com/oekit/concurrency/breaker"
	"github.com/oekit/httpx/loadbalance"
)

// alwaysOpenBreaker 恒拒绝的熔断器（模拟熔断 open 期风暴）。
type alwaysOpenBreaker struct{}

func (alwaysOpenBreaker) Name() string { return "always-open" }
func (alwaysOpenBreaker) Allow(context.Context) (breaker.Promise, error) {
	return nil, breaker.ErrCircuitOpen
}
func (alwaysOpenBreaker) Do(context.Context, func() error) error { return breaker.ErrCircuitOpen }
func (alwaysOpenBreaker) DoWithAcceptable(context.Context, func() error, func(error) bool) error {
	return breaker.ErrCircuitOpen
}
func (alwaysOpenBreaker) DoWithFallback(context.Context, func() error, func(error) bool, func(error) error) error {
	return breaker.ErrCircuitOpen
}
func (alwaysOpenBreaker) State() breaker.State { return breaker.StateOpen }

// TestCircuitOpenRejection_CallerFaultDoneInfo 回归（#422）：熔断拒绝发生在
// Select 之后、请求发出之前（节点零触达），DoneInfo 必须以
// {Err:nil, CallerFault:true} 回写——此前只有 context.Canceled 做归属归一，
// ErrCircuitOpen 以非 nil Err 回写，p2c 对碰巧被选中的健康节点记 1s EWMA
// 惩罚，熔断风暴期间 LB 统计被客户端自身拒绝信号打脏。
func TestCircuitOpenRejection_CallerFaultDoneInfo(t *testing.T) {
	var (
		mu          sync.Mutex
		penalized   int
		callerFault int
		total       int
	)
	hook := func(_ context.Context, _ loadbalance.Node, di loadbalance.DoneInfo) {
		mu.Lock()
		defer mu.Unlock()
		total++
		if di.Err != nil {
			penalized++
		}
		if di.CallerFault {
			callerFault++
		}
	}
	p2c, err := loadbalance.NewSelector(loadbalance.StrategyP2C, loadbalance.WithDoneHook(hook))
	if err != nil {
		t.Fatalf("NewSelector: %v", err)
	}

	c, err := NewClient("breaker-lb",
		WithEndpoints("http://127.0.0.1:1", "http://127.0.0.1:2"),
		WithSelector(p2c),
		WithCircuitBreaker(alwaysOpenBreaker{}),
	)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close(context.Background())

	const n = 20
	rejected := 0
	for i := 0; i < n; i++ {
		err := c.GetJSON(context.Background(), "/x", nil)
		if errors.Is(err, ErrCircuitOpen) {
			rejected++
		}
	}
	if rejected != n {
		t.Fatalf("rejected = %d, want %d（熔断器应拒绝全部请求）", rejected, n)
	}

	mu.Lock()
	defer mu.Unlock()
	if total != n {
		t.Fatalf("done hook calls = %d, want %d", total, n)
	}
	if penalized != 0 {
		t.Fatalf("done Err!=nil（节点故障惩罚）次数 = %d, want 0（#422）", penalized)
	}
	if callerFault != n {
		t.Fatalf("CallerFault=true 次数 = %d, want %d（#422）", callerFault, n)
	}
}
