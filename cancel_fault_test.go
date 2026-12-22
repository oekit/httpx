package httpx

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/cloudwego/hertz/pkg/protocol"
	breaker "github.com/oekit/concurrency/breaker"
	"github.com/oekit/httpx/loadbalance"
)

// TestWithCircuitBreaker_ContextCanceledDoesNotFail 钉住熔断中间件：
// 请求执行期间返回 context.Canceled（含包装链）不得调用 Promise.Fail，
// 连续取消不能把健康依赖熔断。
func TestWithCircuitBreaker_ContextCanceledDoesNotFail(t *testing.T) {
	brk := breaker.NewBreaker("cancel-mw",
		breaker.WithConsecutiveFailures(1),
		breaker.WithForcePass(time.Hour),
	)
	c := MustNewClient("cancel-svc", WithCircuitBreaker(brk))
	defer c.Close(context.Background())
	if len(c.mw) == 0 {
		t.Fatal("breaker middleware not registered")
	}
	mw := c.mw[0]

	cancelErrs := []error{
		context.Canceled,
		fmt.Errorf("transport: %w", context.Canceled),
	}
	for i := 0; i < 4; i++ {
		for _, cancelErr := range cancelErrs {
			req, resp := protocol.AcquireRequest(), protocol.AcquireResponse()
			req.SetMethod(http.MethodGet)
			err := mw(func(context.Context, *protocol.Request, *protocol.Response) error {
				return cancelErr
			})(context.Background(), req, resp)
			protocol.ReleaseRequest(req)
			protocol.ReleaseResponse(resp)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("middleware err = %v, want errors.Is(context.Canceled)", err)
			}
		}
	}
	if state := brk.State(); state != breaker.StateClosed {
		t.Fatalf("breaker state = %v, want closed（context.Canceled 不得计失败）", state)
	}
}

// TestDoWithLBDone_ContextCanceledCallerFault 钉住 doWithLBDone：
// 调用方取消回写 DoneInfo{Err:nil, CallerFault:true}——既不按节点故障惩罚，
// 也不产生「耗时≈0」的假节点延迟样本。
func TestDoWithLBDone_ContextCanceledCallerFault(t *testing.T) {
	var (
		mu    sync.Mutex
		infos []loadbalance.DoneInfo
	)
	sel, err := loadbalance.NewSelector(loadbalance.StrategyP2C,
		loadbalance.WithDoneHook(func(_ context.Context, _ loadbalance.Node, di loadbalance.DoneInfo) {
			mu.Lock()
			infos = append(infos, di)
			mu.Unlock()
		}))
	if err != nil {
		t.Fatalf("NewSelector(p2c): %v", err)
	}
	c := MustNewClient("cancel-lb",
		WithEndpoints("http://127.0.0.1:1"),
		WithSelector(sel),
	)
	defer c.Close(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 请求发出前已取消：传输层返回 context.Canceled

	if _, _, err := c.DoDetail(ctx, http.MethodGet, "/x", nil); err == nil {
		t.Fatal("expected cancellation error")
	}

	mu.Lock()
	got := append([]loadbalance.DoneInfo(nil), infos...)
	mu.Unlock()
	if len(got) != 1 {
		t.Fatalf("done hook called %d times, want 1", len(got))
	}
	if got[0].Err != nil {
		t.Errorf("DoneInfo.Err = %v, want nil（取消不是节点故障）", got[0].Err)
	}
	if !got[0].CallerFault {
		t.Error("DoneInfo.CallerFault = false, want true（取消不得采样假延迟）")
	}
}
