package httpx

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/metrics"
	prom "github.com/prometheus/client_golang/prometheus"
)

// TestWithMetrics_TypedNilRegistryFallsBack 回归 #466：WithMetrics 的
// registry 参数是接口（prom.Registerer），typed-nil（(*prom.Registry)(nil)
// 装箱进接口）恒 != nil，旧实现裸 reg == nil 判定绕过 #181「nil 回退
// metrics.Registry」语义，随后在注册点以裸 runtime panic 收场（构造期非
// 受控失败）。typed-nil 必须与 untyped nil 同判（isNilInterface 单源）：
// 走回退语义落到平台 registry，而不是 panic 或注册失败。
func TestWithMetrics_TypedNilRegistryFallsBack(t *testing.T) {
	const ns = "typednil_probe466"
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("WithMetrics(typed-nil *prom.Registry) 构造期 panic = %v，want 回退 metrics.Registry", r)
		}
	}()
	c, err := NewClient("svc",
		WithBaseURL("http://127.0.0.1:1"),
		WithMetrics((*prom.Registry)(nil), ns))
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer c.Close(context.Background())

	c.metrics.recordRequestEnd("svc", "tgt", "GET", "200", 10*time.Millisecond)
	if !gatherHasPrefix(metrics.Registry, ns+"_") {
		t.Error("typed-nil registry fallback must land in metrics.Registry (platform-visible, 同 untyped nil)")
	}
	if gatherHasPrefix(prom.DefaultGatherer, ns+"_") {
		t.Error("typed-nil registry fallback must NOT land in prom.DefaultRegisterer")
	}

	// 对照：真实 registry 仍写进显式 registry（typed-nil 修复不误伤显式路径）。
	realReg := prom.NewRegistry()
	const realNS = "typednil_real466"
	c2, err := NewClient("svc2",
		WithBaseURL("http://127.0.0.1:1"),
		WithMetrics(realReg, realNS))
	if err != nil {
		t.Fatalf("NewClient(real registry): %v", err)
	}
	defer c2.Close(context.Background())
	c2.metrics.recordRequestEnd("svc2", "tgt", "GET", "200", 10*time.Millisecond)
	if !gatherHasPrefix(realReg, realNS+"_") {
		t.Error("explicit real registry must receive metrics")
	}
	if gatherHasPrefix(metrics.Registry, realNS+"_") {
		t.Error("explicit real registry must not leak into metrics.Registry")
	}
}
