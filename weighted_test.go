package httpx

import (
	"context"
	"testing"
	"time"

	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/registry"
)

// stubNNSClient 测试用 NNS 客户端（复用自集成测试）。

// TestInstanceResolver_WeightPropagation 钉住权重贯通语义：
// NNSResolver（实现 InstanceResolver）+ 加权 Selector 时，注册中心配置的
// 实例权重真实生效。v0.3.x 曾把实例压平成字符串导致加权策略名存实亡，
// 本测试防止回归。
func TestInstanceResolver_WeightPropagation(t *testing.T) {
	stub := &stubNNSClient{instances: []registry.Instance{
		{Service: "svc-a", IP: "10.0.0.1", Port: 8080, Weight: 9},
		{Service: "svc-a", IP: "10.0.0.2", Port: 8080, Weight: 1},
	}}
	r := NewNNSResolver("svc-a", stub)

	sel, err := loadbalance.NewSelector(loadbalance.StrategyWeighted)
	if err != nil {
		t.Fatal(err)
	}
	// #400 起 resolver 非 nil 时 refreshInterval 必须为正（构造期 panic 挡
	// 「静默不刷新面」）；测试改为「长周期 + 手动驱动 refreshNodes」的确定性
	// 形态（静态 stub 下首轮后台刷新与手动刷新结果一致，Stop 兜底）。
	m := NewEndpointManager(r, sel, time.Hour)
	defer m.Stop()
	m.refreshNodes(context.Background())

	ctx := context.Background()
	const picks = 2000
	heavy := 0
	for i := 0; i < picks; i++ {
		addr, done, err := m.Pick(ctx, "/api")
		if err != nil {
			t.Fatalf("Pick: %v", err)
		}
		done(ctx, loadbalance.DoneInfo{})
		switch addr {
		case "http://10.0.0.1:8080":
			heavy++
		case "http://10.0.0.2:8080":
		default:
			t.Fatalf("unexpected endpoint %q", addr)
		}
	}
	// 期望 ~90%（9/10）；2000 次采样 3σ ≈ 2%，容忍 ±5%
	ratio := float64(heavy) / picks
	if ratio < 0.85 || ratio > 0.95 {
		t.Fatalf("expected heavy instance ratio ~0.90, got %.3f (%d/%d)", ratio, heavy, picks)
	}
}

// TestStaticResolver_EqualWeightFallback 等权回归：resolver 不实现
// InstanceResolver（StaticResolver）时保持等权语义。
func TestStaticResolver_EqualWeightFallback(t *testing.T) {
	r := NewStaticResolver([]string{"http://10.0.0.1:8080", "http://10.0.0.2:8080"})
	sel, _ := loadbalance.NewSelector(loadbalance.StrategyWeighted)
	// #400 同款确定性形态（见 WeightPropagation 用例注释）：长周期 + 手动驱动。
	m := NewEndpointManager(r, sel, time.Hour)
	defer m.Stop()
	m.refreshNodes(context.Background())

	ctx := context.Background()
	const picks = 2000
	first := 0
	for i := 0; i < picks; i++ {
		addr, _, err := m.Pick(ctx, "/api")
		if err != nil {
			t.Fatal(err)
		}
		if addr == "http://10.0.0.1:8080" {
			first++
		}
	}
	ratio := float64(first) / picks
	if ratio < 0.43 || ratio > 0.57 {
		t.Fatalf("expected ~0.50 ratio for equal weights, got %.3f", ratio)
	}
}

// TestNNSResolver_ResolveInstances 验证实例视图的地址与权重映射。
func TestNNSResolver_ResolveInstances(t *testing.T) {
	stub := &stubNNSClient{instances: []registry.Instance{
		{Service: "svc-a", IP: "10.0.0.1", Port: 8080, Weight: 9},
		{Service: "svc-a", IP: "10.0.0.2", Port: 8080, Weight: 1},
	}}
	r := NewNNSResolver("svc-a", stub)
	got, err := r.ResolveInstances(context.Background())
	if err != nil {
		t.Fatalf("ResolveInstances: %v", err)
	}
	if len(got) != 2 || got[0].Weight != 9 || got[1].Weight != 1 {
		t.Fatalf("unexpected instances: %+v", got)
	}

	nodes := SelectorNodes(got)
	if nodes[0].Address() != "http://10.0.0.1:8080" || nodes[0].Weight() != 9 {
		t.Fatalf("SelectorNodes mapping broken: %+v", nodes[0])
	}
	if nodes[0].ServiceName() != "svc-a" {
		t.Fatalf("service name mapping broken: %q", nodes[0].ServiceName())
	}
}

// TestSelectorNodes_MetadataMapping 验证元数据贯通（WithFilter 数据源）。
func TestSelectorNodes_MetadataMapping(t *testing.T) {
	insts := []registry.Instance{
		{Service: "svc", IP: "10.0.0.1", Port: 8080, Weight: 5, Metadata: map[string]string{"cluster": "blue"}},
	}
	nodes := SelectorNodes(insts)
	if nodes[0].Metadata()["cluster"] != "blue" {
		t.Fatalf("metadata not propagated: %+v", nodes[0].Metadata())
	}
}

// TestSelectorNodes_WeightNormalize 钉住权重归一（#266）：SelectorNodes 的
// 权重闭包经 sdbridge.WeightOrDefault 三级回填——正数原值透传，0/负数回填
// registry.DefaultInstanceWeight，与 kitex/hertz convert 消费面同单源。
// 修复前 raw Weight 直传，weightedSelector 把 <=0 视为 1，混合技术栈下
// 流量分布不一致（kitex/hertz 每实例 10 份、httpx 每实例 1 份）。
func TestSelectorNodes_WeightNormalize(t *testing.T) {
	insts := []registry.Instance{
		{Service: "svc", IP: "10.0.0.1", Port: 8080, Weight: 7},
		{Service: "svc", IP: "10.0.0.2", Port: 8080},
		{Service: "svc", IP: "10.0.0.3", Port: 8080, Weight: -3},
	}
	nodes := SelectorNodes(insts)
	// 三档断言：正数透传；零值（漏配典型形态，registry.Instance 零值写法
	// 不带 Weight）与负数均回填 DefaultInstanceWeight。
	want := []float64{7, registry.DefaultInstanceWeight, registry.DefaultInstanceWeight}
	for i, w := range want {
		if got := nodes[i].Weight(); got != w {
			t.Errorf("node[%d].Weight() = %v, want %v", i, got, w)
		}
	}
}
