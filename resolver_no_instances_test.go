package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/registry"
)

// 本文件覆盖 #357「服务缩容到 0 永不传播」的修复面：
//
//   - 终态（空列表 + nil error，nns 契约）⇒ 清空节点快照 + 上报可分流的
//     无实例语义错误（ErrNoInstances），不再对最后一份（可能已死）的实例拨号；
//   - 瞬时故障（resolver 返回 error）⇒ 行为不变：保留缓存快照继续服务；
//   - 连续刷新失败 ⇒ 缓存快照超 stale 上界后丢弃（bounded time 的兜底）。
//
// 判据均落在「可观察行为」上（快照内容 / Pick 的错误语义 / 服务端命中数），
// 不依赖内部实现细节。

// mutableNNSClient 是可变实例列表的 NNS 客户端：模拟服务缩容到 0
// （实例列表变空）与瞬时抖动（返回 error）。
type mutableNNSClient struct {
	mu        sync.Mutex
	instances []registry.Instance
	err       error
}

func (c *mutableNNSClient) GetInstances(context.Context, string) ([]registry.Instance, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err != nil {
		return nil, c.err
	}
	return append([]registry.Instance(nil), c.instances...), nil
}

// set 切换客户端状态：insts 为实例列表（nil + err == nil = 缩容到 0），
// err 非 nil = 瞬时抖动。
func (c *mutableNNSClient) set(insts []registry.Instance, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.instances = insts
	c.err = err
}

// TestNNSResolver_EmptyInstances_IsTerminalState 钉住 nns 契约（#357）：
// 空列表 + nil error = 「当前无可用实例」的**终态**，必须原样透出，不得被
// 翻成 error——翻成 error 后 httpx 无法区分终态与瞬时故障，两者都走缓存
// 兜底，缩容到 0 永不传播。
func TestNNSResolver_EmptyInstances_IsTerminalState(t *testing.T) {
	stub := &mutableNNSClient{}
	r := NewNNSResolver("svc-a", stub)

	insts, err := r.ResolveInstances(context.Background())
	if err != nil {
		t.Fatalf("empty instances must not be an error, got %v", err)
	}
	if len(insts) != 0 {
		t.Fatalf("len(instances) = %d, want 0", len(insts))
	}

	eps, err := r.Resolve(context.Background())
	if err != nil {
		t.Fatalf("empty endpoints must not be an error, got %v", err)
	}
	if len(eps) != 0 {
		t.Fatalf("len(endpoints) = %d, want 0", len(eps))
	}
}

// newManualEndpointManager 构造「无后台刷新循环」的 EndpointManager（#427）：
// resolver 传 nil 不启动 refreshLoop（refreshInterval 仍按同一推导给出
// stale 上界），随后注入 resolver、由测试手动驱动 refreshNodes——手动推进
// 与后台首刷不再并发。
//
// 修复前相关用例直接 NewEndpointManager(resolver, nil, interval)：构造器
// 立即启动后台首刷，若它在测试改 stub（如缩容到 0）之前读到旧实例、又晚于
// 手动 refreshNodes 才落盘，会把已清空的缩容终态覆盖回旧节点（偶发、调度
// 即可触发，与 -race 无关）。
func newManualEndpointManager(resolver ServiceResolver, refreshInterval time.Duration) *EndpointManager {
	// resolver 传 nil：不启动 refreshLoop（#400 的「resolver 非 nil 时
	// refreshInterval 必须为正」校验同样满足——interval 仍传正值以推导
	// stale 上界）。
	m := NewEndpointManager(nil, nil, refreshInterval)
	m.resolver = resolver
	return m
}

// TestEndpointManager_ScaledToZero_ClearsSnapshotAndReportsNoInstances 钉住
// 缩容到 0 的传播链（#357）：快照清空 + Pick 返回可分流的 ErrNoInstances。
func TestEndpointManager_ScaledToZero_ClearsSnapshotAndReportsNoInstances(t *testing.T) {
	stub := &mutableNNSClient{instances: []registry.Instance{{IP: "10.0.0.1", Port: 8080}}}
	// 无后台刷新循环 + 手动驱动 refreshNodes（#427）：确定性推进 stub 状态，
	// 不再有在途后台首刷把缩容终态回写覆盖。
	m := newManualEndpointManager(NewNNSResolver("svc", stub), time.Hour)
	defer m.Stop()
	ctx := context.Background()

	m.refreshNodes(ctx)
	if got := m.GetNodes(); len(got) != 1 {
		t.Fatalf("first refresh: len(nodes) = %d, want 1", len(got))
	}

	// 缩容到 0：nns 侧发布空快照（空列表 + nil error）
	stub.set(nil, nil)
	m.refreshNodes(ctx)

	if got := m.GetNodes(); len(got) != 0 {
		t.Fatalf("scaled-to-zero must clear the node snapshot, got %v", nodeAddrs(got))
	}
	_, _, err := m.Pick(ctx, "/x")
	if !errors.Is(err, ErrNoInstances) {
		t.Fatalf("Pick err = %v, want ErrNoInstances（无实例语义必须可分流）", err)
	}
	// 既有分流逻辑零改动：ErrNoAvailable 判定同时成立
	if !errors.Is(err, loadbalance.ErrNoAvailable) {
		t.Fatalf("Pick err = %v, want loadbalance.ErrNoAvailable also判定", err)
	}
}

// TestEndpointManager_TransientFailure_KeepsCachedNodes 钉住瞬时抖动的行为
// 不变（#357）：resolver 报错 ⇒ 保留缓存快照（缓存降级），不进入终态。
func TestEndpointManager_TransientFailure_KeepsCachedNodes(t *testing.T) {
	stub := &mutableNNSClient{instances: []registry.Instance{{IP: "10.0.0.1", Port: 8080}}}
	// #427 同款无后台循环形态（见 newManualEndpointManager 注释）：手动驱动。
	m := newManualEndpointManager(NewNNSResolver("svc", stub), time.Hour)
	defer m.Stop()
	ctx := context.Background()

	m.refreshNodes(ctx)
	// 瞬时抖动：注册中心报错
	stub.set(nil, errors.New("nns down"))
	m.refreshNodes(ctx)

	got := m.GetNodes()
	if len(got) != 1 || got[0].Address() != "http://10.0.0.1:8080" {
		t.Fatalf("transient failure must keep cached nodes, got %v", nodeAddrs(got))
	}
	if _, _, err := m.Pick(ctx, "/x"); err != nil {
		t.Fatalf("transient failure must keep serving cached nodes, got %v", err)
	}
}

// TestEndpointManager_StaleSnapshotAgesOut 钉住 stale 上界（#357）：连续刷新
// 失败时缓存快照最多保留 staleFactor × 刷新周期，超龄丢弃 ⇒ 「服务已下线
// 但注册中心只报错」不会永远停在旧节点上。
func TestEndpointManager_StaleSnapshotAgesOut(t *testing.T) {
	const interval = 20 * time.Millisecond
	stub := &mutableNNSClient{instances: []registry.Instance{{IP: "10.0.0.1", Port: 8080}}}
	// 无后台刷新循环（#427）：interval 仍决定 stale 上界（staleFactor × interval），
	// 但刷新全由测试手动驱动，不存在在途后台写入。
	m := newManualEndpointManager(NewNNSResolver("svc", stub), interval)
	ctx := context.Background()
	defer m.Stop()

	m.refreshNodes(ctx)
	if len(m.GetNodes()) != 1 {
		t.Fatalf("first refresh: len(nodes) = %d, want 1", len(m.GetNodes()))
	}

	// 手动驱动（确定性）：stale 上界只与快照年龄有关
	stub.set(nil, errors.New("nns down"))
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		m.refreshNodes(ctx)
		if len(m.GetNodes()) == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := m.GetNodes(); len(got) != 0 {
		t.Fatalf("stale snapshot must age out, got %v", nodeAddrs(got))
	}
	if _, _, err := m.Pick(ctx, "/x"); !errors.Is(err, ErrNoInstances) {
		t.Fatalf("Pick err = %v, want ErrNoInstances after staleness", err)
	}
}

// TestClient_ScaledToZero_ReportsNoInstancesAndStopsDialing 是 #357 的端到端
// 钉子测试：服务缩容到 0 后 httpx 必须在有限时间内返回无实例语义错误，且
// **不再对已死的实例拨号**（服务端命中数不得增加）。
func TestClient_ScaledToZero_ReportsNoInstancesAndStopsDialing(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	stub := &mutableNNSClient{instances: []registry.Instance{{IP: hostOf(srv), Port: portOf(srv)}}}
	c := MustNewClient("scale-svc", WithNNS("scale-svc", stub))
	defer c.Close(context.Background())

	c.endpointManager.refreshNodes(context.Background())
	var out map[string]any
	if err := c.GetJSON(context.Background(), "/ping", &out); err != nil {
		t.Fatalf("before scale-to-zero: %v", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("hits = %d, want 1", hits.Load())
	}

	// 缩容到 0（nns 发布空快照）
	stub.set(nil, nil)
	c.endpointManager.refreshNodes(context.Background())

	err := c.GetJSON(context.Background(), "/ping", &out)
	if !errors.Is(err, ErrNoInstances) {
		t.Fatalf("err = %v, want ErrNoInstances（缩容到 0 必须是无实例语义错误）", err)
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("hits = %d, want 1（缩容到 0 后不得继续拨已死实例）", got)
	}
}

// TestClient_TransientFailure_KeepsServingCachedInstance 是 #357 的另一半
// 钉子测试：瞬时抖动 ⇒ 行为不变（缓存回退保留，请求仍打到已知实例）。
func TestClient_TransientFailure_KeepsServingCachedInstance(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	stub := &mutableNNSClient{instances: []registry.Instance{{IP: hostOf(srv), Port: portOf(srv)}}}
	c := MustNewClient("jitter-svc", WithNNS("jitter-svc", stub))
	defer c.Close(context.Background())

	c.endpointManager.refreshNodes(context.Background())
	var out map[string]any
	if err := c.GetJSON(context.Background(), "/ping", &out); err != nil {
		t.Fatalf("before jitter: %v", err)
	}

	// 瞬时抖动：注册中心报错（不是空列表）
	stub.set(nil, errors.New("nns down"))
	c.endpointManager.refreshNodes(context.Background())

	if err := c.GetJSON(context.Background(), "/ping", &out); err != nil {
		t.Fatalf("transient failure must fall back to cached instance, got %v", err)
	}
	if hits.Load() != 2 {
		t.Fatalf("hits = %d, want 2（瞬时抖动必须继续用缓存实例）", hits.Load())
	}
}

// TestClient_ScaledToZero_DoesNotFallbackToBaseURL 钉住终态不回落 baseURL
// （#357）：服务已下线时回退 baseURL 会把「服务下线」重新伪装成「拨一个死
// 地址」，终态必须以可分流的语义错误上抛。
func TestClient_ScaledToZero_DoesNotFallbackToBaseURL(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	stub := &mutableNNSClient{}
	c := MustNewClient("scale-fb-svc", WithBaseURL(srv.URL), WithNNS("scale-fb-svc", stub))
	defer c.Close(context.Background())

	c.endpointManager.refreshNodes(context.Background())

	err := c.GetJSON(context.Background(), "/ping", nil)
	if !errors.Is(err, ErrNoInstances) {
		t.Fatalf("err = %v, want ErrNoInstances（终态不得回退 baseURL）", err)
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("hits = %d, want 0（终态不得拨 baseURL）", got)
	}
}
