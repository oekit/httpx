package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	breaker "github.com/oekit/concurrency/breaker"
	"github.com/oekit/httpx/loadbalance"
	"github.com/prometheus/client_golang/prometheus"
)

func TestNewClient_DefaultTimeout(t *testing.T) {
	c := MustNewClient("test")
	if c.client == nil {
		t.Error("expected non-nil client")
	}
	if c.service != "test" {
		t.Errorf("expected service 'test', got %q", c.service)
	}
}

// TestNewClient_ConstructErrorExplicitReturn 回归（#83）：构造失败显式返回
// error 而非 panic——与家族 gormx.Open / core/config.LoadFile 的「错误显式
// 返回」契约一致。此处直接经构造期错误管道注入错误（构造期冲突的端到端
// 路径见 #89 的互斥测试）。
func TestNewClient_ConstructErrorExplicitReturn(t *testing.T) {
	c, err := NewClient("svc", func(c *Client) {
		c.setConstructErr(errors.New("construct boom"))
	})
	if err == nil {
		t.Fatal("expected explicit error, got nil")
	}
	if c != nil {
		t.Errorf("expected nil client on error, got %v", c)
	}
	if err.Error() != "construct boom" {
		t.Errorf("expected injected error message, got %q", err.Error())
	}
}

// TestMustNewClient_PanicsOnConstructError 回归（#83）：MustNewClient 在构造
// 失败时 panic 且携带完整错误——确认构造参数静态合法场景的一行迁移路径。
func TestMustNewClient_PanicsOnConstructError(t *testing.T) {
	defer func() {
		r := recover()
		if r == nil {
			t.Fatal("expected panic, got none")
		}
		err, ok := r.(error)
		if !ok {
			t.Fatalf("panic value should be error, got %T", r)
		}
		if err.Error() != "construct boom" {
			t.Errorf("expected injected error message, got %q", err.Error())
		}
	}()
	MustNewClient("svc", func(c *Client) {
		c.setConstructErr(errors.New("construct boom"))
	})
}

func TestWithBaseURL(t *testing.T) {
	c := MustNewClient("test", WithBaseURL("http://example.com"))
	if c.baseURL != "http://example.com" {
		t.Errorf("expected 'http://example.com', got %q", c.baseURL)
	}
}

func TestWithTimeout(t *testing.T) {
	c := MustNewClient("test", WithTimeout(5*time.Second))
	if c.client == nil {
		t.Error("expected non-nil client")
	}
}

// TestWithTimeout_CoversDialAndRead 回归（#90/#92）：WithTimeout 的超时预算
// 必须同时落到拨号与读两个阶段——修复前仅设 ReadTimeout，拨号沿用 hertz
// 默认 30s：WithTimeout(100ms) 对不可达主机的请求仍可挂 30s，配置
// 「timeout=3s」的排障方向从第一步就错。
func TestWithTimeout_CoversDialAndRead(t *testing.T) {
	const budget = 1200 * time.Millisecond
	c := MustNewClient("test", WithTimeout(budget))
	opts := c.Hertz().GetOptions()
	if got := opts.DialTimeout; got != budget {
		t.Errorf("DialTimeout = %v, want %v（拨号不受 WithTimeout 控制）", got, budget)
	}
	if got := opts.ReadTimeout; got != budget {
		t.Errorf("ReadTimeout = %v, want %v", got, budget)
	}
}

// TestWithTimeout_DefaultsKeptWithoutOption 未设置 WithTimeout 时保持
// hertz 默认 30s 拨号/读超时（缺省行为不因语义补全漂移）。
func TestWithTimeout_DefaultsKeptWithoutOption(t *testing.T) {
	c := MustNewClient("test")
	opts := c.Hertz().GetOptions()
	if got := opts.DialTimeout; got != 30*time.Second {
		t.Errorf("default DialTimeout = %v, want 30s", got)
	}
	if got := opts.ReadTimeout; got != 30*time.Second {
		t.Errorf("default ReadTimeout = %v, want 30s", got)
	}
}

// TestNewClient_DefaultWriteTimeout 回归（#400）：NewClient 缺省补写超时 30s
// ——此前只设拨号/读 30s，hertz 的 WriteTimeout 零值语义 = 不限，慢接收端下
// 写操作可无限期挂住（读有硬顶、写没有的超时面不对称）。缺省三段对称。
func TestNewClient_DefaultWriteTimeout(t *testing.T) {
	c := MustNewClient("test")
	if got := c.Hertz().GetOptions().WriteTimeout; got != 30*time.Second {
		t.Errorf("default WriteTimeout = %v, want 30s (#400: hertz zero value means unlimited)", got)
	}
}

// TestWithWriteTimeout_Lands 钉住 #400 一等入口：显式值落位且覆盖缺省
// （缺省段在前、显式在后，hertz 末位生效）；与 WithTimeout 互不覆盖——
// WithTimeout 只落拨号/读，写相独立。
func TestWithWriteTimeout_Lands(t *testing.T) {
	c := MustNewClient("test", WithWriteTimeout(5*time.Second))
	if got := c.Hertz().GetOptions().WriteTimeout; got != 5*time.Second {
		t.Errorf("WriteTimeout = %v, want 5s (#400)", got)
	}

	// 与 WithTimeout 组合：拨号/读落 3s，写落显式值（独立旋钮）
	c2 := MustNewClient("test", WithTimeout(3*time.Second), WithWriteTimeout(8*time.Second))
	opts := c2.Hertz().GetOptions()
	if opts.DialTimeout != 3*time.Second || opts.ReadTimeout != 3*time.Second {
		t.Errorf("dial=%v read=%v, want both 3s (WithTimeout scope unchanged)", opts.DialTimeout, opts.ReadTimeout)
	}
	if opts.WriteTimeout != 8*time.Second {
		t.Errorf("WriteTimeout = %v, want 8s (independent knob)", opts.WriteTimeout)
	}

	// 仅 WithTimeout：写相保持缺省 30s（语义族边界不变）
	c3 := MustNewClient("test", WithTimeout(3*time.Second))
	if got := c3.Hertz().GetOptions().WriteTimeout; got != 30*time.Second {
		t.Errorf("WriteTimeout = %v, want default 30s when only WithTimeout is set", got)
	}
}

// TestWithWriteTimeout_NonPositiveRejected 回归（#169/#400 同律）：负值/零按
// net 包契约「negative or zero means no timeout」会把写超时静默退化为无限
// 等待——构造期 fail-fast（#83 constructErr 口径），文案指向逃生舱。
func TestWithWriteTimeout_NonPositiveRejected(t *testing.T) {
	for _, d := range []time.Duration{-1, -time.Second, 0} {
		c, err := NewClient("svc", WithWriteTimeout(d))
		if err == nil {
			if c != nil {
				c.Close(context.Background())
			}
			t.Errorf("WithWriteTimeout(%v) = nil error, want construct error (#400)", d)
			continue
		}
		if !strings.Contains(err.Error(), "d must be > 0") {
			t.Errorf("WithWriteTimeout(%v) error = %v, want guidance message", d, err)
		}
		if !strings.Contains(err.Error(), "WithHertzOption") {
			t.Errorf("WithWriteTimeout(%v) error = %v, want escape-hatch pointer (WithHertzOption)", d, err)
		}
	}
	// 非法值不得部分装配：报错后 hzOpts 无该选项
	c := &Client{}
	WithWriteTimeout(-1)(c)
	if len(c.hzOpts) != 0 {
		t.Errorf("WithWriteTimeout(-1) appended %d hertz options before failing, want 0", len(c.hzOpts))
	}
}

func TestWithBearerToken(t *testing.T) {
	c := MustNewClient("test", WithBearerToken("my-token"))
	if c.client == nil {
		t.Error("expected non-nil client")
	}
}

func TestWithCircuitBreaker(t *testing.T) {
	c := MustNewClient("test", WithCircuitBreaker(breaker.NewBreaker("cb-test")))
	if c.client == nil {
		t.Error("expected non-nil client")
	}
	if !c.hasBreaker {
		t.Error("expected hasBreaker=true after WithCircuitBreaker")
	}
}

// TestWithCircuitBreaker_NilBreakerFailsFast 构造期非法值 fail-fast（#169 同
// 口径）：nil breaker 使 NewClient 显式返回 error，不静默装配。
func TestWithCircuitBreaker_NilBreakerFailsFast(t *testing.T) {
	if _, err := NewClient("test", WithCircuitBreaker(nil)); err == nil {
		t.Fatal("expected construct error for nil breaker, got nil")
	}
}

func TestServiceError_Error(t *testing.T) {
	e := &ServiceError{
		Service: "moyu",
		Action:  "GET /api",
		Code:    500,
		Message: "internal error",
	}
	expected := "moyu: GET /api failed: internal error (status 500)"
	if e.Error() != expected {
		t.Errorf("expected %q, got %q", expected, e.Error())
	}
}

func TestErrCircuitOpen(t *testing.T) {
	if ErrCircuitOpen == nil {
		t.Error("expected non-nil ErrCircuitOpen")
	}
}

func TestStatusCodeStr(t *testing.T) {
	if statusCodeStr(200) != "200" {
		t.Errorf("expected '200', got %q", statusCodeStr(200))
	}
	if statusCodeStr(0) != "0" {
		t.Errorf("expected '0', got %q", statusCodeStr(0))
	}
}

func TestHandleResponse_Success(t *testing.T) {
	// We cannot easily test with real hertz Response, but we can test the error type
	var err error = &ServiceError{
		Service: "test",
		Action:  "GET /",
		Code:    404,
		Message: "not found",
	}

	var svcErr *ServiceError
	if !errors.As(err, &svcErr) {
		t.Error("expected errors.As to work")
	}
	if svcErr.Code != 404 {
		t.Errorf("expected 404, got %d", svcErr.Code)
	}
}

func TestNewClient_WithMetrics(t *testing.T) {
	c := MustNewClient("test", WithMetrics(nil, "test_ns"))
	if c.metrics == nil {
		t.Error("expected non-nil metrics")
	}
}

// TestNewClient_WithMetrics_DuplicateRegistration 回归：同一 Registry +
// namespace 创建第二个 Client 时 MustRegister 遇同名 collector 直接 panic
// （一个服务调多个上游是真实场景）。钉住：复用既有 collector，不 panic，
// 且第二个 Client 的指标写入同一 collector。
func TestNewClient_WithMetrics_DuplicateRegistration(t *testing.T) {
	reg := prometheus.NewRegistry()
	m1 := newClientMetrics(reg, "dup_ns")
	m2 := newClientMetrics(reg, "dup_ns") // 修复前此处 panic

	m1.recordRequestEnd("svc", "t1", "GET", "200", 10*time.Millisecond)
	m2.recordRequestEnd("svc", "t2", "GET", "200", 10*time.Millisecond)

	gathered, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	var total float64
	for _, mf := range gathered {
		if mf.GetName() == "dup_ns_requests_total" {
			for _, m := range mf.GetMetric() {
				total += m.GetCounter().GetValue()
			}
		}
	}
	if total != 2 {
		t.Errorf("both clients should record into the reused collector, got total=%v, want 2", total)
	}
}

func TestWithTarget(t *testing.T) {
	c := MustNewClient("test", WithTarget("user-service"))
	if got := c.targetLabel(); got != "user-service" {
		t.Errorf("expected target 'user-service', got %q", got)
	}
}

func TestSetTarget(t *testing.T) {
	c := MustNewClient("test")
	if got := c.targetLabel(); got != defaultTargetLabel {
		t.Errorf("expected empty initial target (%q), got %q", defaultTargetLabel, got)
	}
	c.SetTarget("order-service")
	if got := c.targetLabel(); got != "order-service" {
		t.Errorf("expected target 'order-service' after SetTarget, got %q", got)
	}
}

func TestRecordMetrics_DefaultTarget(t *testing.T) {
	// 未设置 target 时，metrics 应聚到 defaultTargetLabel 避免高基数。
	reg := prometheus.NewRegistry()
	cm := newClientMetrics(reg, "test_default")
	cm.recordRequestEnd("svc", "", "GET", "200", 100*time.Millisecond)

	gathered, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range gathered {
		for _, m := range mf.Metric {
			for _, lp := range m.Label {
				if lp.GetName() == "target" && lp.GetValue() != defaultTargetLabel {
					t.Errorf("expected target label %q, got %q", defaultTargetLabel, lp.GetValue())
				}
			}
		}
	}
}

func TestUploadFile_NotPanic(t *testing.T) {
	// Just verify the method exists and the client can be created
	c := MustNewClient("test")
	if c == nil {
		t.Error("expected non-nil client")
	}
}

func TestClient_Hertz(t *testing.T) {
	c := MustNewClient("test")
	if c.Hertz() == nil {
		t.Error("expected non-nil hertz client")
	}
}

func TestGetJSON_NilRequest(t *testing.T) {
	// Hertz client requires non-nil context. Verify cancelled context returns error without panic.
	c := MustNewClient("test", WithBaseURL("http://localhost:1"))
	// This will fail with cancelled context error, but should not panic
	// Hertz client requires non-nil context (same as net/http).
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = c.GetJSON(
		ctx, "/test", nil)
}

func TestNewClient_ComposedOptions(t *testing.T) {
	c := MustNewClient("test",
		WithBaseURL("http://example.com"),
		WithTimeout(10*time.Second),
		WithBearerToken("token"),
		WithMetrics(nil, "ns"),
	)
	if c == nil {
		t.Fatal("expected non-nil client")
	}
	if c.baseURL != "http://example.com" {
		t.Errorf("expected baseURL set")
	}
	if c.metrics == nil {
		t.Error("expected metrics set")
	}
}

// Ensure the correct HTTP methods are available
func TestHTTPMethodsExist(t *testing.T) {
	c := MustNewClient("test")
	// These should compile (method existence check)
	_ = c.GetJSON
	_ = c.PostJSON
	_ = c.DoJSON
	_ = c.DoRaw
	_ = c.UploadFile
	_ = c.UploadBytes
	_ = c.Hertz
}

// TestWithCircuitBreaker_UserStateChangeHandlerFires 钉住实例注入形态下的
// 用户回调接线：熔断器实例归调用方所有，用户在构造期注册的状态迁移回调
// （WithBreakerStateChangeHandler）经真实迁移（closed→open）验证存活——
// 旧 gobreaker.Settings.OnStateChange 的迁移形态。
func TestWithCircuitBreaker_UserStateChangeHandlerFires(t *testing.T) {
	var stateChanged atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	brk := breaker.NewBreaker("cb-user-handler",
		breaker.WithConsecutiveFailures(1),
		breaker.WithBreakerStateChangeHandler(func(name string, from, to breaker.State) {
			stateChanged.Store(true)
		}))
	c := MustNewClient("test", WithBaseURL(srv.URL), WithCircuitBreaker(brk))
	defer c.Close(context.Background())

	var out map[string]any
	_ = c.GetJSON(context.Background(), "/x", &out) // 500 计一次失败 → 触发 closed→open
	if !stateChanged.Load() {
		t.Fatal("expected user-registered state change handler to fire on closed→open")
	}
}

func TestWithTLSSkipVerify(t *testing.T) {
	c := MustNewClient("test", WithTLSSkipVerify())
	if c == nil {
		t.Error("expected non-nil client")
	}
}

func TestWithBasicAuth(t *testing.T) {
	c := MustNewClient("test", WithBasicAuth("user", "pass"))
	if c == nil {
		t.Error("expected non-nil client")
	}
}

func TestServiceError_Fields(t *testing.T) {
	e := &ServiceError{
		Service: "svc",
		Action:  "GET /api",
		Code:    http.StatusNotFound,
		Message: "not found",
	}
	if e.Service != "svc" {
		t.Error("expected svc")
	}
	if e.Code != 404 {
		t.Error("expected 404")
	}
}

func TestBalanceStrategies(t *testing.T) {
	nodes := NodesFromEndpoints([]string{"http://1.1.1.1", "http://2.2.2.2", "http://3.3.3.3"})
	ctx := context.Background()

	// roundrobin/random/weighted 三策略均选出有效节点
	for _, name := range []string{"roundrobin", "random", "weighted"} {
		sel, err := loadbalance.NewSelector(name)
		if err != nil {
			t.Fatalf("NewSelector(%s): %v", name, err)
		}
		n, done, err := sel.Select(ctx, nodes)
		if err != nil || n == nil || n.Address() == "" || done == nil {
			t.Errorf("%s: select broken: node=%v done=%v err=%v", name, n, done, err)
		}
	}

	// 空候选返回 ErrNoAvailable
	sel, _ := loadbalance.NewSelector("roundrobin")
	if _, _, err := sel.Select(ctx, nil); err == nil {
		t.Error("expected error for empty nodes")
	}

	// 单个节点
	single := NodesFromEndpoints([]string{"http://1.1.1.1"})
	n, _, err := sel.Select(ctx, single)
	if err != nil || n.Address() != "http://1.1.1.1" {
		t.Errorf("single endpoint: %v %v", n, err)
	}
}

func TestPriorityQueue(t *testing.T) {
	q := NewPriorityQueue(10)
	ctx := context.Background()

	// 测试获取不同优先级的许可
	if !q.Acquire(ctx, PriorityHigh) {
		t.Error("expected high priority acquire")
	}
	if !q.Acquire(ctx, PriorityNormal) {
		t.Error("expected normal priority acquire")
	}
	if !q.Acquire(ctx, PriorityLow) {
		t.Error("expected low priority acquire")
	}

	if q.Len() != 3 {
		t.Errorf("expected len 3, got %d", q.Len())
	}

	// 释放许可
	q.Release(PriorityHigh)
	q.Release(PriorityNormal)
	q.Release(PriorityLow)

	if q.Len() != 0 {
		t.Errorf("expected len 0, got %d", q.Len())
	}
}

func TestGetPriority(t *testing.T) {
	// 测试 nil context
	p := GetPriority(nil) //nolint:staticcheck // intentionally testing nil context robustness
	if p != PriorityNormal {
		t.Errorf("expected PriorityNormal, got %v", p)
	}

	// 测试没有优先级的 context
	ctx := context.Background()
	p = GetPriority(ctx)
	if p != PriorityNormal {
		t.Errorf("expected PriorityNormal, got %v", p)
	}

	// 测试有优先级的 context
	ctx = WithPriority(ctx, PriorityHigh)
	p = GetPriority(ctx)
	if p != PriorityHigh {
		t.Errorf("expected PriorityHigh, got %v", p)
	}
}

func TestStaticResolver(t *testing.T) {
	endpoints := []string{"http://1.1.1.1", "http://2.2.2.2"}
	r := NewStaticResolver(endpoints)

	resolved, err := r.Resolve(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(resolved) != 2 {
		t.Errorf("expected 2 endpoints, got %d", len(resolved))
	}

	// 测试空 endpoints
	r = NewStaticResolver(nil)
	_, err = r.Resolve(context.Background())
	if err == nil {
		t.Error("expected error for empty endpoints")
	}
}

func TestEndpointManager(t *testing.T) {
	// 使用静态 endpoints 直接设置
	m := NewEndpointManager(nil, nil, 0)

	// 设置 endpoints
	m.SetNodes(NodesFromEndpoints([]string{"http://1.1.1.1", "http://2.2.2.2"}))

	// 测试获取节点
	nodes := m.GetNodes()
	if len(nodes) != 2 {
		t.Errorf("expected 2 nodes, got %d", len(nodes))
	}

	// 测试 Pick
	picked, done, err := m.Pick(context.Background(), "/test")
	if err != nil || picked == "" || done == nil {
		t.Errorf("pick broken: %q %v %v", picked, done, err)
	}

	// 测试单个 endpoint
	m.SetNodes(NodesFromEndpoints([]string{"http://3.3.3.3"}))
	if got := m.GetNodes(); len(got) != 1 {
		t.Errorf("expected 1 node, got %d", len(got))
	}

	// 停止
	m.Stop()
}

func TestWithEndpoints(t *testing.T) {
	c := MustNewClient("test", WithEndpoints("http://1.1.1.1", "http://2.2.2.2"))
	if c.endpointManager == nil {
		t.Error("expected endpointManager to be set")
	}
}

func TestClient_Close(t *testing.T) {
	c := MustNewClient("test", WithEndpoints("http://1.1.1.1"))
	c.Close(context.Background())
	// 不应该 panic
}

// TestWithTimeout_NonPositiveRejected 回归（#169）：WithTimeout 负值/零是
// 构造期非法值——hertz 直传 net.DialTimeout 后按 net 包契约「negative or
// zero means no timeout」解析，负值/零把拨号与读双双退化为无限等待，与本
// 选项「总预算有上界」的承诺相反。构造期 fail-fast（#83 constructErr 口径）。
func TestWithTimeout_NonPositiveRejected(t *testing.T) {
	for _, d := range []time.Duration{-1, -time.Second, 0} {
		c, err := NewClient("svc", WithTimeout(d))
		if err == nil {
			if c != nil {
				c.Close(context.Background())
			}
			t.Errorf("WithTimeout(%v) = nil error, want construct error (#169)", d)
			continue
		}
		if !strings.Contains(err.Error(), "d must be > 0") {
			t.Errorf("WithTimeout(%v) error = %v, want guidance message", d, err)
		}
		if !strings.Contains(err.Error(), "WithStream") {
			t.Errorf("WithTimeout(%v) error = %v, want escape-hatch pointer (WithStream)", d, err)
		}
	}
	// 非法值不得部分装配：报错后 hzOpts 无该选项（NewClient 已失败，这里
	// 验证 option 本身没有在报错前 append）
	c := &Client{}
	WithTimeout(-1)(c)
	if len(c.hzOpts) != 0 {
		t.Errorf("WithTimeout(-1) appended %d hertz options before failing, want 0", len(c.hzOpts))
	}
}

// TestWithTimeout_PositiveStillAccepted 钉住 #169 不误伤：正值照常生效。
func TestWithTimeout_PositiveStillAccepted(t *testing.T) {
	c := MustNewClient("svc", WithTimeout(5*time.Second))
	defer c.Close(context.Background())
	opts := c.Hertz().GetOptions()
	if opts.DialTimeout != 5*time.Second || opts.ReadTimeout != 5*time.Second {
		t.Errorf("dial=%v read=%v, want both 5s", opts.DialTimeout, opts.ReadTimeout)
	}
}

// TestWithBaseURL_InvalidRejected 回归（#169）：非空 baseURL 构造期校验——
// url.Parse 失败或 Host 为空（漏 scheme 的 "host:port"、拼错的 "http:/x"）
// 使 NewClient 显式报错；修复前坏值静默存活到首个请求才以难定位的拨号
// 错误暴露。空 URL 是显式「无 baseURL」，保持合法（语义不回归）。
func TestWithBaseURL_InvalidRejected(t *testing.T) {
	for _, u := range []string{
		"host:8080",     // 漏 scheme：解析为 scheme=host, host 空
		"http:/missing", // 单斜杠：无 host
		"http://",       // 有 scheme 无 host
		"://no-scheme",  // url.Parse 直接报错
	} {
		c, err := NewClient("svc", WithBaseURL(u))
		if err == nil {
			if c != nil {
				c.Close(context.Background())
			}
			t.Errorf("WithBaseURL(%q) = nil error, want construct error (#169)", u)
			continue
		}
		if !strings.Contains(err.Error(), "非法 baseURL") {
			t.Errorf("WithBaseURL(%q) error = %v, want 非法 baseURL message", u, err)
		}
	}

	// 空 URL 合法（显式无 baseURL）
	c, err := NewClient("svc", WithBaseURL(""))
	if err != nil {
		t.Errorf("WithBaseURL(\"\") = %v, want nil（空是显式无 baseURL）", err)
	}
	if c != nil {
		c.Close(context.Background())
	}
	// 合法值照常生效
	c = MustNewClient("svc", WithBaseURL("http://example.com:8080/base"))
	defer c.Close(context.Background())
	if c.baseURL != "http://example.com:8080/base" {
		t.Errorf("baseURL = %q, want unchanged", c.baseURL)
	}
}
