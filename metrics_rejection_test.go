package httpx

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	breaker "github.com/oekit/concurrency/breaker"
	prom "github.com/prometheus/client_golang/prometheus"
)

// 本文件覆盖 #356「请求级指标中间件位于链最内层」的修复面：熔断拒绝与
// 分级准入拒绝都发生在请求发出之前，请求级指标中间件（链内层）根本不会
// 执行 ⇒ requests_total / requests_in_flight / request_duration 全无样本，
// 熔断风暴期间请求面全盲。
//
// 修复口径（保留中间件位次，见 setupMetricsMiddleware 的 godoc）：拒绝显式
// 计入 requests_total，status_code 取拒绝哨兵值（可与成功/传输失败区分）；
// in_flight 与 duration 不动（请求从未进入传输面）。

// histogramSampleCount 采集指定直方图 series 的样本数（#356：断言拒绝不进
// 时延直方图——拒绝耗时 ≈ 0，混进去会把 P95/P99 拉向 0）。
func histogramSampleCount(t *testing.T, reg *prom.Registry, name string, labels map[string]string) uint64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			match := true
			for k, v := range labels {
				found := false
				for _, lp := range m.GetLabel() {
					if lp.GetName() == k && lp.GetValue() == v {
						found = true
						break
					}
				}
				if !found {
					match = false
					break
				}
			}
			if !match {
				continue
			}
			if m.GetHistogram() != nil {
				return m.GetHistogram().GetSampleCount()
			}
		}
	}
	t.Fatalf("histogram %s with labels %v not found", name, labels)
	return 0
}

// TestMetrics_BreakerRejection_CountsDistinguishableRejection 钉住 #356：
// 熔断打开期间的拒绝必须在请求面可见且**可区分**——requests_total 增量落在
// status_code="rejected" 的独立 series 上（与成功/传输失败区分），且拒绝不进
// 时延直方图（不制造「服务变快」的假象）。
func TestMetrics_BreakerRejection_CountsDistinguishableRejection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	reg := prom.NewRegistry()
	c := MustNewClient("reject-svc",
		WithBaseURL(srv.URL),
		WithCircuitBreaker(breaker.NewBreaker("reject-svc",
			breaker.WithConsecutiveFailures(1),
			breaker.WithCooldown(time.Hour),
			breaker.WithForcePass(time.Hour),
		)),
		WithMetrics(reg, "rejectprobe"),
	)
	defer c.Close(context.Background())

	// 第一次请求：500 → 熔断 trip（closed→open）
	var out map[string]any
	_ = c.GetJSON(context.Background(), "/boom", &out)

	// 第二次请求：熔断拒绝
	err := c.GetJSON(context.Background(), "/boom", &out)
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}

	rejected, found := metricValueFound(t, reg, "rejectprobe_requests_total", map[string]string{
		"service": "reject-svc", "target": defaultTargetLabel,
		"method": http.MethodGet, "status_code": StatusCodeRejected,
	})
	if !found {
		t.Fatal("requests_total{status_code=rejected} series missing（熔断拒绝必须在请求面可见）")
	}
	if rejected != 1 {
		t.Errorf("requests_total{status_code=rejected} = %v, want 1", rejected)
	}

	// 可区分：真实状态码 series 不受影响
	if got, found := metricValueFound(t, reg, "rejectprobe_requests_total", map[string]string{
		"service": "reject-svc", "target": defaultTargetLabel,
		"method": http.MethodGet, "status_code": "500",
	}); !found || got != 1 {
		t.Errorf("requests_total{status_code=500} = %v (found=%v), want 1（拒绝不得污染真实状态码 series）", got, found)
	}

	// 拒绝不进时延直方图：样本数仍为首次请求的 1
	if got := histogramSampleCount(t, reg, "rejectprobe_request_duration_seconds", map[string]string{
		"service": "reject-svc", "target": defaultTargetLabel, "method": http.MethodGet,
	}); got != 1 {
		t.Errorf("request_duration sample count = %d, want 1（拒绝未发出请求，不观测耗时）", got)
	}

	// in_flight 归零（拒绝瞬间完成，没有在飞样本）
	if got, found := metricValueFound(t, reg, "rejectprobe_requests_in_flight", map[string]string{
		"service": "reject-svc", "target": defaultTargetLabel, "method": http.MethodGet,
	}); !found || got != 0 {
		t.Errorf("requests_in_flight = %v (found=%v), want 0", got, found)
	}
}

// TestMetrics_PriorityRejection_CountsDistinguishableRejection 钉住 #356 的
// 第二条拒绝路径：分级准入拒绝发生在进链之前（连 base 中间件都没进），
// 请求级指标此前完全看不到它——这里必须落在 status_code="rejected_priority"
// 的独立 series 上。
func TestMetrics_PriorityRejection_CountsDistinguishableRejection(t *testing.T) {
	reg := prom.NewRegistry()
	c := MustNewClient("prio-reject-svc", WithMetrics(reg, "prioprobe"), WithPriorityQueue(1))
	defer c.Close(context.Background())

	release := fillPriorityQueue(t, c.priorityQueue)
	defer release()

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := c.GetJSON(ctx, "/x", nil)
	if !errors.Is(err, ErrPriorityUnavailable) {
		t.Fatalf("expected ErrPriorityUnavailable, got %v", err)
	}

	got, found := metricValueFound(t, reg, "prioprobe_requests_total", map[string]string{
		"service": "prio-reject-svc", "target": defaultTargetLabel,
		"method": http.MethodGet, "status_code": StatusCodeRejectedPriority,
	})
	if !found {
		t.Fatal("requests_total{status_code=rejected_priority} series missing（准入拒绝必须在请求面可见）")
	}
	if got != 1 {
		t.Errorf("requests_total{status_code=rejected_priority} = %v, want 1", got)
	}
}
