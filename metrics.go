package httpx

import (
	"strconv"
	"time"

	"github.com/oekit/metrics"
	"github.com/oekit/metrics/resilience"
	prom "github.com/prometheus/client_golang/prometheus"
)

// defaultTargetLabel 是 target label 在调用方未显式设置时的回退值。
// 所有未指定 target 的请求会聚到同一 series，避免高基数标签爆炸。
const defaultTargetLabel = "default"

// 请求面 status_code 标签的拒绝哨兵取值（#356）：
//
// 拒绝发生在请求发出**之前**（熔断拒绝、分级准入拒绝），没有响应可取状态码，
// 故用非数值哨兵与其它取值区分：
//   - 成功请求：真实 HTTP 状态码（"200" / "404" …）；
//   - 传输层失败：无状态码，记 "0"（既有口径，见 setupMetricsMiddleware）；
//   - 熔断拒绝：StatusCodeRejected；
//   - 分级准入拒绝：StatusCodeRejectedPriority。
const (
	// StatusCodeRejected 是熔断拒绝（ErrCircuitOpen）的 status_code 取值。
	StatusCodeRejected = "rejected"
	// StatusCodeRejectedPriority 是分级准入拒绝（ErrPriorityUnavailable）的
	// status_code 取值。
	StatusCodeRejectedPriority = "rejected_priority"
)

// defaultDurationBuckets 是 request_duration_seconds 的桶边界（#238）：
// prom.DefBuckets（上界 10s）+ 20s + 30s，上界对齐**缺省读超时 30s**
// （NewClient 的 client.WithClientReadTimeout(30 * time.Second)）。
//
// 桶上界必须 ≥ 客户端超时上限：缺省桶最大有限值只有 10s，而缺省超时面是 30s，
// 10s~30s 的慢请求与超时全部落 +Inf ⇒ histogram_quantile 算出的 P95/P99 恒
// ≤10s，长尾被压成一个不可分辨的点、SLO（如 P99 ≤ 20s）既证不了也证伪不了
// （30s 的超时面配 10s 的桶等于把指标可用量程砍掉 2/3）。
var defaultDurationBuckets = []float64{
	0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30,
}

// clientMetrics 管理 HTTP 客户端的 Prometheus 指标。
//
// 标签约定（与 PLATFORM_CONTRACT.md 5.3 一致）：
//   - service: 调用方服务名（业务固定）
//   - target: 被调服务标识（业务通过 WithTarget 显式传入；不传时为 "default"）
//   - method: HTTP 方法
//   - status_code: HTTP 状态码
//
// 禁止使用 host/IP/port/path 等高基数来源作为 label。
//
// 时延直方图桶（#238）：缺省桶见 defaultDurationBuckets（上界 30s ≥ 缺省读
// 超时）。桶上界应 ≥ 调用方的客户端超时上限——超时更长时 >30s 的时延仍会落
// +Inf，长尾观测同样失真（经 WithHertzOption 调长超时的调用方须知悉）。
type clientMetrics struct {
	requestsTotal    *prom.CounterVec
	requestDuration  *prom.HistogramVec
	requestsInFlight *prom.GaugeVec

	// rm 弹性指标（熔断/重试），与请求指标同一 Registry + namespace
	// （如 http_client_breaker_state）。kind 标签恒为 "httpx"。
	rm *resilience.Metrics
}

// newClientMetrics 创建并注册客户端指标。
//
// reg 为 nil 时回退 metrics.Registry（#181）：平台 /metrics 端点只 gather
// metrics.Registry（hertz/metrics 的 MetricsHandler 口径），此前回退
// prom.DefaultRegisterer 的 nil 缺省路径让请求指标 + resilience 弹性指标
// 全部注册成功却抓不到（可观测性静默丢失，metrics#50 点名的 httpx 半边——
// #50 只修了 NewMetrics 自己的回退，httpx 在调用前已把 nil 回填成非 nil，
// 修复对其不生效）。现与 resilience.NewMetrics 的 nil 回退、metrics.Init 的
// 注册目标三处统一；确需进 prom 默认全局 registry 的调用方显式传
// prom.DefaultRegisterer。
func newClientMetrics(reg prom.Registerer, namespace string) *clientMetrics {
	// 接口恒等判定只挡无类型 nil：(*prom.Registry)(nil) 装箱进 prom.Registerer
	// 后 != nil，此前绕过 #181 回退语义并在注册点以裸 runtime panic 收场
	// （#452 typed-nil 同族残余，#466）。统一走 isNilInterface 单源判定。
	if isNilInterface(reg) {
		reg = metrics.Registry
	}
	if namespace == "" {
		namespace = "http_client"
	}

	m := &clientMetrics{}
	// 注册复用经 metrics.RegisterReuse 单源（metrics#100 收编本仓本地实现）：
	// 同名 collector 已注册（同一 Registry + namespace 下创建多个 Client 是
	// 真实场景：一个服务调多个上游）时复用既有实例；同名异型 panic 人话文案。
	m.requestsTotal = metrics.RegisterReuse(reg, prom.NewCounterVec(prom.CounterOpts{
		Name:      "requests_total",
		Namespace: namespace,
		Help:      "Total number of outgoing HTTP requests.",
	}, []string{"service", "target", "method", "status_code"}), metrics.WithReuseOwner("httpx"))
	m.requestDuration = metrics.RegisterReuse(reg, prom.NewHistogramVec(prom.HistogramOpts{
		Name:      "request_duration_seconds",
		Namespace: namespace,
		Help:      "Duration of outgoing HTTP requests in seconds.",
		// #238：不用 prom.DefBuckets（上界 10s < 缺省读超时 30s，长尾全进 +Inf）
		Buckets: defaultDurationBuckets,
	}, []string{"service", "target", "method"}), metrics.WithReuseOwner("httpx"))
	m.requestsInFlight = metrics.RegisterReuse(reg, prom.NewGaugeVec(prom.GaugeOpts{
		Name:      "requests_in_flight",
		Namespace: namespace,
		Help:      "Number of outgoing HTTP requests currently in flight.",
	}, []string{"service", "target", "method"}), metrics.WithReuseOwner("httpx"))
	m.rm = resilience.NewMetrics(reg, namespace)
	return m
}

// metricsKind 是 httpx 在弹性指标里的 kind 标签值。
const metricsKind = "httpx"

// recordRequestEnd 记录一次请求结束的指标：in-flight 减一 + 总数/时延。
// in-flight 的加一在请求开始处（setupMetricsMiddleware）直接 Inc。
func (m *clientMetrics) recordRequestEnd(service, target, method, statusCode string, duration time.Duration) {
	if target == "" {
		target = defaultTargetLabel
	}
	labels := make([]string, 0, 4)
	labels = append(labels, service, target, method)

	m.requestsInFlight.WithLabelValues(labels...).Dec()
	m.requestsTotal.WithLabelValues(append(labels, statusCode)...).Inc()
	m.requestDuration.WithLabelValues(labels...).Observe(duration.Seconds())
}

// recordRejected 记录一次「未发出网络请求」的拒绝（熔断拒绝 / 准入拒绝，#356）。
//
// 记账口径：
//   - requests_total **计入**：被拒绝的出站请求也是请求面看得见的尝试量——
//     熔断风暴期间请求面纹丝不动，容量告警（挂 requests_total）全程无信号。
//     status_code 取拒绝哨兵值，与成功（真实状态码）、传输失败（"0"）可区分；
//   - requests_in_flight **不动**：请求从未进入传输面，没有在飞样本可回退；
//   - request_duration **不观测**：没有真实耗时样本，把拒绝耗时塞进时延直方图
//     会把 P95/P99 拉向 0，制造「服务变快」的假象。
func (m *clientMetrics) recordRejected(service, target, method, statusCode string) {
	if target == "" {
		target = defaultTargetLabel
	}
	m.requestsTotal.WithLabelValues(service, target, method, statusCode).Inc()
}

// statusCodeStr 将 HTTP 状态码转为字符串。
func statusCodeStr(code int) string {
	return strconv.Itoa(code)
}
