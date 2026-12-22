package httpx

import (
	"sync"

	breaker "github.com/oekit/concurrency/breaker"
	"github.com/oekit/logx"
	"github.com/oekit/metrics/resilience"
)

// ErrCircuitOpen 表示熔断器处于打开状态，请求被拒绝。
//
// 规范哨兵定义于 concurrency/breaker（错误消息逐字为 "circuit breaker is open"），
// httpx 此处仅别名它：熔断引擎统一为 concurrency/breaker（双引擎合一，gobreaker
// 已删）后，拒绝路径唯一——canonical 熔断器的 Allow/Do 系列返回同一 sentinel，
// errors.Is 全链统一判定。判定一律用 errors.Is。
var ErrCircuitOpen = breaker.ErrCircuitOpen

// 编译期钉子（消费侧，范式见 metrics/resilience/breaker_compat.go 头部）：钉住
// concurrency/breaker.State 的数值序与本桥 BreakerValue* 镜像一致——breaker 数值序
// 一旦调整，本仓构建期即失败，而不是运行期把 open 记成 half_open（指标说谎）。
//
// 手法：数组长度必须为 0，差值非 0 即编译失败（正负都拦得住）。
//
// gobreaker 时代的同型钉子（gobreaker.State ↔ resilience.CircuitState，注意两者
// 序相反：gobreaker HalfOpen=1/Open=2）随双引擎合一整体删除：breaker.State →
// resilience.CircuitState 的转换自此只走 resilience.CircuitStateFromBreakerValue
// 单源桥，本钉子钉的是桥输入侧的数值序。
var (
	_ [0]struct{} = [resilience.BreakerValueClosed - int(breaker.StateClosed)]struct{}{}
	_ [0]struct{} = [resilience.BreakerValueOpen - int(breaker.StateOpen)]struct{}{}
	_ [0]struct{} = [resilience.BreakerValueHalfOpen - int(breaker.StateHalfOpen)]struct{}{}
)

// breakerStateOf 把 breaker.State 经矩阵单源桥转成类型化 CircuitState。
// error 仅在自定义 Breaker 实现返回界外数值时可能出现——调用方必须显式处置
// （观测面记 Warn 并跳过该次打点），禁止静默归 closed（指标说谎）。
func breakerStateOf(s breaker.State) (resilience.CircuitState, error) {
	return resilience.CircuitStateFromBreakerValue(int(s))
}

// breakerObserver 是 WithCircuitBreaker 的弹性观测面。
//
// 熔断器实例由调用方构造并持有（breaker.NewBreaker / GetBreaker——状态迁移
// 回调的接线自由归构造方），httpx 只经 Breaker 接口观测：在放行（Allow）与
// 回报（Promise.Pass/Fail）边界取样 State() 快照，diff 出状态迁移，打迁移日志
// 与 resilience 指标；拒绝经 Allow 返回的 sentinel 识别。取样粒度覆盖全部业务
// 可见迁移（closed→open 触发熔断、open→half-open 冷却期满放行探测、
// half-open→closed 探测成功关闸、half-open→open 探测失败重开）——这些迁移
// 只发生在 Allow/Pass/Fail 调用内部，三处边界取样逐一可见。
//
// 并发安全：中间件链上多 goroutine 并发取样，last 以 mutex 保护。
type breakerObserver struct {
	brk breaker.Breaker

	mu   sync.Mutex
	last resilience.CircuitState // 最近一次取样到的状态（构造期恒 closed）
}

func newBreakerObserver(brk breaker.Breaker) *breakerObserver {
	return &breakerObserver{brk: brk, last: resilience.CircuitStateClosed}
}

// sample 在放行/回报边界取样一次熔断状态，diff 出迁移后打日志与指标。
// c 按请求时读取（WithMetrics 与 WithCircuitBreaker 传参顺序任意，与旧实现
// 的闭包延迟读同口径）。非法状态值（自定义 Breaker 实现违约）记 Warn 跳过。
func (o *breakerObserver) sample(c *Client) {
	cs, err := breakerStateOf(o.brk.State())
	if err != nil {
		httpLog.Warn("circuit breaker returned invalid state, skip metrics sample",
			"name", o.brk.Name(), logx.ErrKey, err)
		return
	}
	o.mu.Lock()
	old := o.last
	if cs == old {
		o.mu.Unlock()
		return
	}
	o.last = cs
	o.mu.Unlock()

	httpLog.Warn("circuit breaker state change", "name", o.brk.Name(),
		"from", old.String(), "to", cs.String())
	if c.metrics != nil {
		c.metrics.rm.ObserveTransitionTyped(c.service, metricsKind, old, cs, "")
	}
}

// rejected 记一次熔断拒绝（open 态常规拒绝与 half-open 态探测在飞拒绝都算——
// 半开被拒语义上就是「熔断尚未放行」，#235 口径保持不变）。
func (o *breakerObserver) rejected(c *Client) {
	if c.metrics != nil {
		c.metrics.rm.ObserveRejected(c.service, metricsKind, "")
	}
}
