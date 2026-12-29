package httpx

import (
	"errors"
	"fmt"
)

// 可分流的规范哨兵错误（#165）：此前两类可判定错误只有拼进文案的裸字符串，
// 调用方只能 strings.Contains 匹配；哨兵化后 errors.Is 单源判定。
var (
	// ErrPriorityUnavailable 表示请求被分级准入队列拒绝：队列已满且等待期间
	// ctx 取消/超时（guardPriority，入口见 request.go）。调用方以此分流限流
	// 拒绝——同一错误同时以 %w 携带 context 取消原因，errors.Is 与
	// context.Canceled/Cause 判定同样成立。
	ErrPriorityUnavailable = errors.New("request cancelled due to priority queue")

	// ErrUnknownCodec 表示使用了未注册的 codec 名称（DoCodec，#114）。运行期
	// 判定名称是否已注册用 codec.GetCodec(name) != nil；本哨兵用于对返回的
	// error 做 errors.Is 分流。
	ErrUnknownCodec = errors.New("unknown codec")

	// ErrNoInstances 表示目标服务当前无可用实例（服务缩容到 0 / 已退役，#357）。
	//
	// 语义边界：这是**终态**（服务确实没有实例了），不是故障——与「刷新失败」
	// 的瞬时故障严格区分：后者保留上一份节点快照继续服务（缓存降级），
	// 前者必须让调用方看见「无实例」，否则 httpx 会继续对最后一份（可能已死）
	// 的实例拨号，连接错误计熔断失败 → 熔断打开 → 调用方拿到 ErrCircuitOpen，
	// 「服务下线」被伪装成「熔断故障」，值班分诊方向完全带偏。
	//
	// 判定：httpx 把本哨兵与 loadbalance.ErrNoAvailable 一并放进错误链 ⇒
	// errors.Is 两个判定同时成立——调用方可按 ErrNoInstances 做「服务已下线」
	// 的降级/告警分流，按 loadbalance.ErrNoAvailable 做「本节点不可用」的
	// 通用分流（既有分流逻辑零改动）。
	ErrNoInstances = errors.New("no available instances")

	// ErrRespBodyTooLarge 表示响应体超过字节上限（#459）：引擎层 Client 缺省
	// 上限 [DefaultMaxRespBodySize]（64 MiB，可经 WithMaxRespBodySize 调整，
	// 无界必须经 WithUnboundedRespBody 具名显式开启）；低阶原语 DoOnce 同口径
	// （缺省同一上限，可经 WithDoOnceMaxBodySize / WithDoOnceUnboundedBody 调整）。
	// 超限时请求以本哨兵收尾（errors.Is 可判定），超大响应体不会被全量读进内存。
	ErrRespBodyTooLarge = errors.New("response body too large")
)

// ServiceError 表示 HTTP 服务调用返回的业务错误。
type ServiceError struct {
	Service string
	Action  string
	Code    int
	Message string
}

// Error 实现 error 接口，返回格式化的错误信息。
func (e *ServiceError) Error() string {
	return fmt.Sprintf("%s: %s failed: %s (status %d)", e.Service, e.Action, e.Message, e.Code)
}
