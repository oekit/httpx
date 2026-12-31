package httpx

import (
	"context"
	"net/http"

	"sync"
	"sync/atomic"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client"
	"github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/network"
	"github.com/cloudwego/hertz/pkg/protocol"
	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/logx"
	"github.com/oekit/metrics/resilience"
	errors "github.com/oekit/pkg/errors"
)

// Client 是封装了 Hertz HTTP 客户端的高层 HTTP 调用器，支持服务发现、负载均衡、熔断和指标。
type Client struct {
	client  *client.Client
	service string
	// target 指标 label：SetTarget 文档化运行时更新、请求路径并发读，
	// 用 atomic.Pointer 避免 data race
	target                 atomic.Pointer[string]
	baseURL                string
	metrics                *clientMetrics
	bearerToken            string
	basicUser              string
	basicPass              string
	headers                map[string]string // WithHeaders/WithHeader 声明的静态自定义头（#128）
	cookieJar              http.CookieJar
	endpointManager        *EndpointManager
	priorityQueue          *PriorityQueue
	pendingSelector        loadbalance.Selector
	pendingRefreshInterval time.Duration
	hzOpts                 []config.ClientOption
	dialer                 network.Dialer // WithDialFunc 装配的拨号器，NewClient 末位兜底装配（#74）
	mw                     []client.Middleware
	lastMW                 []client.Middleware // 走 Hertz client.UseAsLast 注入(trace propagation 等)
	retryIf                func(req *protocol.Request, resp *protocol.Response, err error) bool
	retryIfExplicit        bool         // 用户是否显式设置过重试谓词（WithRetryIfFunc）
	retryPolicy            *retryPolicy // WithRetryConfig 的退避参数快照（nil = 未配置，#236）
	retryScopes            sync.Map     // *protocol.Request → *retryScope：退避期 ctx/档位（#236）
	hasBreaker             bool         // WithCircuitBreaker 是否装配（熔断 gauge 初始化用）
	staticEndpoints        bool         // WithEndpoints 是否装配过（与动态 resolver 互斥判定，#89）
	dialMode               dialMode     // 拨号装配来源（WithDialFunc/WithSafeDial 互斥判定，#276）
	maxRespBodySize        int          // 响应体字节上限（#459）：0 = 未显式设置（NewClient 补缺省 DefaultMaxRespBodySize）；-1 = WithUnboundedRespBody 显式无界；>0 = WithMaxRespBodySize 显式上限
	constructErr           error        // 构造期配置冲突（首个生效），NewClient 汇总返回（#83）
	closeOnce              sync.Once    // Close 防重入（仓规「Close + sync.Once」守卫落在组件自身方法体）
}

// dialMode 记录拨号装配来源（#276）：WithDialFunc 与 WithSafeDial 互斥。
//
// 两者都直接写 c.dialer，后应用者静默赢——WithSafeDial(), WithDialFunc(f)
// 会让 tlsAwareDialer.fn 顶掉 guarded，拨号层 SSRF 判定整体消失且构造期
// 无错误/告警；反过来则自定义拨号被丢弃。装配来源显式建模后，冲突在
// 构造期经 constructErr 显式返回（与 #89 静态/动态互斥同口径）。
type dialMode uint8

const (
	dialModeNone dialMode = iota // 未装配拨号器（或仅逃生舱装配）
	dialModeFunc                 // WithDialFunc：自定义拨号函数（通用注入，无判定层）
	dialModeSafe                 // WithSafeDial：pkg/urlguard 判定 + 拨号预算
)

func (m dialMode) String() string {
	switch m {
	case dialModeFunc:
		return "WithDialFunc"
	case dialModeSafe:
		return "WithSafeDial"
	default:
		return "未装配拨号器"
	}
}

// claimDialMode 声明拨号装配来源（#276）：已装配另一种来源时落 constructErr
// （首个错误生效，NewClient 汇总返回），后应用者不再静默覆盖先应用者。
// 返回 false 表示冲突，调用方不得改写 c.dialer。
func (c *Client) claimDialMode(mode dialMode) bool {
	if c.dialMode != dialModeNone && c.dialMode != mode {
		c.setConstructErr(errors.Newf(
			"httpx: %s 与 %s 互斥：后应用者会静默顶掉先装配的拨号器（拨号层 SSRF 判定整体消失，或自定义拨号被丢弃），且构造期无错误；一个 Client 只能有一种拨号装配。需要自定义拨号又保留判定时，用 WithDialFunc(SafeDialFunc(nil)) 或在自己的拨号函数内调用判定层",
			c.dialMode, mode))
		return false
	}
	c.dialMode = mode
	return true
}

// NewClient 创建 HTTP 客户端实例，应用指定的配置选项。
//
// 构造失败显式返回 error（#83）：与家族同级构造器契约一致（gormx.Open、
// core/config.LoadFile 均为 error 显式返回），出站 HTTP 客户端用在
// webhook/工具调用等场景，构造失败不应升级为进程死亡。失败来源：
//   - WithHertzOption 逃生舱透传的非法 Hertz client 配置项；
//   - 构造期配置冲突（如 WithEndpoints 与 WithNNS/WithServiceResolver 互斥，#89）。
//
// BREAKING（0.x minor 改签名，先例 gormx v0.9.0 参数序 breaking）：签名从
// `NewClient(...) *Client` 改为 `NewClient(...) (*Client, error)`。旧代码
//
//	c := httpx.NewClient("svc", ...)
//
// 迁移为
//
//	c, err := httpx.NewClient("svc", ...)
//	if err != nil {
//	    return err
//	}
//
// 确认构造参数静态合法、不愿逐处判错的调用方用 [MustNewClient]。
func NewClient(service string, opts ...ClientOption) (*Client, error) {
	c := &Client{
		service: service,
	}
	for _, opt := range opts {
		opt(c)
	}

	// 构造期冲突（首个生效）：显式返回错误。冲突发生前 option 可能已创建
	// 带刷新循环的 EndpointManager，先停掉再报错，不在错误路径泄漏 goroutine。
	if c.constructErr != nil {
		if c.endpointManager != nil {
			c.endpointManager.Stop()
		}
		return nil, c.constructErr
	}

	// 响应体字节上限缺省（#459）：与 httpjson 的 maxBody 同口径 64 MiB。
	// 未显式设置（0）时补缺省；WithUnboundedRespBody 置 -1、WithMaxRespBodySize
	// 置正值，两者都同时把对应 hertz 配置项追加进 c.hzOpts（末位覆盖缺省）。
	if c.maxRespBodySize == 0 {
		c.maxRespBodySize = DefaultMaxRespBodySize
	}

	// 缺省三超时对称（#400）：拨号/读 30s 之上补写超时 30s——hertz 的
	// WriteTimeout 零值语义 = 不限，慢接收端下写操作此前可无限期挂住
	// （读有硬顶、写没有的超时面不对称）。缺省段在前、调用方 hzOpts 在后，
	// WithWriteTimeout/WithHertzOption 显式值按 hertz 末位生效覆盖缺省。
	// 响应体上限同上：缺省 64 MiB 在前，WithMaxRespBodySize /
	// WithUnboundedRespBody / WithHertzOption 的显式值在后按序覆盖。
	hzOpts := append([]config.ClientOption{
		client.WithDialTimeout(30 * time.Second),
		client.WithClientReadTimeout(30 * time.Second),
		client.WithWriteTimeout(30 * time.Second),
		clientWithMaxRespBodySize(DefaultMaxRespBodySize),
	}, c.hzOpts...)
	// 拨号器**末位兜底**装配（#74）：hertz 的 client.WithTLSConfig 会无条件
	// 覆盖 o.Dialer = standard.NewDialer()——WithTLSSkipVerify 之类的 TLS 选项
	// 一旦排在 WithDialFunc 之后，自定义拨号函数（含 WithSafeDial 的 SSRF 防护）
	// 就被静默丢弃。选项按序生效、末位覆盖，这里最后 append 保证装配面赢。
	if c.dialer != nil {
		hzOpts = append(hzOpts, client.WithDialer(c.dialer))
	}

	hc, err := client.NewClient(hzOpts...)
	if err != nil {
		return nil, errors.Wrapf(err, "httpx: client.NewClient with defaults failed")
	}
	c.client = hc

	// #476：WithRetryIfFunc 只提供重试条件、不提供尝试次数——单独使用
	// （未配 WithRetryConfig，也未经 WithHertzOption 注入 hertz retry.Config）
	// 时 hertz 侧最大尝试次数为 1，谓词一次都不会被调用、重试静默不发生。
	// 构造期一次性点名告警（不改变构造成功/失败的既有语义）。
	if c.retryIf != nil && c.retryPolicy == nil && !hertzRetryEnabled(hc) {
		httpLog.Warn("httpx: WithRetryIfFunc 单独使用不会发生重试——"+
			"未安装 hertz 重试配置（最大尝试次数为 1），谓词不会被调用；"+
			"请搭配 WithRetryConfig(maxAttempts, ...) 或 WithHertzOption(client.WithRetryConfig(...))",
			"service", c.service)
	}

	if c.metrics != nil {
		c.setupMetricsMiddleware()
	}
	if c.retryIf != nil {
		// 退避作用域登记（#236）：仅在本层接管退避等待时需要——谓词要从 scope
		// 取 ctx 做可中断等待、自数 attempts 档位。注册为最外层中间件，封装方法 /
		// 桥接层 / 直接 Hertz().Do 三个入口全覆盖。
		if c.retryPolicy != nil {
			c.client.Use(c.retryScopeMiddleware())
		}
		userRetryIf := c.retryIf
		c.client.SetRetryIfFunc(func(req *protocol.Request, resp *protocol.Response, err error) bool {
			// 将发生重试时记一次弹性指标（闭包运行时 metrics 已装配，顺序无关）
			if !userRetryIf(req, resp, err) {
				return false
			}
			if c.metrics != nil {
				c.metrics.rm.ObserveRetry(c.service, metricsKind, "")
			}
			if c.retryPolicy == nil {
				// 逃生舱形态：调用方经 WithHertzOption 自配了 hertz retry.Config，
				// 等待由 hertz 侧 DelayPolicy 执行，本层不重复等待。
				return true
			}
			// #236：退避在本层等待（可被 ctx 打断）。hertz 随后算出的
			// retry.Delay 恒为 0（未设 DelayPolicy），不会二次等待。
			//
			// #234：Retry-After 建议优先——只有确实收到响应（err == nil）才读
			// 响应头；传输层失败时 resp 可能残留上一轮的头，读了会把旧建议
			// 当成本次的。
			//
			// ctx 已在等待期间取消时仍返回 true：让 hertz 循环顶部的
			// ctx.Done 分支以 ctx.Err() 结束请求——返回 false 会把已取消的
			// 请求当成「重试预算用尽」，调用方拿到的是旧响应而非取消原因。
			var (
				hint    time.Duration
				hasHint bool
			)
			if err == nil {
				hint, hasHint = retryAfterHint(resp)
			}
			ctx, attempts := c.takeRetryScope(req)
			waitRetry(ctx, c.retryPolicy.delay(attempts, hint, hasHint))
			return true
		})
	}
	// 熔断 gauge 显式初始化为 closed，series 从创建即存在
	if c.metrics != nil && c.hasBreaker {
		c.metrics.rm.ObserveBreakerStateTyped(c.service, metricsKind, resilience.CircuitStateClosed, "")
	}
	// base 中间件最先注册 = 最外层：相对 URI 补 baseURL、补 auth、
	// cookie jar 注入/回收，使裸 Hertz().Do 与封装方法行为一致
	c.client.Use(c.baseMiddleware())
	// 静态头中间件紧随 base（#128）：先补 URI/鉴权，再注入静态头；用户
	// OnBeforeRequest 闭包在其后（内层）注册 ⇒ 同名键以用户闭包为准（叠加语义）
	if len(c.headers) > 0 {
		c.client.Use(c.staticHeaderMiddleware())
	}
	if len(c.mw) > 0 {
		c.client.Use(c.mw...)
	}
	// lastMW 走 Hertz client.UseAsLast 注入,在所有 mw 之后执行。
	// UseAsLast 只接受一个 mw,超出报错(已注册过就忽略)。
	// 多于一个时,首个走 UseAsLast,剩余走 Use(在 Use 链尾提前)。
	if len(c.lastMW) > 0 {
		if err := c.client.UseAsLast(c.lastMW[0]); err != nil {
			// #180：字段名统一 logx.ErrKey（禁止手写 "err" 字面量），值形态
			// 统一 error 对象（与 resolver.go 两处一致，按字段做类型化解析的
			// 下游看到同一形态）
			httpLog.Warn("httpx: UseAsLast failed, falling back to Use",
				logx.ErrKey, err)
			c.client.Use(c.lastMW[0])
		}
		for _, mw := range c.lastMW[1:] {
			c.client.Use(mw)
		}
	}
	return c, nil
}

// MustNewClient 是 [NewClient] 的 panic 版本：构造失败直接 panic（携带
// NewClient 返回的完整错误信息）。仅用于构造参数静态合法的场景（硬编码
// 配置、初始化期组装）；配置来自外部输入时一律用 NewClient 显式判错。
func MustNewClient(service string, opts ...ClientOption) *Client {
	c, err := NewClient(service, opts...)
	if err != nil {
		panic(err)
	}
	return c
}

// hertzRetryEnabled 判定已建好的 hertz 客户端是否真的会进入重试循环：
// 其 RetryConfig 非 nil 且 MaxAttemptTimes > 1（hertz 缺省 1 次，即不重试；
// 来源可是 WithRetryConfig 或 WithHertzOption 逃生舱，#476）。
func hertzRetryEnabled(hc *client.Client) bool {
	if hc == nil {
		return false
	}
	opts := hc.GetOptions()
	return opts != nil && opts.RetryConfig != nil && opts.RetryConfig.MaxAttemptTimes > 1
}

// setConstructErr 记录构造期配置冲突（首个错误生效，#83）：ClientOption
// 无法返回错误，冲突先落在 Client 上，NewClient 汇总显式返回。
func (c *Client) setConstructErr(err error) {
	if c.constructErr == nil {
		c.constructErr = err
	}
}

// Close 关闭客户端，释放资源：停止 EndpointManager 刷新循环，并关闭底层
// Hertz client 的空闲连接池（hostClient 连接与清理协程随之收敛，#84）。
//
// 说明：钉住的 hertz v0.10.6 *client.Client 没有 Close() error，可用的
// 释放口是 CloseIdleConnections()——关闭全部 hostClient 的空闲连接后，
// hertz 的连接清理协程按 ShouldRemove 逐个回收 hostClient 并退出。
// Close 幂等（sync.Once），可安全重复调用。
//
// 签名即仓规「Close(ctx) error」单入口（2026-11-28 治理波 B1 契约燃尽）：
// ctx 暂不参与有界化——本方法只停刷新循环 + 关空闲连接，两步均无阻塞等待
// 窗口（hertz 无连接排空 API），错误恒 nil。
func (c *Client) Close(_ context.Context) error {
	c.closeOnce.Do(func() {
		if c.endpointManager != nil {
			c.endpointManager.Stop()
		}
		if c.client != nil {
			c.client.CloseIdleConnections()
		}
	})
	return nil
}

func (c *Client) targetLabel() string {
	// #203：单次 Load——原实现连做三次 atomic.Load（nil 检查、空串检查、
	// 取值），SetTarget 并发切换时三次读可取到不同值，返回值自相矛盾。
	p := c.target.Load()
	if p == nil || *p == "" {
		return defaultTargetLabel
	}
	return *p
}

// setupMetricsMiddleware 装配请求级指标中间件。
//
// 注册位次：追加到 c.mw **末尾** ⇒ hertz 链语义（首个中间件最外层）下它位于
// c.mw 内层，熔断中间件（注册更早）在其外层。#356 评估过「把本中间件移到
// c.mw 头部」的方案，结论是**不移动**、改为在拒绝分支显式补点：
//
//   - 移到头部能自然覆盖熔断拒绝，但拒绝会连带进入 request_duration 直方图
//     （拒绝耗时 ≈ 0）⇒ P95/P99 被拉向 0，制造「服务变快」的假象；时延直方图
//     的语义是「真实出站请求的耗时」，不该混入根本没发出去的请求；
//   - 留在原位 + 显式补点：请求面口径见下，既有指标语义（成功请求的计时
//     起点、in-flight 配对）完全不变。
//
// 记账口径（godoc 承诺）：
//   - requests_total{service,target,method,status_code}：每次出站请求尝试记
//     一次；status_code 取值：真实 HTTP 状态码（成功）、"0"（传输层失败 /
//     无状态码，panic 同口径）、StatusCodeRejected（熔断拒绝）、
//     StatusCodeRejectedPriority（分级准入拒绝）；
//   - requests_in_flight{service,target,method}：仅统计进入传输面的请求——
//     熔断/准入拒绝不进链，不计入（拒绝瞬间完成，in_flight 恒 0 是正确语义，
//     不是「看不见」）；
//   - request_duration_seconds{service,target,method}：仅观测真实出站请求的
//     耗时（拒绝不进链，不观测）。
func (c *Client) setupMetricsMiddleware() {
	c.mw = append(c.mw, func(next client.Endpoint) client.Endpoint {
		return func(ctx context.Context, req *protocol.Request, resp *protocol.Response) (err error) {
			method := string(req.Method())
			// #203：target label 单次读取、Inc/Dec 复用同一值——SetTarget 是
			// 文档化的运行时更新点，请求 in-flight 期间切换 target 时双读会让
			// Inc 落旧 series、Dec 落新 series：旧 series in-flight 永久 +1、
			// 新 series 被减到负数，面板与真实并发永久失真。
			target := c.targetLabel()
			c.metrics.requestsInFlight.WithLabelValues(c.service, target, method).Inc()
			start := time.Now()
			statusCode := 0
			// #203：回写 defer 配对——原直串在 next panic 时 recordRequestEnd
			// 不执行，同 label +1 永久泄漏且无任何信号；panic 路径 statusCode
			// 保持 0（与 err != nil 同口径），panic 继续原样上抛。
			defer func() {
				c.metrics.recordRequestEnd(c.service, target, method, statusCodeStr(statusCode), time.Since(start))
			}()
			err = next(ctx, req, resp)
			if err == nil {
				statusCode = resp.StatusCode()
			}
			return err
		}
	})
}

// recordRequestRejected 在请求面记录一次「未发出网络请求」的拒绝（#356）。
//
// 调用点：熔断拒绝（ErrCircuitOpen）与分级准入拒绝（ErrPriorityUnavailable）
// ——两处都在请求发出之前短路，请求级指标中间件根本不会被执行，请求面此前
// 完全看不到它们（熔断风暴/准入风暴期间 requests_total 纹丝不动）。
func (c *Client) recordRequestRejected(method, statusCode string) {
	if c.metrics == nil {
		return
	}
	c.metrics.recordRejected(c.service, c.targetLabel(), method, statusCode)
}

// Hertz 返回底层 Hertz Client 实例，用于直接操作。
func (c *Client) Hertz() *client.Client {
	return c.client
}
