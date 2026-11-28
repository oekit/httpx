package httpx

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client"
	hertzretry "github.com/cloudwego/hertz/pkg/app/client/retry"
	"github.com/cloudwego/hertz/pkg/common/config"
	"github.com/cloudwego/hertz/pkg/network"
	"github.com/cloudwego/hertz/pkg/network/dialer"
	"github.com/cloudwego/hertz/pkg/network/standard"
	"github.com/cloudwego/hertz/pkg/protocol"
	retryhttpx "github.com/oekit/concurrency/retry/httpx"
	"github.com/oekit/httpx/loadbalance"
	"github.com/oekit/metrics/resilience"
	pkgerrors "github.com/oekit/pkg/errors"
	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/sony/gobreaker"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

// 编译期断言：gobreaker.State 与 resilience.CircuitState 的数值必须一致。
//
// 钉子放在**消费侧**——谁改动 resilience 侧的数值，httpx 立刻编译红，
// 而不是运行期把熔断状态标签悄悄记反（熔断打开被记成 half_open）。
//
// 手法：数组长度必须为 0，差值非 0 即编译失败（正负都拦得住）。
// 不用 `uint8(差值)` 形态——它只在差值为**负**时报错，resilience 侧把 2
// 改成 3 会静默通过（uint8(1) 是合法常量），标签从此错位。
var (
	_ [0]struct{} = [int(resilience.CircuitStateClosed) - int(gobreaker.StateClosed)]struct{}{}
	_ [0]struct{} = [int(resilience.CircuitStateHalfOpen) - int(gobreaker.StateHalfOpen)]struct{}{}
	_ [0]struct{} = [int(resilience.CircuitStateOpen) - int(gobreaker.StateOpen)]struct{}{}
)

// ClientOption 是 Client 的配置函数类型。
type ClientOption func(*Client)

// WithBaseURL 设置客户端的基础 URL。
// 空 URL 是显式「无 baseURL」（相对路径按原样发出，直连形态）；非空值在
// 构造期校验（#169）：url.Parse 失败或 Host 为空（漏 scheme 的 "host:port"、
// 拼错的 "http:/x" 等）使 NewClient 显式返回 error——修复前坏值静默存活到
// 首个请求才以难定位的拨号错误暴露。
func WithBaseURL(u string) ClientOption {
	return func(c *Client) {
		if u == "" {
			c.baseURL = ""
			return
		}
		parsed, err := url.Parse(u)
		if err != nil || parsed.Host == "" {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithBaseURL: 非法 baseURL %q（url.Parse 失败或缺少 host；应为 scheme://host[:port] 形态，如 http://user-service:8080）", u))
			return
		}
		c.baseURL = u
	}
}

// WithTimeout 设置 HTTP 请求超时预算，同时覆盖**拨号**与**响应读取**两个
// 阶段（#90/#92）：`WithTimeout(3s)` 对不可达主机（黑洞路由/半开连接）在
// 拨号阶段即 3s 超时——修复前仅设读超时，拨号沿用 hertz 默认 30s，调用方
// 以为的 3s 实际可等 33s。
//
// 语义边界（超时语义族，另见 #87 的流式说明）：
//   - 覆盖面 = DialTimeout + ReadTimeout，各以 d 为独立上限（不是串行叠加
//     的总预算；与标准库 http.Client{Timeout} 的全生命周期覆盖不同——
//     TLS 握手计入拨号阶段，写超时不单独设，可经逃生舱
//     WithHertzOption(client.WithWriteTimeout(d)) 补充）；
//   - 仅想调读超时、保留 30s 拨号上限：WithHertzOption(client.WithClientReadTimeout(d))；
//   - 仅想调拨号：WithHertzOption(client.WithDialTimeout(d))；
//   - 拨号预算在自定义拨号器形态下的边界（#151）：WithSafeDial 全程透传（拨号
//     阶段真实受控）；WithDialFunc 注入的自定义 DialFunc 签名（func(addr)）
//     装不下预算，建连预算由拨号器自身决定；
//   - 流式响应（SSE/代理长连接/WS 升级）不能用整段读超时掐流，用 WithStream；
//   - 指标联动（#238）：WithMetrics 的 request_duration_seconds 缺省桶上界是
//     30s（与缺省读超时对齐）。把超时调得**更长**时 >30s 的时延会落 +Inf 桶、
//     长尾在直方图上不可分辨——桶上界应 ≥ 本选项的超时上限；
//   - d <= 0 是构造期非法值（#169）：hertz 直传 net.DialTimeout 后按 net 包
//     契约「negative or zero means no timeout」解析，负值/零把拨号与读双双
//     退化为无限等待，与本选项「总预算有上界」的承诺相反——NewClient 构造期
//     显式报错（#83 constructErr 口径），不静默放行。真要关超时（流式等）
//     用 WithStream 或逃生舱 WithHertzOption 显式声明。
func WithTimeout(d time.Duration) ClientOption {
	return func(c *Client) {
		if d <= 0 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithTimeout: d must be > 0, got %s——负值/零会让拨号与读超时双双退化为无限等待（net 包契约 negative or zero means no timeout）；流式等需要关闭读超时的场景用 WithStream，彻底不限经 WithHertzOption(client.WithDialTimeout(0), client.WithClientReadTimeout(0)) 显式声明", d))
			return
		}
		c.hzOpts = append(c.hzOpts,
			client.WithDialTimeout(d),
			client.WithClientReadTimeout(d),
		)
	}
}

// WithBearerToken 为所有请求设置 Bearer Token 认证。
func WithBearerToken(token string) ClientOption {
	return func(c *Client) { c.bearerToken = token }
}

// WithBasicAuth 为所有请求设置 Basic Auth 认证。
func WithBasicAuth(user, password string) ClientOption {
	return func(c *Client) {
		c.basicUser = user
		c.basicPass = password
	}
}

// WithHeaders 设置**每请求注入**的静态自定义头（#128），典型场景是静态
// API-Key（`WithHeaders(map[string]string{"X-API-Key": key})`）。
//
// 与 WithBearerToken/WithBasicAuth 同层：选项面已有的两个头注入选项是鉴权头
// 的特定形态，通用「静态自定义头」此前无一等选项，下游每个静态 API-Key 都要
// 手搓一个 WithOnBeforeRequest 闭包（3 处实证，其中 2 处纯静态）。
//
// 语义与边界：
//   - 实现为引擎预置的请求前置中间件（与 WithOnBeforeRequest 同一机制）：每个
//     请求对每个 k/v 执行 SetHeader——无条件 Set，覆盖请求上已设的同名值；
//   - 对全部请求路径生效（封装方法与裸 Hertz().Do 一致，走中间件链保证）；
//   - 用户可继续叠加自己的 OnBeforeRequest 闭包做动态签名/时间戳等：闭包注册
//     在静态头之后（内层）执行，同名键以闭包为准——静态值兜底、动态值覆盖；
//   - 多次调用 WithHeaders/WithHeader 按键合并、后写者赢（构造期语义，请求期
//     只读 map，并发安全）；
//   - 若声明了 Authorization，会覆盖 WithBearerToken/WithBasicAuth 注入的鉴权
//     头（静态头在 base 鉴权补齐之后执行 Set）——API-Key 形态的鉴权这正是
//     目标场景；Bearer/Basic 与 API-Key 混用属于罕见的显式声明，以静态头为准。
//
// 值应为常量（静态）：token 生命周期内轮换一次的场景在构造期重建 Client，
// 或经 WithOnBeforeRequest 闭包每请求现算。
func WithHeaders(headers map[string]string) ClientOption {
	return func(c *Client) {
		if len(headers) == 0 {
			return
		}
		if c.headers == nil {
			c.headers = make(map[string]string, len(headers))
		}
		for k, v := range headers {
			c.headers[k] = v
		}
	}
}

// WithHeader 设置单个静态自定义头（#128），等价 WithHeaders(map[string]string{key: value})。
// 多个头逐条声明时比拼 map 更顺手；成批声明用 WithHeaders。
func WithHeader(key, value string) ClientOption {
	return WithHeaders(map[string]string{key: value})
}

// WithCookieJar 为客户端设置 Cookie Jar。
// 通过 base 中间件在请求前注入 Cookie、响应后回收 Set-Cookie，
// 对全部请求路径生效（含裸 Hertz().Do）。
func WithCookieJar(jar http.CookieJar) ClientOption {
	return func(c *Client) { c.cookieJar = jar }
}

// WithStream 流式响应预设（#87）：关闭读超时（默认 30s 只适合短请求——
// 读超时与流式语义直接冲突，30s 硬顶会把任何长流掐死，症状是连接被远端/
// 代理静默切断、极难归因到客户端），保留拨号超时（建连阶段仍需兜底）。
//
// 适用面：SSE 转发、k8s proxy/长连接代理、WS 升级、chunked 大响应。
// 等价于 WithHertzOption(client.WithClientReadTimeout(0)) 的固化预设——
// 把「流式要关什么」的知识固化进库，不必每个消费方自己拼逃生舱选项。
//
// 语义与边界：
//   - 与 WithTimeout 按 option 顺序后者覆盖（都是 append 到 hzOpts）：
//     「预算拨号 + 不限读」写 WithTimeout(d), WithStream()；
//     「都不限」只写 WithStream()；
//   - 流的总时长预算由调用方经 ctx 控制（context.WithTimeout），引擎层
//     不替流式请求做整段超时；
//   - 引擎层 Client 的响应体是全量缓冲语义（GetJSON/DoRaw 返回时 body
//     已读尽）；真正的逐块消费经 net/http 桥接（StdClient + 本预设），
//     或直接用注入低阶 client 的 DoOnce。
func WithStream() ClientOption {
	return func(c *Client) {
		c.hzOpts = append(c.hzOpts, client.WithClientReadTimeout(0))
	}
}

// WithTLSSkipVerify 跳过 TLS 证书验证。
func WithTLSSkipVerify() ClientOption {
	return func(c *Client) {
		c.hzOpts = append(c.hzOpts, client.WithTLSConfig(&tls.Config{InsecureSkipVerify: true})) //nolint:gosec
	}
}

// WithDialFunc 注入自定义拨号函数（#74）。
// 典型用途是出站 SSRF 防护的拨号层拦截：在真正建连前校验 addr 解析出的
// IP 是否落在内网/黑名单（URL 层字面量检查挡不住 DNS rebinding）。
// dialers 可选，用于覆盖基础拨号器（缺省 DefaultDialer()）。
//
// 不再透传 Hertz 的 client.WithDialFunc：hertz 的 customDialer 在有 dialFunc 时
// **完全丢弃 tlsConfig**（pkg/app/client/option.go 的 DialConnection 直接
// `return m.dialFunc(address)`）——https 目标的 TLS 握手链路就此断裂，
// WithSafeDial 形态把明文请求静默打到 443 端口（症状是服务端 400，极难排障）。
// 本仓改为自行装配 TLS 感知拨号器 tlsAwareDialer：dialFunc 拨通裸连接后按
// hertz 传入的 tlsConfig 是否为 nil 决定是否补 TLS 握手（见 ssrf.go 实现说明）。
//
// 装配时机是 NewClient 的**末位兜底**（不再入 hzOpts）：hertz 的
// client.WithTLSConfig 会无条件覆盖 o.Dialer——WithTLSSkipVerify 排在本选项
// 之后时自定义拨号函数会被静默丢弃（SSRF 防护一并失效）。末位 append 保证
// WithDialFunc/WithSafeDial 的装配面赢。逃生舱 WithHertzOption 自带
// client.WithDialer 的例外：本选项未使用时不装配、不覆盖逃生舱的拨号器。
//
// #151：fn 的签名（func(addr)）装不下拨号预算——hertz 传入的 timeout 仅约束
// 拨号后的 TLS 握手段，建连预算由 fn 自身决定；需要 WithTimeout/WithDialTimeout
// 的拨号预算透传（判定层收编 + 预算通道）用 WithSafeDial。
//
// 与 WithSafeDial 互斥（#276）：两者都直接装配 c.dialer，后应用者会让先
// 应用者的拨号语义整体消失（尤其是 WithSafeDial 的 SSRF 判定）。同时应用
// 时构造期显式报错（setConstructErr，与 #89 同口径），不再静默由 option
// 顺序决定防护面；需要自定义拨号又保留判定时用 WithDialFunc(SafeDialFunc(nil))。
func WithDialFunc(fn network.DialFunc, dialers ...network.Dialer) ClientOption {
	return func(c *Client) {
		if !c.claimDialMode(dialModeFunc) {
			return
		}
		base := dialer.DefaultDialer()
		if len(dialers) > 0 && dialers[0] != nil {
			base = dialers[0]
		}
		c.dialer = &tlsAwareDialer{Dialer: base, fn: fn, tlsDialer: standard.NewDialer()}
	}
}

// WithHertzOption 透传任意 Hertz client 配置项（逃生舱）。
// 优先使用语义化选项（WithTimeout/WithDialFunc/WithRetryConfig 等）；
// 仅当某项 Hertz 能力尚未封装时使用，按传入顺序追加到
// client.NewClient 的选项列表尾部。
func WithHertzOption(opts ...config.ClientOption) ClientOption {
	return func(c *Client) {
		c.hzOpts = append(c.hzOpts, opts...)
	}
}

// WithTracePropagation 启用 OpenTelemetry 上下文透传(traceparent / tracestate / baggage),
// 走 Hertz client.UseAsLast 注入,在所有自定义中间件之后执行,
//
//	避免 trace 头被其他中间件覆盖或重复。
//
// propagator 通过 otel.GetTextMapPropagator() 读取(默认 W3C TraceContext + Baggage),
// 与 ekit observability/tracing 全局配置保持一致 — 调用方只需先初始化 tracer + propagator。
//
// 官方依据:https://www.cloudwego.io/zh/docs/hertz/tutorials/basic-feature/client/
// (UseAsLast 章节:"中间件设置在 ctx.lastMiddleware 中,使用 Use 设置的中间件链存放在
// ctx.mws 中,两者相对独立,只是在执行客户端中间件链的最后才执行 ctx.lastMiddleware")
func WithTracePropagation() ClientOption {
	return func(c *Client) {
		prop := otel.GetTextMapPropagator()
		c.lastMW = append(c.lastMW, func(next client.Endpoint) client.Endpoint {
			return func(ctx context.Context, req *protocol.Request, resp *protocol.Response) error {
				carrier := propagation.HeaderCarrier(make(http.Header))
				prop.Inject(ctx, carrier)
				for k, vs := range carrier {
					for _, v := range vs {
						req.Header.Set(k, v)
					}
				}
				return next(ctx, req, resp)
			}
		})
	}
}

// WithMetrics 为客户端启用 Prometheus 指标采集。
//
// registry 为 nil 时**显式回退 metrics.Registry**（#181，语义与
// resilience.NewMetrics 的 nil 回退、metrics.Init 的注册目标三处统一）：
// oekit/metrics.Registry 是平台 /metrics 端点 gather 的目标 registry，
// 缺省形态下请求指标与弹性指标都能被平台抓到。修复前 nil 回退
// prom.DefaultRegisterer——平台端点只 gather metrics.Registry，指标注册成功
// 却抓不到，可观测性静默丢失。确需进 prom 默认全局 registry 的调用方显式传
// prom.DefaultRegisterer。namespace 为空时前缀 http_client。
func WithMetrics(registry prom.Registerer, namespace string) ClientOption {
	return func(c *Client) {
		c.metrics = newClientMetrics(registry, namespace)
	}
}

// WithTarget 设置指标 target label 的值。
func WithTarget(target string) ClientOption {
	return func(c *Client) { c.target.Store(&target) }
}

// SetTarget 运行时更新 target label。
func (c *Client) SetTarget(target string) {
	c.target.Store(&target)
}

// WithCircuitBreaker 为客户端启用熔断器，使用指定的名称和配置。
//
// 拒绝语义（#235）：熔断路径的两类拒绝统一收敛——
//   - open 态拒绝（gobreaker.ErrOpenState）；
//   - **半开态探测名额耗尽**（gobreaker.ErrTooManyRequests：半开窗口内并发
//     超过 MaxRequests，缺省 1，第 2 个在 beforeRequest 被拒）；
//
// 两者都计入 breaker_rejected_total 并返回同一哨兵 ErrCircuitOpen——半开名额
// 耗尽语义上就是「熔断尚未放行」，修复前它以裸 "too many requests" 原样漏出：
// errors.Is(err, ErrCircuitOpen) 恒 false（按「打开→降级/快失败」写的分支
// 不触发，请求被当成普通上游错误走重试或兜底）、rejected 指标漏计（半开期的
// 拒绝恰是最该计的那部分）、文案还极易被误读成上游 429。
func WithCircuitBreaker(name string, settings gobreaker.Settings) ClientOption {
	return func(c *Client) {
		userOnStateChange := settings.OnStateChange
		userReadyToTrip := settings.ReadyToTrip
		userIsSuccessful := settings.IsSuccessful

		breaker := gobreaker.NewCircuitBreaker(gobreaker.Settings{
			Name:         name,
			MaxRequests:  settings.MaxRequests,
			Interval:     settings.Interval,
			Timeout:      settings.Timeout,
			ReadyToTrip:  userReadyToTrip,
			IsSuccessful: userIsSuccessful,
			// 闭包捕获 c：Option 求值时 c.metrics 可能尚未创建
			// （WithMetrics 顺序无关），运行期读取已装配的指标
			OnStateChange: func(name string, from, to gobreaker.State) {
				httpLog.Warn("circuit breaker state change", "name", name, "from", from, "to", to)
				if c.metrics != nil {
					// 类型化传递：状态不再以裸 int 跨模块流转。转换安全性由本文件
					// 顶部的编译期钉子保证（gobreaker.State 与
					// resilience.CircuitState 数值必须一致，否则此处编译失败）。
					c.metrics.rm.ObserveTransitionTyped(c.service, metricsKind,
						resilience.CircuitState(from), resilience.CircuitState(to))
				}
				if userOnStateChange != nil {
					userOnStateChange(name, from, to)
				}
			},
		})

		c.hasBreaker = true
		c.mw = append(c.mw, func(next client.Endpoint) client.Endpoint {
			return func(ctx context.Context, req *protocol.Request, resp *protocol.Response) error {
				_, execErr := breaker.Execute(func() (any, error) {
					err := next(ctx, req, resp)
					if err != nil {
						return nil, err
					}
					if code := resp.StatusCode(); code >= 500 {
						// 5xx 只计熔断失败统计，不外抛（#107）：标记错误仅在
						// Execute 内部存活，让 gobreaker（默认 IsSuccessful：
						// 非 nil 即失败；用户自定义 IsSuccessful 照常生效）把
						// 5xx 计入失败；出 Execute 后按「非 2xx 非错误」透传。
						return nil, &httpStatusError{code: code}
					}
					return nil, nil
				})
				if execErr != nil {
					// #235：open 态与**半开态名额耗尽**（ErrTooManyRequests）一起
					// 收敛——后者是真实可达的熔断拒绝路径（半开窗口并发 ≥
					// MaxRequests，缺省 1），修复前原样漏出：哨兵判定失效 +
					// rejected 指标漏计 + 文案被误读成上游 429。
					if errors.Is(execErr, gobreaker.ErrOpenState) ||
						errors.Is(execErr, gobreaker.ErrTooManyRequests) {
						if c.metrics != nil {
							c.metrics.rm.ObserveRejected(c.service, metricsKind)
						}
						return ErrCircuitOpen
					}
					// 5xx 标记错误：剥掉，响应原样交给上层——引擎层
					// handleResponse 转成携带状态码与响应体的 *ServiceError，
					// 桥接层按标准库语义返回 500 响应（#107）。修复前
					// fmt.Errorf("server error: %d") 直接外抛：响应体丢失、
					// errors.As(&ServiceError) 写法在开熔断后恒 false、
					// 桥接层「非 2xx 非错误」承诺被打破。
					var statusErr *httpStatusError
					if errors.As(execErr, &statusErr) {
						return nil
					}
					return execErr
				}
				return nil
			}
		})
	}
}

// httpStatusError 是熔断中间件内部的 5xx 标记错误（#107）：仅存活于
// breaker.Execute 内部，作用是把 5xx 计入熔断失败统计；Execute 返回后由
// 中间件剥掉（errors.As 判定），不外抛给调用方。
type httpStatusError struct{ code int }

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("server error: %d", e.code)
}

// WithRetryConfig 配置请求重试策略：次数上限交 hertz 的重试循环，
// **退避等待由 httpx 层执行**（可被 ctx 打断，#236）。
//
// 参数语义与构造期校验（#236，非法值在 NewClient 显式报错、不静默放行）：
//   - maxAttempts：总尝试次数（≥1，含首次请求）；0 = 不重试（hertz 默认 1 次）。
//     上限 maxRetryAttempts（10）——档位指数增长，无上限的尝试次数是退避放大
//     的直接来源，超出构造期报错；
//   - initDelay：指数退避基数，第 attempts 次重试等待 initDelay<<attempts
//     （首次重试 attempts=1，即 2×initDelay，与 hertz BackOffDelayPolicy 同
//     口径）；≤0 = 关闭指数退避（与 hertz 同口径）；
//   - maxDelay：单次重试延迟上限。**>0 封顶；0 = 显式「不封顶」**——此前
//     godoc 写「retry.Delay 内部封顶」而 hertz 的封顶条件是 MaxDelay > 0，
//     0 实际不封顶（文档与实现相反）；负值无意义（既非「不封顶」也非封顶），
//     构造期报错；
//   - maxJitter：随机抖动上限，实际等待 = 计算值 + [0, maxJitter)；≤0 = 不抖。
//
// 单次等待 = initDelay<<attempts + [0, maxJitter)，maxDelay>0 时封顶；
// 指数档位**溢出饱和**为 MaxInt64 而非回绕成负值（hertz 的 `Delay << attempts`
// 溢出后经 CombineDelay 的 uint64 转换被钳成 ≈292 年的等待，#236）。
//
// ⚠️ 退避可被 ctx 打断（#236）：hertz 的重试循环以裸 time.Sleep 等待、只在
// 循环顶部查 ctx.Done——退避期间取消/超时不生效，最坏睡满当前档（
// WithRetryConfig(8, 1s, 0, 0) 的第 7 档 64s），单请求总时长可放大到分钟级，
// 与 WithTimeout/WithStream「总时长预算由调用方经 ctx 控制」的承诺冲突。
// 现在等待走 select{timer, ctx.Done()}：取消立即返回，请求以 ctx.Err() 收尾，
// maxDelay=0 的「不封顶」也因此有 ctx 预算兜底。等待期间 hertz 侧
// retry.Config 的 DelayPolicy 恒 0（只传次数上限），不会重复等待。
//
// ⚠️ 重试触发条件(与 Hertz 默认不同,带幂等方法门 #85):
//
//	Hertz 官方 DefaultRetryIf 仅在幂等方法 + 网络错误时重试,不重试 5xx。
//	ekit WithRetryConfig 默认重试「幂等方法」上的 429 + 5xx + network error
//	(#234 补 429:限流此前永不重试),比 Hertz 宽,比旧版「不看方法一律重试」
//	严;幂等门只按方法判定,无 body 的 POST 同样判非幂等(#129:副作用在方法+
//	路径上,不在 payload 里)。旧版默认对 POST 等**非幂等请求**的 5xx 无条件
//	重放,网关恰好超时但后端已实际写入时会重复下单/重复创建——「保持兼容」
//	不等于「安全默认」。需要放开旧语义(任何方法都重试)时,经 WithRetryIfFunc
//	显式声明。
//
// ⚠️ Retry-After 优先(#234):重试等待先读本次响应的 Retry-After(delay-seconds
// 与 HTTP-date 双形态,解析复用 concurrency/retry/httpx.ParseRetryAfter 单源),
// 有建议即**覆盖**上面的计算退避(含抖动)、maxDelay>0 时仍封顶;没有建议才回落
// 指数退避。429/503 配 Retry-After 是限流的标准形态——修复前服务端的
// `Retry-After: 60` 被完全无视,`WithRetryConfig(3, 100ms, 1s, …)` 会在
// ~300ms 内把三个请求打回去,恰好落在限流窗口里。
//
// 官方依据:https://www.cloudwego.io/zh/docs/hertz/tutorials/basic-feature/client/
// (尝试次数与重试循环在 hertz pkg/protocol/http1/client.go 的 HostClient.Do;
// 本层接管的退避语义见 retry_backoff.go)
//
// 用法:
//
//	cli, err := httpx.NewClient("my-svc",
//	    httpx.WithRetryConfig(3, 100*time.Millisecond, 1*time.Second, 50*time.Millisecond),
//	)
func WithRetryConfig(maxAttempts uint, initDelay, maxDelay, maxJitter time.Duration) ClientOption {
	return func(c *Client) {
		// 构造期校验（#236）：ClientOption 无法返回错误，先落 constructErr，
		// NewClient 汇总显式返回（与 #83/#169 同口径）。
		if maxAttempts > maxRetryAttempts {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithRetryConfig: maxAttempts=%d 超出上限 %d——退避档位按 initDelay<<attempts 指数增长，无上限的尝试次数会把单请求退避推到分钟级乃至溢出（需要更长总窗口请调大 initDelay/maxDelay 或显式拆分重试预算）",
				maxAttempts, maxRetryAttempts))
			return
		}
		if maxDelay < 0 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithRetryConfig: maxDelay=%s 不能为负——负值既不是「封顶」也不是文档化的「0 = 不封顶」，只会被静默当成不封顶放行；需要封顶请传正值，明确不封顶请传 0",
				maxDelay))
			return
		}
		c.retryPolicy = &retryPolicy{
			maxAttempts: maxAttempts,
			initDelay:   initDelay,
			maxDelay:    maxDelay,
			maxJitter:   maxJitter,
		}
		// hertz 侧只保留尝试次数上限：退避等待已搬到 httpx 层（waitRetry，
		// 可中断），不再传 InitDelay/MaxDelay/MaxJitter/DelayPolicy——传了也
		// 因 DelayPolicy 恒 0 而全部失效，是误导性的死配置。
		c.hzOpts = append(c.hzOpts, client.WithRetryConfig(
			hertzretry.WithMaxAttemptTimes(maxAttempts),
		))
		// 默认重试条件：幂等方法门 + (5xx | network error)（#85）。
		// RetryIfFunc 必须在 client.NewClient 之后通过 SetRetryIfFunc 设置,
		// 所以这里只存到 c.retryIf,NewClient 末尾统一应用。
		//
		// **只有用户没有显式设置过谓词时才注入默认谓词**（#41）：两个 option
		// 写同一个字段时，原本是「后写者赢」⇒ 把 WithRetryIfFunc 写在
		// WithRetryConfig 之前就会让用户谓词被**无声丢弃**，退回默认谓词。
		// 现在显式谓词永远赢，与 option 顺序无关。
		if c.retryIfExplicit {
			return
		}
		c.retryIf = defaultRetryIf
	}
}

// defaultRetryIf 是 WithRetryConfig 注入的默认重试条件（#85，#129 收口，
// #234 补 429）：
//
//	幂等方法 && (network error（非 ctx 取消）| 429 | 5xx)
//
// 状态码面复用矩阵单源 concurrency/retry/httpx.Retryable（429 + 5xx）：修复前
// 只判 >= 500，**429 永不重试**——限流响应被原样交给调用方，而服务端的意图
// 是按 Retry-After 退避后重试（429 配 Retry-After 是限流的标准形态）。408 不在
// 缺省集合（Retryable 的口径）；403 + Retry-After/X-RateLimit-Remaining 这类
// 平台化限流形态（GitHub 次级限流等）经 WithRetryIfFunc 接
// RetryableWithHeaders，缺省不放开（403 大多是权限拒绝，盲目重试永远失败）。
//
// 传输层错误面复用 IsTransportRetryable：ctx 取消/超时不重试——那是调用方在
// 收手，重试只会白跑一档退避（修复前一律重试，靠循环顶部的 ctx 检查兜底）；
// 其余网络错误照旧重试。
//
// 幂等门只按方法判定（#129：无 body 的 POST 同样判非幂等——副作用在方法+路径
// 上，不在 payload 里），对 network error 同样生效——POST 超时时后端可能已
// 收到并写入，重放与 5xx 重放同样是重复下单级风险。需要旧「不看方法」语义
// 或重放 POST 的调用方经 WithRetryIfFunc 显式放开。
func defaultRetryIf(req *protocol.Request, resp *protocol.Response, err error) bool {
	if req != nil && !idempotentForRetry(req) {
		return false
	}
	if err != nil {
		return retryhttpx.IsTransportRetryable(err)
	}
	return resp != nil && retryhttpx.Retryable(resp.StatusCode())
}

// idempotentForRetry 判定请求对默认重试是否安全：只按**方法**判定——幂等
// 方法（GET/HEAD/OPTIONS/PUT/DELETE/TRACE，对齐 hertz isIdempotent 的方法集）。
//
// #129：删除旧版「无 body 即幂等」兜底（`len(req.Body()) == 0`）。空 body 的
// POST 恰恰是副作用型接口最常见的形态——副作用在**方法 + 路径**上，不在
// payload 里（`POST /pay`、`POST /orders/{id}/cancel`、`POST /users/{id}/activate`…），
// 网关超时但后端已实际写入时，重放即重复下单/重复扣款/重复取消。旧兜底把
// 风险最高的一类 POST（空 body + 纯路径语义）留在了重放区，与 #85 的幂等门
// 意图直接冲突。
//
// 确实需要重放 POST 的调用方经 WithRetryIfFunc 显式声明（显式谓词永远赢，
// 与 option 顺序无关，#41）。
func idempotentForRetry(req *protocol.Request) bool {
	switch string(req.Method()) {
	case http.MethodGet, http.MethodHead, http.MethodOptions,
		http.MethodPut, http.MethodDelete, http.MethodTrace:
		return true
	}
	return false
}

// WithRetryIfFunc 覆盖 ekit 默认重试触发条件(幂等方法门 + 429 + 5xx +
// network error,#234 起 429 属缺省可重试),由用户传自定义 predicate(更严格:
// 只对特定方法/状态码;更宽松:放开非幂等请求的重放)。
// 不调 WithRetryIfFunc 时,WithRetryConfig 注入默认条件。
//
// **显式谓词永远赢，与 option 顺序无关**（#41）：即便本 option 写在
// WithRetryConfig 之前也不会被默认谓词覆盖 ⇒ 不会再出现「以为收窄了重试、
// 实际 POST 仍被重放」这种静默失效。
func WithRetryIfFunc(fn func(req *protocol.Request, resp *protocol.Response, err error) bool) ClientOption {
	return func(c *Client) {
		c.retryIf = fn
		c.retryIfExplicit = true
	}
}

// WithEndpoints 设置静态 endpoint 列表。
//
// 与动态服务发现（WithNNS/WithServiceResolver）互斥（#89）：组合使用时
// 静态端点会被动态刷新循环在下一个刷新周期覆盖（或静态端点被静默丢弃），
// 行为随 option 顺序漂移且无告警——组合直接构造期报错（NewClient 返回
// error）。一个 Client 只能有一种端点来源；需要静态兜底 + 动态发现的
// 组合语义由 EndpointManager 的缓存降级提供（resolver 失败时保留快照）。
func WithEndpoints(endpoints ...string) ClientOption {
	return func(c *Client) {
		if c.endpointManager != nil && c.endpointManager.resolver != nil {
			c.setConstructErr(errors.New(
				"httpx: WithEndpoints 与动态服务发现（WithNNS/WithServiceResolver）互斥：静态端点会被刷新循环覆盖，一个 Client 只能有一种端点来源"))
			return
		}
		c.staticEndpoints = true
		if c.endpointManager == nil {
			c.endpointManager = c.newEndpointManager(nil, 0)
		}
		c.endpointManager.SetNodes(NodesFromEndpoints(endpoints))
	}
}

// WithNNS 启用 NNS 服务发现。
//
// nnsClient 为 nil 是构造期非法值（#163）：经 setConstructErr 使 NewClient
// 显式返回 error（与 #83/#89 的构造期冲突同口径），不再静默装上一个
// 「首个刷新 tick 即 panic、后台刷新循环永久死亡」的空转 resolver。
// 直接调用 NewNNSResolver 的场景由其自身的构造期 panic 兜底。
func WithNNS(serviceName string, nnsClient NNSClient) ClientOption {
	return func(c *Client) {
		if nnsClient == nil {
			c.setConstructErr(errors.New(
				"httpx: WithNNS: nnsClient 为 nil——动态服务发现没有可用客户端，首个刷新即失败且刷新循环会静默死亡；请传入非 nil 的 NNSClient"))
			return
		}
		c.setDynamicResolver(NewNNSResolver(serviceName, nnsClient))
	}
}

// WithServiceResolver 设置自定义服务发现解析器。
func WithServiceResolver(resolver ServiceResolver) ClientOption {
	return func(c *Client) {
		c.setDynamicResolver(resolver)
	}
}

// setDynamicResolver 安装动态 resolver 并创建带刷新循环的 EndpointManager
// （#89）：
//   - 替换已存在的 EndpointManager 前先 Stop 旧实例——旧 manager 若带刷新
//     循环，其 refreshLoop goroutine/ticker 会一直跑到进程退出（组合 option
//     反复替换时逐个泄漏）；
//   - 与静态端点（WithEndpoints）互斥：动态发现会静默丢弃静态端点，
//     构造期报错（NewClient 返回 error），行为不再随 option 顺序漂移。
func (c *Client) setDynamicResolver(resolver ServiceResolver) {
	if c.staticEndpoints {
		c.setConstructErr(errors.New(
			"httpx: WithNNS/WithServiceResolver 与静态端点（WithEndpoints）互斥：一个 Client 只能有一种端点来源"))
		return
	}
	if c.endpointManager != nil {
		c.endpointManager.Stop()
	}
	c.endpointManager = c.newEndpointManager(resolver, 30*time.Second)
}

// WithRefreshInterval 设置 endpoint 刷新间隔。
//
// d 必须为正（#276）：0/负值在构造期经 setConstructErr 拒绝（NewClient 返回
// error）。修复前不校验，同一非法值的效果取决于 option 顺序——排在
// WithServiceResolver/WithNNS 之后时用 newEndpointManager(old.resolver, d)
// 替换 manager，而 NewEndpointManager 仅在 refreshInterval>0 时启动刷新循环，
// 动态发现彻底停摆（连首次刷新都不发生）；排在解析器之前时又回落 30s 缺省，
// 同一配置两种行为。拒绝非法值后两种顺序等价：正值经
// pendingRefreshInterval 透传到 setDynamicResolver 的 manager 装配。
func WithRefreshInterval(d time.Duration) ClientOption {
	return func(c *Client) {
		if d <= 0 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithRefreshInterval(%s): 刷新间隔必须为正——0/负值会让动态发现停摆（刷新循环仅在 refreshInterval>0 时启动），且效果随 option 顺序漂移；如需关闭刷新请勿配置本选项", d))
			return
		}
		c.pendingRefreshInterval = d
		if c.endpointManager == nil {
			return
		}
		old := c.endpointManager
		old.Stop()
		m := c.newEndpointManager(old.resolver, d)
		m.SetNodes(old.GetNodes())
		c.endpointManager = m
	}
}

// WithSelector 设置节点选择器（roundrobin/random/weighted/一致性哈希等，
// 经 loadbalance.NewSelector 或 NewConsistentHashSelector 构造）。
// v0.4.0 起替代 WithBalance。
func WithSelector(sel loadbalance.Selector) ClientOption {
	return func(c *Client) {
		if sel == nil {
			return
		}
		c.pendingSelector = sel
		if c.endpointManager != nil {
			c.endpointManager.selector = sel
		}
	}
}

// WithPriorityQueue 启用请求优先级队列。
// capacity 是每级准入容量，必须 >= 1——0/负数在构造期 panic 并指明原因
// （0 会造成所有请求阻塞到 ctx 取消的死锁，见 NewPriorityQueue，#88）；
// 配置值缺省时请显式传 1。
func WithPriorityQueue(capacity int) ClientOption {
	return func(c *Client) {
		c.priorityQueue = NewPriorityQueue(capacity)
	}
}

// WithOnBeforeRequest 注册请求前置钩子。
// ⚠️ Breaking: 签名从 func(*req.Client, *req.Request) 改为
// func(ctx context.Context, req *protocol.Request)（hertz protocol 类型）。
func WithOnBeforeRequest(fn func(ctx context.Context, req *protocol.Request) error) ClientOption {
	return func(c *Client) {
		c.mw = append(c.mw, func(next client.Endpoint) client.Endpoint {
			return func(ctx context.Context, req *protocol.Request, resp *protocol.Response) error {
				if err := fn(ctx, req); err != nil {
					return err
				}
				return next(ctx, req, resp)
			}
		})
	}
}
