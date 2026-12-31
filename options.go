package httpx

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net/http"
	"net/textproto"
	"net/url"
	"slices"
	"time"

	"github.com/cloudwego/hertz/pkg/app/client"
	hertzretry "github.com/cloudwego/hertz/pkg/app/client/retry"
	"github.com/cloudwego/hertz/pkg/common/config"
	hertzerrors "github.com/cloudwego/hertz/pkg/common/errors"
	"github.com/cloudwego/hertz/pkg/network"
	"github.com/cloudwego/hertz/pkg/network/dialer"
	"github.com/cloudwego/hertz/pkg/network/standard"
	"github.com/cloudwego/hertz/pkg/protocol"
	breaker "github.com/oekit/concurrency/breaker"
	retryhttpx "github.com/oekit/concurrency/retry/httpx"
	"github.com/oekit/httpx/loadbalance"
	pkgerrors "github.com/oekit/pkg/errors"
	prom "github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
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
//     TLS 握手计入拨号阶段，写超时不在此列，经一等入口 WithWriteTimeout(d)
//     单独调（#400）；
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

// WithWriteTimeout 设置写超时上限（#400）。
//
// 此前写超时无一等入口：NewClient 缺省只设拨号/读 30s，hertz 的 WriteTimeout
// 零值语义 = 不限——慢接收端下写操作可无限期挂住，读有 30s 硬顶、写没有的
// 超时面不对称。v0.16.x 起 NewClient 缺省补写超时 30s（与拨号/读上界对称），
// 本选项用于显式调优：
//
//	c, err := httpx.NewClient("svc", httpx.WithWriteTimeout(10*time.Second))
//
// d <= 0 是构造期非法值（#169 同律）：net 包契约「negative or zero means no
// timeout」会把写超时静默退化为无限等待，与本仓「预算有上界」的缺省承诺
// 相反——NewClient 构造期显式报错（#83 constructErr 口径），不静默放行。
// 真要关写超时经逃生舱 WithHertzOption(client.WithWriteTimeout(0)) 显式声明。
//
// 与 WithTimeout 互不覆盖：WithTimeout 只落拨号/读两相（见其文档「覆盖面」），
// 写相独立；流式（WithStream）只关读超时，写超时上限对逐块写无影响。
func WithWriteTimeout(d time.Duration) ClientOption {
	return func(c *Client) {
		if d <= 0 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithWriteTimeout: d must be > 0, got %s——负值/零会把写超时静默退化为无限等待（net 包契约 negative or zero means no timeout）；缺省写超时为 30s，确需不限经逃生舱 WithHertzOption(client.WithWriteTimeout(0)) 显式声明", d))
			return
		}
		c.hzOpts = append(c.hzOpts, client.WithWriteTimeout(d))
	}
}

// DefaultMaxRespBodySize 是响应体字节上限的缺省值（64 MiB，#459）：
// 与同生态 pkg/httpjson 的缺省 maxBody 对齐。引擎层 Client 的响应体是全量
// 缓冲语义（GetJSON/DoRaw/DoDetail/Upload*/桥接层 RoundTrip），被劫持/恶意
// 上游返回超大响应时此前没有任何字节上限、进程内存会被打到与响应体等量级
// （DoRaw 路径内部多次拷贝实际放大约 6x）；本缺省使此类响应在超限时以
// [ErrRespBodyTooLarge] 中止，不再继续读入内存。DoOnce 共用同一缺省值。
const DefaultMaxRespBodySize = 64 << 20 // 64 MiB

// WithMaxRespBodySize 设置引擎层响应体字节上限（#459）：缺省
// [DefaultMaxRespBodySize]（64 MiB）。对所有经 Client 的请求路径生效：
// GetJSON/PostJSON/DoRaw/DoDetail/Upload*/DoCodec 与桥接层
// NewRoundTripper/StdClient（共用 exec/doWithLBDone 骨架）。
//
// 语义与边界：
//   - 超限时请求以包装 [ErrRespBodyTooLarge] 的错误收尾（errors.Is 可判定），
//     响应体不会被全量读入内存；非 2xx 响应的错误体摘要同样受此上限约束；
//   - 固定 Content-Length、chunked（无 Content-Length）、identity 三种响应体
//     形态统一判限；hertz 对 SSE（Content-Type: text/event-stream 且无
//     Content-Length）走 BodyStream 分支，本层再按同一上限有界读尽，不留
//     「改一个 Content-Type 即绕过上限」的缺口；流式响应体排水阶段受
//     调用方 ctx 取消/截止约束（#465），超限先断连再返回
//     [ErrRespBodyTooLarge]，不做对无限流无界的优雅跳余；引擎层
//     DoRaw/DoJSON 是全量缓冲语义，长驻 SSE 端点应在 ctx 预算内使用或
//     改经 net/http 桥接逐块消费；
//   - 默认重试条件（WithRetryConfig）不重试超限：同一上游同一上限重试只会
//     再撞限，与 hertz http1 客户端「ErrBodyTooLarge 不重试」同口径；
//   - n <= 0 是构造期非法值（#169 口径）：NewClient 显式报错，不静默放行——
//     无界不是数值 0 的隐式语义，确需无界经 [WithUnboundedRespBody] 具名
//     显式开启；
//   - 与 [WithUnboundedRespBody] 按 option 顺序后者覆盖（都写入同一 hertz
//     配置项）；流式超大响应（如 legitimately 超过 64 MiB 的下载）经
//     WithMaxRespBodySize 调大或 WithUnboundedRespBody 显式放开。
func WithMaxRespBodySize(n int) ClientOption {
	return func(c *Client) {
		if n <= 0 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithMaxRespBodySize: n must be > 0, got %d——缺省上限 %d 字节（64 MiB）；确需无界请用 WithUnboundedRespBody 显式声明", n, DefaultMaxRespBodySize))
			return
		}
		c.maxRespBodySize = n
		c.hzOpts = append(c.hzOpts, clientWithMaxRespBodySize(n))
	}
}

// WithUnboundedRespBody 显式关闭引擎层响应体字节上限（#459）：这是唯一的
// 「无界档」，必须具名显式开启（缺省上限 [DefaultMaxRespBodySize] 64 MiB）。
//
// 仅用于确认响应体可控（自有可信上游、大文件下载经流式预设等）的调用方；
// 开启后超大响应会被全量读入内存，退回到无上限行为。与
// [WithMaxRespBodySize] 按 option 顺序后者覆盖。
func WithUnboundedRespBody() ClientOption {
	return func(c *Client) {
		c.maxRespBodySize = -1
		c.hzOpts = append(c.hzOpts, clientWithMaxRespBodySize(0))
	}
}

// clientWithMaxRespBodySize 透传 hertz 的 MaxResponseBodySize：>0 时 http1
// 客户端 ReadRespBody/ReadRespBodyStream 超限返回 errs.ErrBodyTooLarge，
// 0 表示不限（hertz v0.10.6 未导出对应的 client.WithXxx 语义化选项，此处
// 自行装配 config.ClientOption，走 hertz 公开字段而非内部实现）。
func clientWithMaxRespBodySize(n int) config.ClientOption {
	return config.ClientOption{F: func(o *config.ClientOptions) {
		o.MaxResponseBodySize = n
	}}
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
//     只读 map，并发安全）；键名按 textproto.CanonicalMIMEHeaderKey 规范化，
//     大小写不同的同名头视为同一个键（如 WithHeader("X-API-Key", a) 后再
//     WithHeader("x-api-key", b) 结果为 b）；
//   - 头名/头值在构造期做 RFC 7230 校验（#420）：头名必须是合法 token（拒空串、
//     空格、冒号、CR/LF 与控制字符），头值拒 CR/LF/NUL 等控制字符（防请求头
//     注入）；非法值经 setConstructErr 使 NewClient 显式报错，不再放行到请求期；
//   - 同一 map 内若规范化后多个键冲突且取值不同（如同时写 "X-API-Key" 与
//     "x-api-key" 两个不同值），构造期经 setConstructErr 显式报错（不依赖
//     map 随机遍历顺序决定赢家）；取值相同的重复键视为同一赋值、不报错；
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
		// 排序后处理：同 map 规范化冲突的报错内容与处理顺序确定，不随 map
		// 遍历随机性漂移。
		keys := make([]string, 0, len(headers))
		for k := range headers {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		canonical := make(map[string]string, len(headers))
		for _, k := range keys {
			if !validHeaderFieldName(k) {
				c.setConstructErr(pkgerrors.Newf(
					"httpx: WithHeaders: 非法头名 %q（必须为 RFC 7230 token 字符，不得为空或含空格/冒号/CR/LF/控制字符）", k))
				return
			}
			if !validHeaderFieldValue(headers[k]) {
				c.setConstructErr(pkgerrors.Newf(
					"httpx: WithHeaders: 头 %q 的值含非法字符（不得含 CR/LF/NUL 等控制字符，防止请求头注入）", k))
				return
			}
			ck := textproto.CanonicalMIMEHeaderKey(k)
			if ck == "" {
				c.setConstructErr(pkgerrors.Newf(
					"httpx: WithHeaders: 非法头名 %q（无法规范化为合法 HTTP 头）", k))
				return
			}
			if prev, dup := canonical[ck]; dup && prev != headers[k] {
				c.setConstructErr(pkgerrors.Newf(
					"httpx: WithHeaders: 头 %q 规范化后重复且取值冲突（%q vs %q）——同一 map 请使用单一大小写",
					ck, prev, headers[k]))
				return
			}
			canonical[ck] = headers[k]
		}
		if c.headers == nil {
			c.headers = make(map[string]string, len(canonical))
		}
		for k, v := range canonical {
			c.headers[k] = v
		}
	}
}

// WithHeader 设置单个静态自定义头（#128），等价 WithHeaders(map[string]string{key: value})。
// 多个头逐条声明时比拼 map 更顺手；成批声明用 WithHeaders。
func WithHeader(key, value string) ClientOption {
	return WithHeaders(map[string]string{key: value})
}

// validHeaderFieldName 按 RFC 7230 token 字符集校验 HTTP 头名（#420）：
// textproto.CanonicalMIMEHeaderKey 只对空串返回空串，含空格/冒号/CRLF 的
// 非法头名会原样返回，不能单靠规范化结果判合法。
func validHeaderFieldName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '!' || c == '#' || c == '$' || c == '%' || c == '&' ||
			c == '\'' || c == '*' || c == '+' || c == '-' || c == '.' ||
			c == '^' || c == '_' || c == '`' || c == '|' || c == '~':
		default:
			return false
		}
	}
	return true
}

// validHeaderFieldValue 校验 HTTP 头值（#420）：允许 HTAB、可见 ASCII 与
// obs-text（>=0x80），拒绝 CR/LF/NUL 及其他控制字符/DEL（请求头注入面）。
func validHeaderFieldValue(v string) bool {
	for i := 0; i < len(v); i++ {
		c := v[i]
		if c == '	' || (c >= 0x20 && c != 0x7f) {
			continue
		}
		return false
	}
	return true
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
//     不替流式请求做整段超时；ctx 取消/截止对响应体排水阶段同样生效，
//     即时以 ctx.Err() 返回并断开底层连接（#465）；
//   - 引擎层 Client 的响应体是全量缓冲语义（GetJSON/DoRaw 返回时 body
//     已读尽）；真正的逐块消费经 net/http 桥接（StdClient + 本预设），
//     或直接用注入低阶 client 的 DoOnce。
//   - 本预设只关读超时，不放开响应体字节上限（缺省
//     [DefaultMaxRespBodySize] 64 MiB，#459）：流式大响应超限时同样以
//     [ErrRespBodyTooLarge] 收尾，确认体量可控的调用方经
//     WithMaxRespBodySize 调大或 WithUnboundedRespBody 显式放开。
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
// prom.DefaultRegisterer。nil 判定含 typed-nil（(*prom.Registry)(nil) 与
// 无类型 nil 同判回退，#466），不再在注册点以裸 runtime panic 失败。
// namespace 为空时前缀 http_client。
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

// WithCircuitBreaker 为客户端挂载熔断器：brk 由调用方以矩阵规范引擎构造
// （concurrency/breaker 的 NewBreaker / GetBreaker），httpx 不再内置第二套
// 熔断实现（gobreaker 双引擎已合一删除）。
//
// BREAKING（0.x minor 改签名）：旧签名 `WithCircuitBreaker(name string,
// settings gobreaker.Settings)` 随 sony/gobreaker 依赖一并删除，迁移：
//
//	// 旧（gobreaker.Settings）
//	httpx.WithCircuitBreaker("user-service", gobreaker.Settings{
//	    Interval: 10 * time.Second, Timeout: 30 * time.Second,
//	    ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures > 5 },
//	})
//	// 新（concurrency/breaker）
//	httpx.WithCircuitBreaker(breaker.NewBreaker("user-service",
//	    breaker.WithBreakerWindow(breaker.DefaultBuckets, breaker.DefaultWindow/breaker.DefaultBuckets),
//	    breaker.WithCooldown(30*time.Second),
//	    breaker.WithConsecutiveFailures(6),
//	))
//
// 语义映射：ReadyToTrip(ConsecutiveFailures>N) → WithConsecutiveFailures(N+1)；
// Timeout（open→half-open）→ WithCooldown；Interval → WithBreakerWindow；
// MaxRequests 无对应（canonical 半开同时只放一个挂起探测）；OnStateChange →
// 构造期 WithBreakerStateChangeHandler / WithBreakerStateChangeEvent（实例归
// 调用方所有，httpx 不再代接线用户回调）；IsSuccessful → 无对应（httpx 的
// 失败判定固定为「网络错误与 5xx」，需要自定义分类的调用方在传入前自行
// 装饰 Breaker——在 Allow 返回的 Promise 上改写 Pass/Fail 即可）。
//
// brk 为 nil 是构造期非法值（fail-fast，#169 同口径）：经 setConstructErr 使
// NewClient 显式返回 error，不静默装上一个「每请求必 panic」的空熔断。
//
// httpx 的观测面（状态迁移日志 + resilience 指标 + 拒绝计数）在放行/回报
// 边界取样 State() diff 出迁移——实例注入形态下事件回调归构造方接线，详见
// circuit_breaker.go 的 breakerObserver。
//
// 失败判定（固定口径，与旧版缺省一致）：网络错误与 5xx 计熔断失败；
// 4xx/3xx 等「非 2xx 非错误」不计（#107/#140）。5xx 不外抛（#107）：
// 引擎层 handleResponse 仍转出携带状态码与响应体的 *ServiceError。
//
// 拒绝语义（#235 口径保持）：open 态拒绝与 half-open 态探测在飞拒绝都计入
// breaker_rejected_total 并返回同一哨兵 ErrCircuitOpen——半开被拒语义上就是
// 「熔断尚未放行」，errors.Is 全链可判定。
//
// ctx 已取消的请求在 Allow 处短路返回 ctx.Err()，不消耗熔断统计（canonical
// 熔断器契约；gobreaker 时代取消被计为一次失败——口径随引擎统一，取消是
// 调用方收手，不该惩罚对端）。请求执行期间（next 返回）的 context.Canceled
// 同样不计失败（不调用 p.Fail）：否则 cancel 风暴仍可把健康依赖熔断。
func WithCircuitBreaker(brk breaker.Breaker) ClientOption {
	return func(c *Client) {
		if isNilInterface(brk) {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithCircuitBreaker: breaker 为 nil——熔断器实例必须由调用方以 breaker.NewBreaker/GetBreaker 构造后传入，nil 会让熔断中间件在首个请求即 panic；不需要熔断请勿调用本选项"))
			return
		}
		c.hasBreaker = true
		obs := newBreakerObserver(brk)
		c.mw = append(c.mw, func(next client.Endpoint) client.Endpoint {
			return func(ctx context.Context, req *protocol.Request, resp *protocol.Response) error {
				obs.sample(c) // 拾取上一次放行/回报之后的迁移（并发共享 breaker 时）
				p, allowErr := brk.Allow(ctx)
				obs.sample(c) // 速率型触发（closed→open）发生在 Allow 内部
				if allowErr != nil {
					// #235：open 态拒绝与 half-open 态探测在飞拒绝统一收敛——
					// canonical 引擎两者返回同一哨兵，rejected 计数 + ErrCircuitOpen。
					if errors.Is(allowErr, breaker.ErrCircuitOpen) {
						obs.rejected(c)
						// #356：请求面补一个可区分的数据点——熔断拒绝发生在请求发出
						// 之前，请求级指标中间件（链内层）根本不会执行，requests_total /
						// requests_in_flight / request_duration 全无样本 ⇒ 熔断风暴期间
						// 请求面全盲。显式计入 requests_total（status_code 取拒绝哨兵，
						// 与成功/传输失败可区分）；in_flight 与 duration 不动（见
						// setupMetricsMiddleware 的记账口径）。
						c.recordRequestRejected(string(req.Method()), StatusCodeRejected)
						return ErrCircuitOpen
					}
					// ctx 已取消/超时：调用方收手，不消耗熔断统计，错误原样上抛
					// （与 hertz 其余 ctx 错误路径同形态）。
					return allowErr
				}
				execErr := next(ctx, req, resp)
				if execErr == nil {
					if code := resp.StatusCode(); code >= 500 {
						// 5xx 只计熔断失败统计，不外抛（#107）：标记错误仅在
						// 熔断中间件内部存活，把 5xx 计入失败；随后剥掉，
						// 响应按「非 2xx 非错误」透传给引擎层/桥接层。
						execErr = &httpStatusError{code: code}
					}
				}
				// context.Canceled（含包装链）是调用方主动收手，不计熔断失败：
				// 否则调用方取消请求的并发风暴会把健康依赖熔断。p.Pass 闭合
				// 本次承诺（避免半开探测挂起等待），与 canonical Breaker 的
				// FailureGen ctx 门同口径。
				if execErr != nil && !errors.Is(execErr, context.Canceled) {
					p.Fail() // 网络错误与 5xx 计失败（fixed 口径，见函数注释）
				} else {
					p.Pass()
				}
				obs.sample(c) // 计数型触发（closed→open）与探测回报迁移发生在 Pass/Fail
				// 5xx 标记错误：剥掉，响应原样交给上层——引擎层
				// handleResponse 转成携带状态码与响应体的 *ServiceError，
				// 桥接层按标准库语义返回 500 响应（#107）。
				var statusErr *httpStatusError
				if errors.As(execErr, &statusErr) {
					return nil
				}
				return execErr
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
//     口径）；0 = 显式关闭指数退避（与 concurrency/retry #136「零退避请显式
//     设 0」同口径）；负值无意义（既非「关闭退避」也非有效基数），构造期
//     报错（#438——此前负值与 0 同路被静默当成关闭退避，退避消失成热重试）；
//   - maxDelay：单次重试延迟上限。**>0 封顶；0 = 显式「不封顶」**——此前
//     godoc 写「retry.Delay 内部封顶」而 hertz 的封顶条件是 MaxDelay > 0，
//     0 实际不封顶（文档与实现相反）；负值无意义（既非「不封顶」也非封顶），
//     构造期报错；
//   - maxJitter：随机抖动上限，实际等待 = 计算值 + [0, maxJitter)；0 = 显式
//     不抖；负值无意义（既非「不抖」也非有效抖动上限），构造期报错（#438）。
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
// 与 HTTP-date 双形态,解析复用 pkg/httpjson.ParseRetryAfter 单源),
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
		if initDelay < 0 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithRetryConfig: initDelay=%s 不能为负——负值既不是「指数退避基数」也不是文档化的「0 = 关闭退避」，只会被静默当成关闭退避（重试零等待、热重试）放行；需要退避请传正值，明确关闭退避请传 0",
				initDelay))
			return
		}
		if maxDelay < 0 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithRetryConfig: maxDelay=%s 不能为负——负值既不是「封顶」也不是文档化的「0 = 不封顶」，只会被静默当成不封顶放行；需要封顶请传正值，明确不封顶请传 0",
				maxDelay))
			return
		}
		if maxJitter < 0 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithRetryConfig: maxJitter=%s 不能为负——负值既不是「抖动上限」也不是文档化的「0 = 不抖」，只会被静默当成不抖动放行；需要抖动请传正值，明确不抖请传 0",
				maxJitter))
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
		// #459：响应体超限是确定性终态（同一上游同一上限重试只会再撞限、
		// 空烧重试预算），与 hertz http1 客户端 ErrBodyTooLarge 不重试同口径。
		if errors.Is(err, hertzerrors.ErrBodyTooLarge) {
			return false
		}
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
// **本 option 只提供「重试条件」，不提供「尝试次数」**（#476）：单独使用
// 不会开启重试——hertz 侧最大尝试次数仍为 1，谓词一次都不会被调用（与
// 「重试条件不满足」不可区分，静默无重试）。要真正发生重试必须另行搭配：
//
//   - WithRetryConfig(maxAttempts, ...)：尝试次数 + 退避等待（推荐）；
//   - WithHertzOption(client.WithRetryConfig(hertzretry.WithMaxAttemptTimes(n)))：
//     逃生舱，由 hertz 侧执行重试与退避。
//
// 未搭配上述任一项时，NewClient 在构造期记一条 WARN 点名「谓词不会被调用，
// 需配 WithRetryConfig」（#476）；构造仍成功（不改变既有调用的返回语义）。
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
		if isNilInterface(nnsClient) {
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
		if isNilInterface(sel) {
			return
		}
		c.pendingSelector = sel
		if c.endpointManager != nil {
			c.endpointManager.selector = sel
		}
	}
}

// WithPriorityQueue 启用请求优先级队列。
// capacity 是每级准入容量，必须 >= 1（0 会造成所有请求阻塞到 ctx 取消的
// 死锁，见 NewPriorityQueue，#88）；配置值缺省时请显式传 1。非法容量在
// 构造期经 constructErr 使 NewClient 返回 error（不再在 option 应用期 panic）。
func WithPriorityQueue(capacity int) ClientOption {
	return func(c *Client) {
		if capacity < 1 {
			c.setConstructErr(pkgerrors.Newf(
				"httpx: WithPriorityQueue: capacity must be >= 1, got %d（配置缺省/为零时请显式传 1）",
				capacity))
			return
		}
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
