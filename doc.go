// Package httpx 提供 JSON HTTP 客户端。
//
// 所有 enjoydream 后端服务共享此包，统一 HTTP 调用方式。
//
// # 核心特性
//
//   - JSON 请求/响应自动序列化
//   - Prometheus 指标采集
//   - 熔断器（concurrency/breaker 矩阵规范引擎，NewBreaker/GetBreaker 构造后经
//     WithCircuitBreaker 挂载）
//   - 指数退避重试
//   - OpenTelemetry 追踪
//   - 文件上传（multipart/form-data）
//   - DoDetail：status + 原始 body（2xx 也返回）
//   - net/http 桥接层：NewRoundTripper/StdClient——存量标准库调用方一行
//     Transport 即接入熔断/重试/指标/链路（重试缺省关、显式开）
//   - WithSafeDial：出站 SSRF 防护一步启用（判定单源 pkg/urlguard）；
//     WithDialFunc/WithHertzOption 为拨号层拦截与 Hertz 原生选项的通用逃生舱
//   - WithStream：流式响应预设（关读超时、保留拨号超时）
//   - 响应体字节上限：缺省 64 MiB（与 pkg/httpjson 同口径），超限返回
//     可判定的 ErrRespBodyTooLarge；WithMaxRespBodySize 调上限、
//     WithUnboundedRespBody 显式无界；DoOnce 同口径（DoOnceOption）
//   - DoOnce：client 可注入的低阶一次性请求原语（构造→发出→读尽→返回
//     status/body；无重试/熔断，弹性语义单点在引擎层）
//
// # 构造器形态速览（#400）
//
// 仓内构造器两种失败形态并存（历史演化，选型时按此对齐预期）：
//
//   - error 形态（构造失败返回 error，可判错不中断进程）：NewClient（并列
//     panic 版 MustNewClient）、loadbalance.NewSelector/NewConsistentHashSelector；
//   - panic 形态（构造期非法输入 fail-fast，编程错误零容忍）：NewNNSResolver
//     （nil client）、NewPriorityQueue（capacity < 1）、NewEndpointManager
//     （resolver 非 nil 且 refreshInterval <= 0，#400）及其 selector 回退创建失败。
//
// 各构造器 godoc 已钉注自身形态；新调用方需要可判错形态时走 option 路径
// （WithNNS/WithSelector/WithPriorityQueue），构造错误统一汇入 NewClient 的
// error 返回（#83 constructErr 口径）。
//
// # 快速接入
//
// 创建客户端（构造失败显式返回 error，与 gormx.Open 等家族构造器一致，
// #83）：
//
//	client, err := httpx.NewClient("user-service",
//	    httpx.WithBaseURL("http://user-service:8080"),
//	    httpx.WithTimeout(5*time.Second),
//	    httpx.WithTracePropagation(),
//	)
//	if err != nil {
//	    return err
//	}
//
// 构造参数静态合法时可用 MustNewClient 一行接入。
//
// GET 请求：
//
//	var users []User
//	err = client.GetJSON(ctx, "/api/users", &users)
//
// POST 请求：
//
//	var result CreateUserResp
//	err := client.PostJSON(ctx, "/api/users", req, &result)
//
// 需要状态码与原始响应体时用 DoDetail（2xx 也返回 body；非 2xx 额外返回
// *ServiceError）：
//
//	status, body, err := client.DoDetail(ctx, http.MethodPost, "/api/users", req)
//
// # 流式响应与超时语义
//
// 默认配置注入 30s 拨号/读/写三段超时（#400 起写超时与拨号/读对称，此前
// 写超时不设 = hertz 零值不限）——**只适合短请求**。读超时是「响应必须
// 在 30s 内读完」的硬顶，对流式响应（SSE 转发、k8s proxy 长连接、WS
// 升级、chunked 大响应）会静默掐断长流（症状是连接被远端/代理切断，
// 极难归因到客户端读超时）。流式场景必须显式关读超时：
//
//	client, err := httpx.NewClient("k8s-proxy",
//	    httpx.WithStream(), // 关读超时 + 保留拨号超时（#87）
//	)
//
// 超时语义族：WithTimeout(d) 同时覆盖拨号与读取（各以 d 为独立上限，
// 非全生命周期总预算）；仅调读/拨号单项经 WithHertzOption
// (client.WithClientReadTimeout / WithDialTimeout)；写超时经一等入口
// WithWriteTimeout(d)（#400，缺省 30s 与拨号/读对称）。流式的总时长预算由
// 调用方经 ctx 控制（取消/截止对 SSE 等流式响应的排水阶段同样生效，#465）。
// 注意引擎层 DoRaw/DoJSON 是全量缓冲语义，不适用于长驻 SSE 端点——它会
// 持续排水直到流收尾、响应体超限或 ctx 到期；逐块消费经 net/http 桥接
// （StdClient + WithStream）。
//
// # 出站 SSRF 防护
//
// 调用方 URL 来自不受信输入时做两层检查：URL 层字面量拒绝内网 IP/主机名
// （pkg/urlguard 的 IsBlockedURL / Guard.CheckURL）；拨号层用一等入口
// WithSafeDial 一步启用（#168，判定单源 pkg/urlguard：解析 IP 全量预检 +
// 实际 RemoteAddr 端点核对闭合重解析 TOCTOU，防 DNS rebinding，含
// Happy-Eyeballs 覆盖）。WithDialFunc 是通用拨号注入逃生舱——它本身不做
// 任何 SSRF 校验，不要再照旧例手搓判定面（判定规则单源在 pkg/urlguard，
// 手搓会与收编后的判定漂移）。详见 README「出站 SSRF 防护套路」。
//
// # 监控集成
//
// 使用 WithMetrics 启用 Prometheus 指标：
//
//	client, err := httpx.NewClient("user-service",
//	    httpx.WithMetrics(metrics.Registry, "myservice"),
//	)
//
// 指标包括（namespace 未显式指定时前缀为 http_client）：
//   - {ns}_requests_total{service, target, method, status_code}
//   - {ns}_request_duration_seconds{service, target, method}
//   - {ns}_requests_in_flight{service, target, method}
//
// 记账口径（拒绝也在请求面可见，#356）：
//   - requests_total 记每次出站请求尝试，status_code 取值为：真实 HTTP 状态码
//     （成功）、"0"（传输层失败/无状态码）、StatusCodeRejected（熔断拒绝）、
//     StatusCodeRejectedPriority（分级准入拒绝）；
//   - requests_in_flight 与 request_duration 只覆盖真正进入传输面的请求——
//     熔断/准入拒绝发生在发请求之前，不计在飞、不观测耗时。
//
// 同一 Registry + namespace 下创建多个 Client 是安全的：同名指标自动复用
// 已注册的 collector。禁止 host/IP/port/path 等高基数 label。
//
// # 熔断器
//
// 使用 WithCircuitBreaker 启用熔断保护（实例由调用方以矩阵规范引擎
// concurrency/breaker 构造——同一熔断器可跨 Client/GetBreaker 共享）：
//
//	client := httpx.MustNewClient("user-service",
//	    httpx.WithCircuitBreaker(breaker.NewBreaker("user-service",
//	        breaker.WithConsecutiveFailures(6),
//	        breaker.WithCooldown(30*time.Second),
//	    )),
//	)
//
// 熔断器状态变化会自动记录到日志并计入 resilience 指标；拒绝返回哨兵
// ErrCircuitOpen（errors.Is 判定，网络错误与 5xx 计熔断失败，非 2xx 非错误
// 不计）。
//
// # 错误处理
//
// 返回 ServiceError 类型，包含服务名、操作、状态码和响应体：
//
//	var svcErr *httpx.ServiceError
//	if errors.As(err, &svcErr) {
//	    log.Printf("service: %s, action: %s, code: %d, message: %s",
//	        svcErr.Service, svcErr.Action, svcErr.Code, svcErr.Message)
//	}
//
// 生命周期: Experimental
package httpx
