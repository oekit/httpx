package httpx

import (
	"context"
	"fmt"
	"io"
	"net/http"

	errors "github.com/oekit/pkg/errors"
)

// DoOnceOption 是 [DoOnce] 的配置函数类型（#459）。选项在发请求之前应用；
// 非法值显式返回 error（不发请求、不静默放行）。
type DoOnceOption func(*doOnceConfig) error

type doOnceConfig struct {
	maxBodySize int64 // >0 字节上限；0 = 显式无界（WithDoOnceUnboundedBody）
}

// defaultDoOnceConfig 是 DoOnce 的缺省配置：响应体上限与引擎层 Client /
// pkg/httpjson 同口径（DefaultMaxRespBodySize = 64 MiB，#459）。
func defaultDoOnceConfig() doOnceConfig {
	return doOnceConfig{maxBodySize: DefaultMaxRespBodySize}
}

// WithDoOnceMaxBodySize 设置 [DoOnce] 的响应体字节上限（缺省
// [DefaultMaxRespBodySize] = 64 MiB，与引擎层 Client / pkg/httpjson 同口径，
// #459）。
//
// n <= 0 是非法值：DoOnce 在发请求前显式返回 error——无界不是数值 0 的隐式
// 语义，确需无界经 [WithDoOnceUnboundedBody] 具名显式开启（与
// WithMaxRespBodySize 同律）。
//
// 超限时 DoOnce 返回 (status, nil, err)，err 包装 [ErrRespBodyTooLarge]
// （errors.Is 可判定），响应体不会被全量读入内存、响应体仍被关闭。
func WithDoOnceMaxBodySize(n int64) DoOnceOption {
	return func(cfg *doOnceConfig) error {
		if n <= 0 {
			return fmt.Errorf("httpx: WithDoOnceMaxBodySize: n must be > 0, got %d——缺省上限 %d 字节（64 MiB）；确需无界请用 WithDoOnceUnboundedBody 显式声明", n, DefaultMaxRespBodySize)
		}
		cfg.maxBodySize = n
		return nil
	}
}

// WithDoOnceUnboundedBody 显式关闭 [DoOnce] 的响应体字节上限（#459）：这是
// 唯一的「无界档」，必须具名显式开启。开启后响应体退回全量无上限读入内存，
// 仅用于确认响应体可控的自有可信上游。
func WithDoOnceUnboundedBody() DoOnceOption {
	return func(cfg *doOnceConfig) error {
		cfg.maxBodySize = 0
		return nil
	}
}

// DoOnce 一次性低阶请求原语：发出请求 → 读尽响应体 → 返回
// (status, body, err)（#91）。
//
// 定位：服务里「共享 *http.Client（自定义 Transport：SSRF 拨号/链路透传）
// + 轻量请求骨架」的形态此前没有库级原语，各服务自收敛一份，收敛点又因
// client 不可注入被绕开（openclaw 实录：需要不挂 urlguard 的 loopback
// 客户端时整份 NewRequest/Do/ReadAll/状态码判定重新手搓）。
//
// 语义与边界：
//   - client 由调用方注入：hc 为 nil 时用 http.DefaultClient。挂不挂 SSRF
//     防护（Transport 包 urlguard）、什么连接池、什么超时，都是宿主决策——
//     本原语不做任何拨号/传输假设；
//   - 不做重试/熔断/负载均衡：弹性语义单点在 NewClient 引擎层，本原语与
//     引擎层组合会造成复合重试；需要弹性时直接用 Client；
//   - 非 2xx 不是错误（标准库语义）：调用方自行判定 status；body 仅在
//     err == nil 时有效（读 body 中途出错时 status 仍返回、body 为 nil）；
//   - ctx 非 nil 时覆盖 req 自带的 context（req.WithContext）；总时长
//     预算经 ctx 控制；
//   - 响应体按字节上限有界读尽并关闭（body Close 后返回，#459）：缺省上限
//     [DefaultMaxRespBodySize]（64 MiB），超限返回包装 [ErrRespBodyTooLarge]
//     的错误（status 仍返回、body 为 nil、响应体已关闭），不会把超大响应
//     全量读进内存——与引擎层 Client / pkg/httpjson 同口径；调整上限经
//     WithDoOnceMaxBodySize，确需无界经 WithDoOnceUnboundedBody 显式声明；
//   - 适合 JSON/文本等可控体量的响应；超大响应的流式消费不要经本原语缓冲。
func DoOnce(ctx context.Context, hc *http.Client, req *http.Request, opts ...DoOnceOption) (status int, body []byte, err error) {
	if req == nil {
		return 0, nil, errors.New("httpx: DoOnce: nil request")
	}
	cfg := defaultDoOnceConfig()
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if oerr := opt(&cfg); oerr != nil {
			return 0, nil, oerr
		}
	}
	if hc == nil {
		hc = http.DefaultClient
	}
	if ctx != nil {
		req = req.WithContext(ctx)
	}

	// G704（taint：目标 URL 来自入参）是本原语的设计前提而非缺陷：client
	// 与请求目标都由宿主注入，SSRF 防护挂在注入 client 的 Transport 上
	// （如 WithSafeDial 的 urlguard 拨号拦截），库级不替宿主做拦截。
	resp, err := hc.Do(req) //nolint:gosec // G704: 目标由调用方注入，防护在注入的 client 上（见上）
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	status = resp.StatusCode
	var reader io.Reader = resp.Body
	if cfg.maxBodySize > 0 {
		// 多读 1 字节判超限：读到 max+1 即证明响应体超过上限，不把完整
		// 超大响应体读进内存（#459）。
		reader = io.LimitReader(resp.Body, cfg.maxBodySize+1)
	}
	body, err = io.ReadAll(reader)
	if err != nil {
		return status, nil, errors.Wrapf(err, "httpx: DoOnce: read response body (status %d)", status)
	}
	if cfg.maxBodySize > 0 && int64(len(body)) > cfg.maxBodySize {
		return status, nil, fmt.Errorf("%w: httpx: DoOnce: 响应体超过上限 %d 字节（status %d；WithDoOnceMaxBodySize 调整上限，确需无界经 WithDoOnceUnboundedBody 显式开启）",
			ErrRespBodyTooLarge, cfg.maxBodySize, status)
	}
	return status, body, nil
}
