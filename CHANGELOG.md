# Changelog — oekit/httpx

由 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来。所有 notable 变更记录如下。


## [Unreleased]

- **feat(httpx)**：`WithDialFunc(fn network.DialFunc, dialers ...network.Dialer)`
  与 `WithHertzOption(opts ...config.ClientOption)`——拨号层/原生 Hertz 选项
  透传，支撑出站 SSRF 防护（拨号层解析后 IP 校验）与未封装能力的逃生舱
  （[#5](https://github.com/oekit/httpx/issues/5)）
- **feat(httpx)**：`DoDetail(ctx, method, path, body) (status int, respBody []byte, err error)`——
  返回状态码与原始响应体（2xx 也带 body；非 2xx 同时返回 status/body 与
  *ServiceError），弥补 DoJSON 仅在错误里携带 body 的缺口
  （[#5](https://github.com/oekit/httpx/issues/5)）
- docs: README 新增「出站 SSRF 防护套路」——URL 层字面量检查 + 拨号层
  解析后 IP 检查双层防线（DNS rebinding 场景）
  （[#5](https://github.com/oekit/httpx/issues/5)）

## [v0.2.0] — 2026-10-16

- feat(httpx): 新增一致性哈希负载均衡 `ConsistentHashBalance`——同一 key 稳定路由同一
  endpoint，实例增减仅相邻键重映射（对比 HashBalance 裸 mod 的全量重排）：虚拟副本默认
  100（FNV-1a 64，标准库零依赖）；key 缺省取请求路径，`WithConsistentKeyFunc` 可定制
  （如同租户取 header）；实现 `WeightedBalanceStrategy`——实例权重按均值归一折算虚拟
  副本数（clamp [1, 4×base]），注册中心权重配置照常生效；环重建带变更检测 + 双重检查锁，
  并发 Pick 安全

## [v0.1.6] — 2026-10-16

- refactor(httpx): `ErrCircuitOpen` 下沉为 `concurrency/breaker` 规范哨兵的别名，错误消息逐字不变（"circuit breaker is open"）。gobreaker 熔断路径与 adaptive 熔断器（concurrency/breaker）拒绝时返回同一 sentinel，`errors.Is` 全链统一判定，消费方判定方式不变。依赖 concurrency v0.3.0（tag 推送后 CI 方可拉取；本地经 go.work 解析）。

## [v0.1.0] — 2026-10-15

自 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来的初始公开版本，完成拆分稳定化：模块路径统一为 `github.com/oekit/httpx`，多轮拆分/合并收敛至当前模块边界，组织基建（共享 CI workflow、golangci v2、Dependabot）就位。