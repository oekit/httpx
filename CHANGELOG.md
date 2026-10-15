# Changelog — oekit/httpx

由 ekit v0.34.0（git.enjoye.top/enjoydream/ekit，冻结维护）拆分而来。所有 notable 变更记录如下。


## [v0.1.6] — 2026-10-16

- refactor(httpx): `ErrCircuitOpen` 下沉为 `concurrency/breaker` 规范哨兵的别名，错误消息逐字不变（"circuit breaker is open"）。gobreaker 熔断路径与 adaptive 熔断器（concurrency/breaker）拒绝时返回同一 sentinel，`errors.Is` 全链统一判定，消费方判定方式不变。依赖 concurrency v0.2.0（tag 推送后 CI 方可拉取；本地经 go.work 解析）。

## [v0.1.4] — 2026-10-15

- v0.1.4

## [v0.1.3] — 2026-10-15

- v0.1.3

## [v0.1.2] — 2026-10-15

- v0.1.2

## [v0.1.1] — 2026-10-15

- v0.1.1

## [v0.1.0] — 2026-10-15

- v0.1.0
