# Changelog

## Unreleased

### 新增

- `NewLockServiceWithOptions` + `ServerOptions`：gRPC 服务端的可选生产能力，
  零值等于原行为。
  - **命名空间隔离**：`Namespace` 非空时所有 lock ID 加 `namespace/` 前缀，
    同一份存储上多个租户的同名锁互不影响；清理只扫本前缀。
  - **限流**：按租户与 owner 两维令牌桶（gRPC 没有可信客户端 IP），
    超限返回 `*rateLimitedError`，`IsRateLimited` / `RetryAfter` 供传输层映射成
    `ResourceExhausted` 并填 `RetryInfo`。`Release` 不限流，避免锁被限流卡住。
  - **指标**：`MetricsHandler()` 导出 `rpc_calls_total{method,result}`、
    `rpc_duration_seconds{method,code}`、`rate_limited_total{scope}`、`sweep_*`；
    方法名与结果均为固定枚举，lock id 不进 label。
  - **清理**：`Retention` 配置后由 `SweepRunner` 定期删除已释放墓碑，
    绝不删 `LockCount>0` 的记录；`Sweep(ctx, staleAfter, dryRun)` 是运维入口，
    `staleAfter>0` 才清僵尸。
  - `StartRetention` / `Close`（幂等）。
- 管理面查询 `Inspect` / `List`：返回 `LockView`（持有者、模式、剩余租约、
  等待队列、fencing 版本），与 `admin.proto` 的 `Lock` 消息字段对齐。
- `AcquireRequest` / `OwnerRequest` 新增 `Tenant` 字段（仅用于限流分账）。

### 依赖

- `go-storage-lock v0.3.0`（Sweep/SweepRunner）、
  `go-storage-lock-prometheus v0.2.1`（ratelimit/servermetrics）。
- `go` 指令 `1.23.0`。

### 修复

- `Acquire` 拿不到 fencing token 之后的回滚路径保持不变（`UnLock` 用
  `context.WithoutCancel`），现在失败调用也会被指标记成 `error`。

