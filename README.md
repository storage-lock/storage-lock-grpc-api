# storage-lock gRPC 锁服务

`LockService` 把一份 `Storage` 暴露成无状态 gRPC 锁服务：租约、owner、fencing token
语义都在服务端实现，调用方只发 RPC，不需要本地 CAS 逻辑。

`admin.proto` 是管理面的线协议，与 HTTP 管理接口查询同一类信息：持有者、剩余租约、
读写模式、等待队列和 fencing 版本。接口只有 `ListLocks` 和 `GetLock`，不提供强制解锁
或删除——删除墓碑会让 fencing token 回退。

```bash
protoc --go_out=. --go-grpc_out=. admin.proto
```

服务端不依赖生成的 protobuf 代码：传输层把 `AcquireRequest` / `OwnerRequest` 填进
`LockService.Acquire` 等方法即可。

## 核心语义

- **租约模式**：服务端不启动看门狗（`DisableWatchDog=true`），租约按 TTL 自然过期，
  调用方必须在租约内 `Renew`。
- **fencing token**：`Acquire` 返回 `FencingToken`，业务资源侧用它做原子护栏。
- **错误**：被占用返回 `ErrLockBusy`，锁不存在返回 `storage_lock.ErrLockNotFound`。

## 生产部署能力（`NewLockServiceWithOptions`）

`NewLockService` 等价于 `NewLockServiceWithOptions(s, ServerOptions{})`，行为与引入
这些能力之前完全一致。挂到生产时按需打开下面几项：

```go
svc, err := grpcapi.NewLockServiceWithOptions(store, grpcapi.ServerOptions{
	Namespace:        "tenant-a",              // lock ID 自动加 "tenant-a/" 前缀
	Metrics:          true,
	MetricsNamespace: "storage_lock_grpc",
	Limiter: &grpcapi.LimiterConfig{
		PerTenantPerMin: 3000,
		PerOwnerPerMin:  600,
	},
	Retention: &grpcapi.RetentionConfig{
		Retention: 30 * 24 * time.Hour,
		Interval:  time.Hour,
	},
})
defer svc.Close()                 // 停后台限流回收与清理循环，幂等
err = svc.StartRetention(ctx)     // 显式启动后台清理
```

- **命名空间隔离**：所有 lock ID 加 `Namespace + "/"` 前缀。同一份存储上多个租户
  的同名锁互不影响，清理也只扫本前缀。
- **限流**：gRPC 没有可信的客户端 IP（X-Forwarded-For 不在传输层保证存在），所以按
  **租户与 owner** 两个维度限流。超限返回 `*rateLimitedError`，`IsRateLimited(err)`
  → 映射成 `ResourceExhausted`，`RetryAfter(err)` 给出建议重试时长。
  `Release` **不限流**：客户端被限流后本来就该退避，若连退出都拒，锁会一直被占着。
  `Tenant` 留空时退回服务端 `Namespace`。
- **指标**：`rpc_calls_total{method,result}`、`rpc_duration_seconds{method,code}`、
  `rate_limited_total{scope}`、`sweep_*`。`method` 与 `result` 都是固定枚举，
  未知值归一化成 `other` / `error`，lock id 永远不会进 label。
  用 `svc.MetricsHandler()` 挂到独立的 HTTP 监听。
- **清理**：后台只删已释放的墓碑（`LockCount==0` 且超过保留期），**绝不**碰
  `LockCount>0` 的记录。`svc.Sweep(ctx, staleAfter, dryRun)` 是运维入口：
  `staleAfter>0` 才会额外清理僵尸锁，`dryRun=true` 只统计不删。

## 传输层映射建议

| 错误 | gRPC 状态码 |
| --- | --- |
| 无 | `OK` |
| `IsRateLimited(err)` | `ResourceExhausted` |
| `ErrLockBusy` | `FailedPrecondition` |
| `ErrLockNotFound` | `NotFound` |
| `ErrLockIdEmpty` / `ErrOwnerRequired` | `InvalidArgument` |
| 其它 | `Internal` |

包的 `grpcCodeFor` 给出对应数值（3/5/8/9/13），传输层可据此填充 status，
不需要核心服务端引入 `google.golang.org/grpc` 依赖。
