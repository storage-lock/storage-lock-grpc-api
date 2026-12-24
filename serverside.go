package grpcapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
	"github.com/storage-lock/go-storage-lock-prometheus/ratelimit"
	"github.com/storage-lock/go-storage-lock-prometheus/servermetrics"
)

// ServerOptions 是 gRPC 服务端的可选能力。零值 = 全部关闭，行为与引入前一致。
//
// 与 HTTP 服务端（storage-lock-http-api/admin.ServerOptions）保持同一套口径：
// 服务端核心只依赖存储与锁，不内置任何网络监听；传输层按需把
// MetricsHandler 挂到 /metrics、把 Sweep 挂到运维入口，并把这个包返回的
// 哨兵错误映射成对应的 gRPC status code。
type ServerOptions struct {
	// Namespace 非空时所有 lock ID 自动加 "namespace/" 前缀。
	// 多租户共用一份存储时，同名锁在不同租户下互不影响；清理也只扫本前缀。
	Namespace string
	// Metrics 为真时启用指标注册表，可通过 MetricsHandler 挂到 /metrics。
	Metrics bool
	// MetricsNamespace 指标前缀，默认 "storage_lock_grpc"。
	MetricsNamespace string
	// Limiter 非空时按调用方维度限流。
	Limiter *LimiterConfig
	// Retention 非空时后台定期清理已释放的墓碑。
	Retention *RetentionConfig
}

// LimiterConfig 是限流参数。零值表示不限。
//
// gRPC 没有天然的"客户端 IP"：连接来自集群内部，X-Forwarded-For 这类头也不在
// 传输层保证存在。这里改用租户与 owner 两个维度——它们才是能区分"谁在滥用"的
// 真实身份，也天然低基数（租户数与活跃 owner 数远小于请求数）。
type LimiterConfig struct {
	PerTenantPerMin float64
	PerOwnerPerMin  float64
}

// RetentionConfig 是后台清理参数。
type RetentionConfig struct {
	// Retention 墓碑保留期，零值用 storage_lock.DefaultSweepRetention。
	Retention time.Duration
	// Interval 清理间隔，零值用 1 小时。
	Interval time.Duration
}

// serverState 承载指标、限流器与后台清理，由 LockService 持有。
type serverState struct {
	metrics   *servermetrics.Registry
	perTenant *ratelimit.Limiter
	perOwner  *ratelimit.Limiter
	retention *storage_lock.SweepRunner
	stopChan  chan struct{}
	stopOnce  sync.Once
}

func newServerState(opts ServerOptions) *serverState {
	st := &serverState{}
	if opts.Metrics {
		st.metrics = servermetrics.New(opts.MetricsNamespace)
	}
	if opts.Limiter != nil {
		st.perTenant = ratelimit.NewPerMinute(opts.Limiter.PerTenantPerMin, 30*time.Minute)
		st.perOwner = ratelimit.NewPerMinute(opts.Limiter.PerOwnerPerMin, 10*time.Minute)
		st.stopChan = make(chan struct{})
		go st.perTenant.RunSweeper(st.stopChan, 5*time.Minute)
		go st.perOwner.RunSweeper(st.stopChan, 5*time.Minute)
	}
	return st
}

// stop 停止限流器的后台回收。幂等。
func (st *serverState) stop() {
	st.stopOnce.Do(func() {
		if st.stopChan != nil {
			close(st.stopChan)
		}
	})
}

// NewLockServiceWithOptions 创建带服务端能力（命名空间/限流/指标/清理）的锁服务。
func NewLockServiceWithOptions(s storage.Storage, opts ServerOptions) (*LockService, error) {
	if s == nil {
		return nil, storage_lock.ErrStorageNil
	}
	options := storage_lock.NewStorageLockOptions()
	options.DisableWatchDog = true
	svc := &LockService{
		storage:   s,
		options:   *options,
		namespace: opts.Namespace,
		state:     newServerState(opts),
	}
	if opts.Retention != nil {
		runner, err := storage_lock.NewSweepRunner(storage_lock.SweepRunnerOptions{
			Storage:   s,
			Retention: opts.Retention.Retention,
			Interval:  opts.Retention.Interval,
			Prefix:    svc.prefix(),
			Observer: func(res storage_lock.SweepResult) {
				svc.metrics().ObserveSweep("auto", res.Swept)
			},
		})
		if err != nil {
			svc.Close()
			return nil, err
		}
		svc.state.retention = runner
	}
	return svc, nil
}

var errMetricsDisabled = errors.New("metrics are disabled on this service")

// MetricsHandler 返回 /metrics 的 handler；未启用指标时返回 404。
// gRPC 服务本身没有 HTTP 端点，由部署方挂到独立的 HTTP 监听上。
func (s *LockService) MetricsHandler() http.Handler {
	if s.state == nil || s.state.metrics == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, errMetricsDisabled.Error(), http.StatusNotFound)
		})
	}
	return s.state.metrics.Handler()
}

// StartRetention 启动后台清理循环（若配置了）。
func (s *LockService) StartRetention(ctx context.Context) error {
	if s.state == nil || s.state.retention == nil {
		return nil
	}
	s.state.retention.Start(ctx)
	return nil
}

// Close 停止后台任务（限流器回收与清理循环）。幂等。
func (s *LockService) Close() {
	if s.state == nil {
		return
	}
	s.state.stop()
	if s.state.retention != nil {
		s.state.retention.Stop()
	}
}

func (s *LockService) metrics() *servermetrics.Registry {
	if s.state == nil {
		return nil
	}
	return s.state.metrics
}

// rateLimitedError 是限流命中时返回的错误，传输层应映射成 ResourceExhausted。
type rateLimitedError struct {
	Scope string
	Retry time.Duration
}

func (e *rateLimitedError) Error() string {
	return fmt.Sprintf("rate limited on %s, retry after %ds", e.Scope, e.RetryAfterSeconds())
}

// RetryAfterSeconds 是给传输层填 RetryInfo 明细用的整数秒。
func (e *rateLimitedError) RetryAfterSeconds() int {
	secs := int(e.Retry.Seconds())
	if e.Retry > time.Duration(secs)*time.Second {
		secs++
	}
	if secs < 1 {
		secs = 1
	}
	return secs
}

// IsRateLimited 供传输层判断该错误是否映射为 ResourceExhausted（HTTP 429 对应物）。
func IsRateLimited(err error) bool {
	var rl *rateLimitedError
	return errors.As(err, &rl)
}

// RetryAfter 返回限流错误建议的重试时长；不是限流错误时返回 0。
func RetryAfter(err error) time.Duration {
	var rl *rateLimitedError
	if errors.As(err, &rl) {
		return rl.Retry
	}
	return 0
}

// allow 检查一次调用的租户与 owner 配额。tenant / owner 为空时该维度不限。
//
// 租户键优先用调用方声明的租户，缺省时退回本服务配置的 namespace——
// 单个实例固定服务一个租户时，仍然要能对该租户限流。
func (s *LockService) allow(tenant, owner string) error {
	if s.state == nil {
		return nil
	}
	if tenant == "" {
		tenant = s.namespace
	}
	if tenant != "" && s.state.perTenant != nil {
		if ok, retry := s.state.perTenant.Allow(tenant); !ok {
			s.metrics().IncRateLimited("tenant")
			return &rateLimitedError{Scope: "tenant", Retry: retry}
		}
	}
	if owner != "" && s.state.perOwner != nil {
		if ok, retry := s.state.perOwner.Allow(owner); !ok {
			s.metrics().IncRateLimited("owner")
			return &rateLimitedError{Scope: "owner", Retry: retry}
		}
	}
	return nil
}

// RecordCall 是给 gRPC 拦截器用的请求计数入口。method 与 result 都是固定枚举，
// 未知值会被归一化成 other，防止自由文本把 label 基数打爆。
func (s *LockService) RecordCall(method, result string) {
	s.metrics().IncMethodResult(method, result)
}

// ObserveGRPC 记录一次 gRPC 调用的耗时与状态码类别，供拦截器调用。
func (s *LockService) ObserveGRPC(method string, code int, dur time.Duration) {
	s.metrics().ObserveGRPC(method, code, dur)
}

// SweepResult 是运维手动清理的返回。
type SweepResult struct {
	Swept       int    `json:"swept"`
	Eligible    int    `json:"eligible"`
	SkippedHeld int    `json:"skipped_held"`
	Failed      int    `json:"failed"`
	Truncated   bool   `json:"truncated"`
	Stale       int    `json:"stale"`
	DryRun      bool   `json:"dry_run"`
	Duration    string `json:"duration"`
}

// Sweep 执行一次清理。staleAfter > 0 时额外清理僵尸锁。
//
// 清理范围限定本服务的 namespace 前缀：多租户共用一份存储时，
// 一个租户的运维动作不能删掉别的租户的记录。
// 默认清理只删已释放的墓碑，绝不碰 LockCount>0 的记录。
func (s *LockService) Sweep(ctx context.Context, staleAfter time.Duration, dryRun bool) (SweepResult, error) {
	opts := storage_lock.SweepOptions{
		DryRun: dryRun,
		Prefix: s.prefix(),
	}
	var (
		res storage_lock.SweepResult
		err error
	)
	if staleAfter > 0 {
		res, err = storage_lock.SweepStale(ctx, s.storage, opts, staleAfter)
	} else {
		res, err = storage_lock.Sweep(ctx, s.storage, opts)
	}
	if err != nil {
		s.metrics().ObserveSweepError("manual")
		return SweepResult{}, err
	}
	s.metrics().ObserveSweep("manual", res.Swept)
	return SweepResult{
		Swept:       res.Swept,
		Eligible:    res.Eligible,
		SkippedHeld: res.SkippedHeld,
		Failed:      res.Failed,
		Truncated:   res.Truncated,
		Stale:       res.Stale,
		DryRun:      dryRun,
		Duration:    res.Duration.String(),
	}, nil
}
