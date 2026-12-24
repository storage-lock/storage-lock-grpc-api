package grpcapi

import (
	"context"
	"errors"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

var (
	// ErrLockBusy 表示锁被其他持有者占用。
	ErrLockBusy = storage_lock.ErrLockBusy
	// ErrOwnerRequired 表示续租或释放没有携带 owner。
	ErrOwnerRequired = errors.New("owner id is required")
)

// LockService 是无状态锁服务。
// 服务端不启动看门狗，调用方必须在租约到期前 Renew。
// 这里不依赖生成的 protobuf 代码：传输层把请求填进这些结构即可。
type LockService struct {
	storage storage.Storage
	options storage_lock.StorageLockOptions
	// namespace 非空时所有 lock ID 加 "namespace/" 前缀，用于租户隔离。
	namespace string
	// state 承载可选的服务端能力。nil 表示未启用（NewLockService 的默认行为）。
	state *serverState
}

// prefix 返回本服务的命名空间前缀（含末尾 "/"）。
// 与 http-api 的 fullLockID 对齐：存储里的 id 形如 "namespace/lock-id"。
func (s *LockService) prefix() string {
	if s.namespace == "" {
		return ""
	}
	return s.namespace + "/"
}

// fullLockID 应用命名空间前缀。
func (s *LockService) fullLockID(id string) string {
	return s.prefix() + id
}

// tenantOf 取调用方声明的租户，缺省时用本服务的 namespace。
func (s *LockService) tenantOf(tenant string) string {
	if tenant != "" {
		return tenant
	}
	return s.namespace
}

// AcquireRequest 是一次获取请求。
//
// Tenant 仅用于限流分账，不影响锁 ID：锁的隔离由服务端 ServerOptions.Namespace
// 决定。留空时退回服务端 namespace，单租户部署不需要调用方传。
type AcquireRequest struct {
	LockID  string
	OwnerID string
	Mode    string
	TTL     time.Duration
	Wait    bool
	Tenant  string
}

// Lease 是获取或续租成功后返回给调用方的租约。
type Lease struct {
	LockID       string
	OwnerID      string
	FencingToken storage.Version
	TTL          time.Duration
}

// OwnerRequest 是续租或释放请求。
type OwnerRequest struct {
	LockID  string
	OwnerID string
	// Tenant 仅用于限流分账；语义同 AcquireRequest.Tenant。
	Tenant string
}

// NewLockService 用默认租约创建服务。storage 不能为空。
// 这就是 NewLockServiceWithOptions(s, ServerOptions{})：不启用命名空间/限流/指标/清理。
func NewLockService(s storage.Storage) (*LockService, error) {
	return NewLockServiceWithOptions(s, ServerOptions{})
}

// Acquire 获取一把锁。Wait 为 false 时被占用立即返回 ErrLockBusy。
//
// 顺序很重要：先限流再碰存储。限流的目的是"不让配置错误或扫描打爆存储"，
// 放在取锁之后等于已经付了存储的代价。
func (s *LockService) Acquire(ctx context.Context, req AcquireRequest) (*Lease, error) {
	start := time.Now()
	if req.LockID == "" {
		return nil, s.fail("Acquire", start, storage_lock.ErrLockIdEmpty)
	}
	if err := s.allow(s.tenantOf(req.Tenant), req.OwnerID); err != nil {
		return nil, s.fail("Acquire", start, err)
	}
	options := s.options
	options.LockId = s.fullLockID(req.LockID)
	if req.TTL > 0 {
		options.LeaseExpireAfter = req.TTL
	}
	lock, err := storage_lock.NewStorageLockWithOptions(s.storage, &options)
	if err != nil {
		return nil, s.fail("Acquire", start, err)
	}
	owner := req.OwnerID
	if owner == "" {
		owner = storage_lock.NewOwnerIdGenerator().GenOwnerId()
	}
	if req.Mode == "read" {
		err = lock.RLock(ctx, owner)
	} else if req.Wait {
		err = lock.Lock(ctx, owner)
	} else {
		err = lock.TryLock(ctx, owner)
	}
	if err != nil {
		return nil, s.fail("Acquire", start, err)
	}
	token, err := lock.GetFencingToken(ctx, owner)
	if err != nil {
		// 拿不到 fencing token 等于这次获取没法安全使用，必须把锁还回去。
		_ = lock.UnLock(context.WithoutCancel(ctx), owner)
		return nil, s.fail("Acquire", start, err)
	}
	ttl, _ := lock.TTL(ctx, owner)
	s.succeed("Acquire", start)
	return &Lease{LockID: req.LockID, OwnerID: owner, FencingToken: token, TTL: ttl}, nil
}

// succeed 在启用指标时记录一次成功调用。
func (s *LockService) succeed(method string, start time.Time) {
	if s.state == nil {
		return
	}
	s.RecordCall(method, "ok")
	s.ObserveGRPC(method, 0, time.Since(start))
}

// fail 记录失败调用并原样返回错误。它是 error 的透传包装，
// 让每个返回点都能顺手记一笔，而不用在函数出口挨个补。
func (s *LockService) fail(method string, start time.Time, err error) error {
	if s.state != nil {
		result := "error"
		switch {
		case IsRateLimited(err):
			result = "rate_limited"
		case errors.Is(err, storage_lock.ErrLockBusy):
			result = "busy"
		case errors.Is(err, storage_lock.ErrLockNotFound):
			result = "not_found"
		}
		s.RecordCall(method, result)
		s.ObserveGRPC(method, grpcCodeFor(err), time.Since(start))
	}
	return err
}

// grpcCodeFor 把常见错误映射成 gRPC 状态码数值。
//
// 这里刻意不 import google.golang.org/grpc/codes：核心服务端只依赖存储与锁，
// 传输层用不用官方 code 包由它自己决定；这里给出数值是与 codes 包一一对应的。
func grpcCodeFor(err error) int {
	switch {
	case err == nil:
		return 0 // OK
	case IsRateLimited(err):
		return 8 // ResourceExhausted
	case errors.Is(err, storage_lock.ErrLockBusy):
		return 9 // FailedPrecondition（"当前状态不允许这次操作"）
	case errors.Is(err, storage_lock.ErrLockNotFound):
		return 5 // NotFound
	case errors.Is(err, storage_lock.ErrLockIdEmpty),
		errors.Is(err, ErrOwnerRequired):
		return 3 // InvalidArgument
	default:
		return 13 // Internal
	}
}

// Renew 延长当前 owner 的租约。不是当前 owner 时返回原错误。
func (s *LockService) Renew(ctx context.Context, req OwnerRequest) (*Lease, error) {
	start := time.Now()
	if err := s.allow(s.tenantOf(req.Tenant), req.OwnerID); err != nil {
		return nil, s.fail("Renew", start, err)
	}
	lock, owner, err := s.lockFor(req)
	if err != nil {
		return nil, s.fail("Renew", start, err)
	}
	if err := lock.Renew(ctx, owner); err != nil {
		return nil, s.fail("Renew", start, err)
	}
	ttl, _ := lock.TTL(ctx, owner)
	s.succeed("Renew", start)
	return &Lease{LockID: req.LockID, OwnerID: owner, TTL: ttl}, nil
}

// Release 释放当前 owner 的锁。
func (s *LockService) Release(ctx context.Context, req OwnerRequest) error {
	start := time.Now()
	// 释放不该被限流挡住：客户端被限流后本来就该退避，若连退出都拒，
	// 只会让锁在租约到期前一直被占着。限流只作用于 Acquire。
	lock, owner, err := s.lockFor(req)
	if err != nil {
		return s.fail("Release", start, err)
	}
	if err := lock.UnLock(ctx, owner); err != nil {
		return s.fail("Release", start, err)
	}
	s.succeed("Release", start)
	return nil
}

func (s *LockService) lockFor(req OwnerRequest) (*storage_lock.StorageLock, string, error) {
	if req.LockID == "" {
		return nil, "", storage_lock.ErrLockIdEmpty
	}
	if req.OwnerID == "" {
		return nil, "", ErrOwnerRequired
	}
	options := s.options
	options.LockId = s.fullLockID(req.LockID)
	lock, err := storage_lock.NewStorageLockWithOptions(s.storage, &options)
	if err != nil {
		return nil, "", err
	}
	return lock, req.OwnerID, nil
}
