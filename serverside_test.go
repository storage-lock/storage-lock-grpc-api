package grpcapi

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	memory_storage "github.com/storage-lock/go-memory-storage"
	go_storage "github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

func newSvc(t *testing.T, opts ServerOptions) *LockService {
	t.Helper()
	svc, err := NewLockServiceWithOptions(memory_storage.NewMemoryStorage(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(svc.Close)
	return svc
}

// 不同命名空间的同名锁互不影响——这是"多租户共用一份存储"的前提。
func TestNamespaceIsolation(t *testing.T) {
	ctx := context.Background()
	store := memory_storage.NewMemoryStorage()
	a, err := NewLockServiceWithOptions(store, ServerOptions{Namespace: "tenant-a"})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := NewLockServiceWithOptions(store, ServerOptions{Namespace: "tenant-b"})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	leaseA, err := a.Acquire(ctx, AcquireRequest{LockID: "order", OwnerID: "worker-a"})
	if err != nil {
		t.Fatal(err)
	}
	if leaseA.OwnerID != "worker-a" {
		t.Fatalf("leaseA = %+v", leaseA)
	}
	// 同名锁在 tenant-b 下必须能独立获取，不能撞上 tenant-a 的持有。
	if _, err := b.Acquire(ctx, AcquireRequest{LockID: "order", OwnerID: "worker-b"}); err != nil {
		t.Fatalf("tenant-b acquire same id = %v", err)
	}
	// a 的锁并没有被 b 的获取影响。
	view, err := a.Inspect(ctx, "order")
	if err != nil {
		t.Fatal(err)
	}
	if view.OwnerID != "worker-a" || !view.Held {
		t.Fatalf("tenant-a lock stolen: %+v", view)
	}
	// 存储里的 id 必须带前缀，清理才能按前缀隔离。
	if _, err := store.Get(ctx, "order"); err == nil {
		t.Fatal("unprefixed record must not exist")
	}
}

// 超限要返回可识别的错误（传输层映射成 ResourceExhausted）且计数。
func TestRateLimitReturnsResourceExhausted(t *testing.T) {
	svc := newSvc(t, ServerOptions{Limiter: &LimiterConfig{PerOwnerPerMin: 2}})
	ctx := context.Background()

	var limited error
	for i := 0; i < 5; i++ {
		_, err := svc.Acquire(ctx, AcquireRequest{LockID: "job", OwnerID: "noisy"})
		if err != nil {
			if !IsRateLimited(err) {
				t.Fatalf("expected rate limited, got %v", err)
			}
			limited = err
			break
		}
	}
	if limited == nil {
		t.Fatal("rate limit never triggered")
	}
	if retry := RetryAfter(limited); retry <= 0 {
		t.Fatalf("retry-after = %v", retry)
	}
	var rl *rateLimitedError
	if !errors.As(limited, &rl) || rl.Scope != "owner" {
		t.Fatalf("scope = %+v", limited)
	}
}

// 租户维度限流：一个租户被限死不影响另一个租户。
func TestRateLimitPerTenantIsIndependent(t *testing.T) {
	svc := newSvc(t, ServerOptions{Limiter: &LimiterConfig{PerTenantPerMin: 1}})
	ctx := context.Background()

	if _, err := svc.Acquire(ctx, AcquireRequest{LockID: "job", OwnerID: "o1", Tenant: "tenant-a"}); err != nil {
		t.Fatal(err)
	}
	_, err := svc.Acquire(ctx, AcquireRequest{LockID: "job-2", OwnerID: "o2", Tenant: "tenant-a"})
	if !IsRateLimited(err) {
		t.Fatalf("tenant-a second call = %v, want rate limited", err)
	}
	// 换一个 lock ID：本测试的服务没有 namespace，同名锁会真的撞上 tenant-a 的持有。
	if _, err := svc.Acquire(ctx, AcquireRequest{LockID: "job-b", OwnerID: "o3", Tenant: "tenant-b"}); err != nil {
		t.Fatalf("tenant-b must be unaffected: %v", err)
	}
}

// 后台清理不能删 LockCount>0 的记录，且只清本 namespace 的墓碑。
func TestBackgroundRetentionKeepsHeldLocks(t *testing.T) {
	ctx := context.Background()
	store := memory_storage.NewMemoryStorage()
	svc, err := NewLockServiceWithOptions(store, ServerOptions{
		Namespace: "tenant-a",
		Retention: &RetentionConfig{Retention: time.Hour, Interval: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()
	if err := svc.StartRetention(ctx); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	mk := func(id string, count int, lease time.Time) {
		info := &go_storage.LockInformation{LockId: id, OwnerId: "owner", Version: 1,
			LockCount: count, LockBeginTime: lease.Add(-time.Minute), LeaseExpireTime: lease}
		if err := store.CreateWithVersion(ctx, id, 1, info); err != nil {
			t.Fatal(err)
		}
	}
	mk("tenant-a/old-tomb", 0, now.Add(-3*time.Hour))
	mk("tenant-a/zombie", 1, now.Add(-2*time.Hour))
	mk("tenant-a/live", 1, now.Add(time.Minute))
	mk("tenant-b/other-tomb", 0, now.Add(-3*time.Hour))

	// StartRetention 的第一轮是后台异步跑的；等到墓碑真正消失再断言，
	// 同时确认这一轮没有波及任何持有中的记录。
	deadline := time.Now().Add(3 * time.Second)
	for {
		if s, _ := store.Get(ctx, "tenant-a/old-tomb"); s == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background retention never deleted the tombstone")
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, id := range []string{"tenant-a/zombie", "tenant-a/live", "tenant-b/other-tomb"} {
		if s, err := store.Get(ctx, id); err != nil || s == "" {
			t.Fatalf("%s must be kept", id)
		}
	}
}

// 僵尸清理只在显式给出窗口时发生。
func TestSweepStaleRequiresExplicitWindow(t *testing.T) {
	ctx := context.Background()
	store := memory_storage.NewMemoryStorage()
	svc, err := NewLockServiceWithOptions(store, ServerOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()

	now := time.Now()
	info := &go_storage.LockInformation{LockId: "zombie", OwnerId: "o", Version: 1,
		LockCount: 1, LockBeginTime: now.Add(-3 * time.Hour), LeaseExpireTime: now.Add(-2 * time.Hour)}
	if err := store.CreateWithVersion(ctx, "zombie", 1, info); err != nil {
		t.Fatal(err)
	}

	res, err := svc.Sweep(ctx, 0, false)
	if err != nil || res.Stale != 0 || res.SkippedHeld != 1 {
		t.Fatalf("default sweep must skip held records: %+v err=%v", res, err)
	}
	// dry-run 也不能删
	if res, err = svc.Sweep(ctx, time.Hour, true); err != nil || res.Swept != 0 {
		t.Fatalf("dry run deleted something: %+v err=%v", res, err)
	}
	if s, _ := store.Get(ctx, "zombie"); s == "" {
		t.Fatal("dry run must not delete")
	}
	if res, err = svc.Sweep(ctx, time.Hour, false); err != nil || res.Stale != 1 || res.Swept != 1 {
		t.Fatalf("stale sweep = %+v err=%v", res, err)
	}
	if s, _ := store.Get(ctx, "zombie"); s != "" {
		t.Fatal("zombie should be deleted in stale sweep")
	}
}

// 指标 handler 未启用时 404，启用后能导出 rpc 指标。
func TestMetricsHandler(t *testing.T) {
	ctx := context.Background()
	svc := newSvc(t, ServerOptions{Metrics: true, MetricsNamespace: "test_grpc_lock"})

	rec := httptest.NewRecorder()
	svc.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}

	if _, err := svc.Acquire(ctx, AcquireRequest{LockID: "m1", OwnerID: "a"}); err != nil {
		t.Fatal(err)
	}
	// 占用冲突会记录成 busy。
	if _, err := svc.Acquire(ctx, AcquireRequest{LockID: "m1", OwnerID: "b"}); !errors.Is(err, storage_lock.ErrLockBusy) {
		t.Fatalf("second acquire = %v", err)
	}
	body := renderMetrics(t, svc)
	for _, want := range []string{
		`rpc_calls_total{method="Acquire",result="ok"} 1`,
		`rpc_calls_total{method="Acquire",result="busy"} 1`,
		`rpc_duration_seconds_count{code="error",method="Acquire"} 1`,
	} {
		if !bytes.Contains([]byte(body), []byte(want)) {
			t.Fatalf("metrics missing %q in:\n%s", want, body)
		}
	}
	if bytes.Contains([]byte(body), []byte(`method="m1"`)) {
		t.Fatal("lock id leaked into shared label")
	}

	// 另起一个未启用指标的服务，handler 必须 404。
	plain, err := NewLockService(memory_storage.NewMemoryStorage())
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	rec = httptest.NewRecorder()
	plain.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled metrics status = %d, want 404", rec.Code)
	}
}

func renderMetrics(t *testing.T, svc *LockService) string {
	t.Helper()
	rec := httptest.NewRecorder()
	svc.MetricsHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	return rec.Body.String()
}

// 限流命中也要计入指标，否则"最该被看到的部分"从指标里消失了。
func TestRateLimitIsCounted(t *testing.T) {
	ctx := context.Background()
	svc := newSvc(t, ServerOptions{
		Metrics:          true,
		MetricsNamespace: "test_grpc_limit",
		Limiter:          &LimiterConfig{PerOwnerPerMin: 1},
	})
	if _, err := svc.Acquire(ctx, AcquireRequest{LockID: "l1", OwnerID: "noisy"}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Acquire(ctx, AcquireRequest{LockID: "l2", OwnerID: "noisy"}); !IsRateLimited(err) {
		t.Fatalf("second call = %v, want rate limited", err)
	}
	body := renderMetrics(t, svc)
	if !bytes.Contains([]byte(body), []byte(`rate_limited_total{scope="owner"} 1`)) {
		t.Fatalf("rate limit not counted:\n%s", body)
	}
	if !bytes.Contains([]byte(body), []byte(`rpc_calls_total{method="Acquire",result="rate_limited"} 1`)) {
		t.Fatalf("rate limited call not counted:\n%s", body)
	}
}

// Close 幂等，未启用任何能力时也必须安全。
func TestCloseIsIdempotent(t *testing.T) {
	plain, err := NewLockService(memory_storage.NewMemoryStorage())
	if err != nil {
		t.Fatal(err)
	}
	plain.Close()
	plain.Close()

	svc := newSvc(t, ServerOptions{Limiter: &LimiterConfig{PerOwnerPerMin: 10}})
	svc.Close()
	svc.Close()
}
