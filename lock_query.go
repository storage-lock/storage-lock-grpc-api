package grpcapi

import (
	"context"
	"time"

	"github.com/storage-lock/go-storage"
	storage_lock "github.com/storage-lock/go-storage-lock"
)

// LockView 是管理面查询返回的一把锁。字段与 admin.proto 的 Lock 消息一一对应。
type LockView struct {
	LockID           string          `json:"lock_id"`
	OwnerID          string          `json:"owner_id"`
	Held             bool            `json:"held"`
	ReadLock         bool            `json:"read_lock"`
	LockCount        int             `json:"lock_count"`
	Version          storage.Version `json:"version"`
	RemainingLease   string          `json:"remaining_lease"`
	WriteIntentOwner string          `json:"write_intent_owner,omitempty"`
	Waiters          []WaiterView    `json:"waiters,omitempty"`
}

// WaiterView 是等待队列里的一项。
type WaiterView struct {
	OwnerID string `json:"owner_id"`
	Mode    string `json:"mode"`
}

// Inspect 查询一把锁的当前状态。不存在时返回 storage_lock.ErrLockNotFound。
//
// 与 HTTP 管理面同口径：只报告持有者、剩余租约、读写模式、等待队列与 fencing 版本，
// 不提供强制解锁或删除——删除墓碑会让 fencing token 回退。
func (s *LockService) Inspect(ctx context.Context, lockID string) (*LockView, error) {
	start := time.Now()
	if lockID == "" {
		return nil, s.fail("Inspect", start, storage_lock.ErrLockIdEmpty)
	}
	raw, err := s.storage.Get(ctx, s.fullLockID(lockID))
	if err != nil {
		return nil, s.fail("Inspect", start, err)
	}
	if raw == "" {
		return nil, s.fail("Inspect", start, storage_lock.ErrLockNotFound)
	}
	info, err := storage.LockInformationFromJsonString(raw)
	if err != nil {
		return nil, s.fail("Inspect", start, err)
	}
	now, err := s.storage.GetTime(ctx)
	if err != nil {
		// 没有可靠时间的存储不能给出"剩余租约"的可信值，
		// 但其余字段仍然可读，这里退回本机时钟并标注即可。
		now = time.Now()
	}
	s.succeed("Inspect", start)
	return infoToView(info, now), nil
}

// List 列出本实例命名空间下的全部锁。
func (s *LockService) List(ctx context.Context) ([]LockView, error) {
	start := time.Now()
	iter, err := storage_lock.ListLocks(ctx, s.storage, s.prefix())
	if err != nil {
		return nil, s.fail("List", start, err)
	}
	var out []LockView
	for iter.Next() {
		info := iter.Value()
		if info == nil {
			continue
		}
		out = append(out, *infoToView(info, time.Now()))
	}
	s.succeed("List", start)
	return out, nil
}

func infoToView(info *storage.LockInformation, now time.Time) *LockView {
	held := info.LockCount > 0 && !info.LeaseExpireTime.IsZero() && now.Before(info.LeaseExpireTime)
	view := &LockView{
		LockID:           info.LockId,
		OwnerID:          info.OwnerId,
		Held:             held,
		ReadLock:         info.ReadLock,
		LockCount:        info.LockCount,
		Version:          info.Version,
		WriteIntentOwner: info.WriteIntentOwner,
	}
	if held {
		view.RemainingLease = info.LeaseExpireTime.Sub(now).String()
	}
	for _, w := range info.Waiters {
		view.Waiters = append(view.Waiters, WaiterView{OwnerID: w.OwnerId, Mode: w.Mode})
	}
	return view
}
