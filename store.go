package sched

import (
	"context"
	"time"
)

type Store interface {
	Enqueue(ctx context.Context, job Job) error
	Get(ctx context.Context, id string) (Job, error)
	ClaimDue(ctx context.Context, now time.Time, owner string, leaseUntil time.Time, limit int) ([]Job, error)
	Complete(ctx context.Context, id string, owner string, completedAt time.Time) error
	Reschedule(ctx context.Context, id string, owner string, nextRunAt time.Time, attempt int, lastErr string, updatedAt time.Time) error
	RenewLease(ctx context.Context, id string, owner string, leaseUntil time.Time, updatedAt time.Time) error
	Dead(ctx context.Context, id string, owner string, attempt int, lastErr string, failedAt time.Time) error
	Close() error
}
