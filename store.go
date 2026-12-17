package sched

import (
	"context"
	"time"
)

type Store interface {
	Enqueue(ctx context.Context, job Job) error
	Get(ctx context.Context, id string) (Job, error)
	ClaimDue(ctx context.Context, owner string, lease time.Duration, limit int) ([]Job, error)
	Complete(ctx context.Context, id string, owner string) error
	Reschedule(ctx context.Context, id string, owner string, nextRunAt time.Time, lastErr string) error
	RenewLease(ctx context.Context, id string, owner string, leaseUntil time.Time) error
	Dead(ctx context.Context, id string, owner string, lastErr string) error
	Close() error
	Now() time.Time
}
