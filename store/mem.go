package store

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/ahmaruff/sched"
)

// cloneJob returns a copy of Job so its Payload slice does not share a
// backing array with callers or internal store entries.
func cloneJob(j sched.Job) sched.Job {
	// Only allocate a new slice when Payload is non-nil so nil stays nil.
	if j.Payload != nil {
		cp := make([]byte, len(j.Payload))
		copy(cp, j.Payload)
		j.Payload = cp
	}

	return j
}

type MemStore struct {
	mu   sync.RWMutex
	jobs map[string]sched.Job
	now  func() time.Time
}

// NewMemStore returns a MemStore that reads wall-clock time via time.Now.
func NewMemStore() (*MemStore, error) {
	return NewMemStoreWithClock(time.Now)
}

// NewMemStoreWithClock returns a MemStore that reads time from the given
// clock function. The injected clock stays the single source of time inside
// the store: it drives claimability checks and every LeaseUntil/UpdatedAt
// stamp, and is the same time the store reports via Now. Use it to inject a
// movable clock (e.g. in tests) so judgments and stamps can be driven
// deterministically.
func NewMemStoreWithClock(now func() time.Time) (*MemStore, error) {
	if now == nil {
		now = time.Now
	}

	return &MemStore{
		jobs: make(map[string]sched.Job),
		now:  now,
	}, nil
}

var _ sched.Store = (*MemStore)(nil)

func (s *MemStore) Now() time.Time {
	return s.now()
}

func (s *MemStore) Enqueue(ctx context.Context, job sched.Job) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if job.ID == "" || job.Kind == "" || job.MaxAttempts < 1 {
		return sched.ErrInvalidJob
	}

	if job.Attempt > job.MaxAttempts {
		return sched.ErrInvalidJob
	}

	if _, exists := s.jobs[job.ID]; exists {
		return sched.ErrConflict
	}

	j := cloneJob(job)

	if j.State == "" {
		j.State = sched.StatePending
	}

	s.jobs[j.ID] = j

	return nil
}

func (s *MemStore) Get(ctx context.Context, id string) (sched.Job, error) {
	if err := ctx.Err(); err != nil {
		return sched.Job{}, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	j, ok := s.jobs[id]

	if !ok {
		return sched.Job{}, sched.ErrNotFound
	}

	return cloneJob(j), nil
}

func (s *MemStore) ClaimDue(
	ctx context.Context,
	owner string,
	lease time.Duration,
	limit int,
) ([]sched.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	now := s.now()
	leaseUntil := now.Add(lease)

	s.mu.Lock()
	defer s.mu.Unlock()

	if limit <= 0 {
		return nil, nil
	}

	var candidates []sched.Job
	for _, j := range s.jobs {
		if j.IsClaimable(now) {
			candidates = append(candidates, j)
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		return sched.LessDue(candidates[i], candidates[j])
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	claimed := make([]sched.Job, 0, len(candidates))
	for _, c := range candidates {
		j := s.jobs[c.ID]

		j, okClaimed := sched.ApplyClaim(j, owner, leaseUntil, now)
		s.jobs[j.ID] = j

		if !okClaimed {
			continue
		}

		claimed = append(claimed, cloneJob(j))
	}

	return claimed, nil
}

func (s *MemStore) Complete(
	ctx context.Context,
	id string,
	owner string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if err := sched.CheckOwnership(j, ok, owner); err != nil {
		return err
	}

	s.jobs[id] = sched.ApplyComplete(j, s.now())
	return nil
}

func (s *MemStore) Reschedule(
	ctx context.Context,
	id string,
	owner string,
	nextRunAt time.Time,
	lastErr string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if err := sched.CheckOwnership(j, ok, owner); err != nil {
		return err
	}

	s.jobs[id] = sched.ApplyReschedule(j, nextRunAt, lastErr, s.now())
	return nil
}

func (s *MemStore) RenewLease(
	ctx context.Context,
	id string,
	owner string,
	leaseUntil time.Time,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if err := sched.CheckOwnership(j, ok, owner); err != nil {
		return err
	}

	s.jobs[id] = sched.ApplyRenewLease(j, leaseUntil, s.now())
	return nil
}

func (s *MemStore) Dead(
	ctx context.Context,
	id string,
	owner string,
	lastErr string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if err := sched.CheckOwnership(j, ok, owner); err != nil {
		return err
	}

	s.jobs[id] = sched.ApplyDead(j, lastErr, s.now())
	return nil
}

func (s *MemStore) Close() error {
	return nil
}
