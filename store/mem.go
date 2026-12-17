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

	// Return the full Job struct (other fields are already copied by value).
	return j
}

type MemStore struct {
	mu   sync.RWMutex
	jobs map[string]sched.Job
}

func NewMemStore() (*MemStore, error) {
	return &MemStore{
		jobs: make(map[string]sched.Job),
	}, nil
}

var _ sched.Store = (*MemStore)(nil)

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
	now time.Time,
	owner string,
	leaseUntil time.Time,
	limit int,
) ([]sched.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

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
		if !candidates[i].RunAt.Equal(candidates[j].RunAt) {
			return candidates[i].RunAt.Before(candidates[j].RunAt)
		}

		return candidates[i].ID < candidates[j].ID
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	claimed := make([]sched.Job, 0, len(candidates))
	for _, c := range candidates {
		j := s.jobs[c.ID]
		j.State = sched.StateRunning
		j.LeaseOwner = owner
		j.LeaseUntil = leaseUntil
		j.UpdatedAt = now
		s.jobs[j.ID] = j
		claimed = append(claimed, cloneJob(j))
	}

	return claimed, nil
}

func (s *MemStore) Complete(
	ctx context.Context,
	id string,
	owner string,
	completedAt time.Time,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return sched.ErrNotFound
	}

	if j.State != sched.StateRunning || j.LeaseOwner != owner {
		return sched.ErrNotClaimed
	}

	j.State = sched.StateCompleted
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = completedAt
	s.jobs[id] = j
	return nil
}

func (s *MemStore) Reschedule(
	ctx context.Context,
	id string,
	owner string,
	nextRunAt time.Time,
	attempt int,
	lastErr string,
	updatedAt time.Time,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return sched.ErrNotFound
	}
	if j.State != sched.StateRunning || j.LeaseOwner != owner {
		return sched.ErrNotClaimed
	}

	j.State = sched.StateRetry
	j.RunAt = nextRunAt
	j.Attempt = attempt
	j.LastError = lastErr
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = updatedAt
	s.jobs[id] = j
	return nil
}

func (s *MemStore) RenewLease(
	ctx context.Context,
	id string,
	owner string,
	leaseUntil time.Time,
	updatedAt time.Time,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return sched.ErrNotFound
	}
	if j.State != sched.StateRunning || j.LeaseOwner != owner {
		return sched.ErrNotClaimed
	}

	j.LeaseUntil = leaseUntil
	j.UpdatedAt = updatedAt
	s.jobs[id] = j
	return nil
}

func (s *MemStore) Dead(
	ctx context.Context,
	id string,
	owner string,
	attempt int,
	lastErr string,
	failedAt time.Time,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return sched.ErrNotFound
	}
	if j.State != sched.StateRunning || j.LeaseOwner != owner {
		return sched.ErrNotClaimed
	}

	j.State = sched.StateDead
	j.Attempt = attempt
	j.LastError = lastErr
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = failedAt
	s.jobs[id] = j
	return nil
}

func (s *MemStore) Close() error {
	return nil
}
