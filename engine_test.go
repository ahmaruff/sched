package sched

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// rescheduleCall records one Reschedule the engine made.
type rescheduleCall struct {
	id        string
	owner     string
	nextRunAt time.Time
	lastErr   string
}

// fakeStore is a minimal Store whose only time source is a movable fake
// clock. Claimability is judged with job.IsClaimable against that same fake
// time — the production judgment — so the test pins that the engine's time
// arithmetic and the store's time judgment read one clock.
type fakeStore struct {
	mu   sync.Mutex
	t    time.Time
	jobs map[string]Job

	reschedules int
	lastResched rescheduleCall
}

func newFakeStore(start time.Time) *fakeStore {
	return &fakeStore{t: start, jobs: make(map[string]Job)}
}

func (s *fakeStore) Advance(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.t = s.t.Add(d)
}

// Now is the store's time authority: every judgment and stamp below uses it.
func (s *fakeStore) Now() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.t
}

func (s *fakeStore) cloneJob(j Job) Job {
	if j.Payload != nil {
		cp := make([]byte, len(j.Payload))
		copy(cp, j.Payload)
		j.Payload = cp
	}
	return j
}

func (s *fakeStore) Enqueue(_ context.Context, job Job) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.jobs[job.ID]; exists {
		return ErrConflict
	}

	s.jobs[job.ID] = s.cloneJob(job)
	return nil
}

func (s *fakeStore) Get(_ context.Context, id string) (Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrNotFound
	}

	return s.cloneJob(j), nil
}

func (s *fakeStore) ClaimDue(
	_ context.Context,
	owner string,
	lease time.Duration,
	limit int,
) ([]Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if limit <= 0 {
		return nil, nil
	}

	now := s.t
	leaseUntil := now.Add(lease)

	var claimed []Job
	for id, j := range s.jobs {
		if len(claimed) >= limit {
			break
		}

		if !j.IsClaimable(now) {
			continue
		}

		j.Attempt++
		j.State = StateRunning
		j.LeaseOwner = owner
		j.LeaseUntil = leaseUntil
		j.UpdatedAt = now
		s.jobs[id] = j
		claimed = append(claimed, s.cloneJob(j))
	}

	return claimed, nil
}

func (s *fakeStore) Complete(_ context.Context, id string, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return ErrNotFound
	}
	if j.State != StateRunning || j.LeaseOwner != owner {
		return ErrNotClaimed
	}

	j.State = StateCompleted
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = s.t
	s.jobs[id] = j
	return nil
}

func (s *fakeStore) Reschedule(
	_ context.Context,
	id string,
	owner string,
	nextRunAt time.Time,
	lastErr string,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return ErrNotFound
	}
	if j.State != StateRunning || j.LeaseOwner != owner {
		return ErrNotClaimed
	}

	j.State = StateRetry
	j.RunAt = nextRunAt
	j.LastError = lastErr
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = s.t
	s.jobs[id] = j

	s.reschedules++
	s.lastResched = rescheduleCall{id: id, owner: owner, nextRunAt: nextRunAt, lastErr: lastErr}
	return nil
}

func (s *fakeStore) RenewLease(
	_ context.Context,
	id string,
	owner string,
	leaseUntil time.Time,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return ErrNotFound
	}
	if j.State != StateRunning || j.LeaseOwner != owner {
		return ErrNotClaimed
	}

	j.LeaseUntil = leaseUntil
	j.UpdatedAt = s.t
	s.jobs[id] = j
	return nil
}

func (s *fakeStore) Dead(_ context.Context, id string, owner string, lastErr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if !ok {
		return ErrNotFound
	}
	if j.State != StateRunning || j.LeaseOwner != owner {
		return ErrNotClaimed
	}

	j.State = StateDead
	j.LastError = lastErr
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = s.t
	s.jobs[id] = j
	return nil
}

func (s *fakeStore) Close() error {
	return nil
}

// TestEngineAndStoreShareOneClock pins the one-time-authority contract: the
// engine has no clock of its own, so its arithmetic (RunAt, retry backoff)
// and the store's judgments (claimability, LeaseUntil, UpdatedAt) both come
// from Store.Now. Advancing the clock alone — with no other change — flips
// claimability, and the backoff the engine computes is expressed in store
// time, so a clock mismatch cannot make a retry "already due".
func TestEngineAndStoreShareOneClock(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	const (
		owner   = "test-engine"
		lease   = time.Minute
		backoff = 2 * time.Minute
	)

	fs := newFakeStore(base)
	e := NewEngine(fs, Config{
		Owner:         owner,
		LeaseDuration: lease,
		BatchSize:     10,
		MaxAttempts:   3,
		RetryBackoff:  backoff,
	})

	var handlerCalls int
	var firstClaimed Job
	e.Handle("work", func(_ context.Context, j Job) error {
		handlerCalls++
		if handlerCalls == 1 {
			firstClaimed = j
			return errors.New("boom") // force the retry path once
		}
		return nil
	})

	ctx := context.Background()

	delay := 5 * time.Minute
	enqueued, err := e.EnqueueIn(ctx, "work", []byte("payload"), delay)
	if err != nil {
		t.Fatalf("EnqueueIn: %v", err)
	}

	// Engine arithmetic reads the store's clock.
	wantRunAt := base.Add(delay)
	if !enqueued.RunAt.Equal(wantRunAt) {
		t.Errorf("enqueued RunAt = %v, want %v (fakeNow + delay)", enqueued.RunAt, wantRunAt)
	}
	if !enqueued.CreatedAt.Equal(base) || !enqueued.UpdatedAt.Equal(base) {
		t.Errorf("enqueued CreatedAt/UpdatedAt = %v/%v, want %v (fakeNow)", enqueued.CreatedAt, enqueued.UpdatedAt, base)
	}

	// Tick 1: RunAt is still in the future per the SAME clock the store
	// judges with, so nothing is claimed.
	if err := e.tick(ctx); err != nil {
		t.Fatalf("first tick: %v", err)
	}
	if handlerCalls != 0 {
		t.Errorf("handler ran %d times before RunAt, want 0", handlerCalls)
	}

	got, err := fs.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("Get before advance: %v", err)
	}
	if got.State != StatePending || got.Attempt != 0 {
		t.Errorf("before advance: state=%s attempt=%d, want pending/0", got.State, got.Attempt)
	}

	// Advance ONLY the shared clock. Nothing else changes.
	claimAt := wantRunAt
	fs.Advance(delay)

	// Tick 2: the job is claimed and the handler runs (and fails once).
	if err := e.tick(ctx); err != nil {
		t.Fatalf("second tick: %v", err)
	}

	if handlerCalls != 1 {
		t.Fatalf("handler ran %d times after advance, want 1", handlerCalls)
	}
	if firstClaimed.Attempt != 1 {
		t.Errorf("claimed Attempt = %d, want 1", firstClaimed.Attempt)
	}
	if !firstClaimed.LeaseUntil.Equal(claimAt.Add(lease)) {
		t.Errorf("claimed LeaseUntil = %v, want %v (fakeNow + lease)", firstClaimed.LeaseUntil, claimAt.Add(lease))
	}

	// The handler failed, so executeJob rescheduled: nextRunAt is computed
	// from the store's clock. The claimed job's Attempt is 1, so nextAttempt
	// is 2 and the existing backoff arithmetic multiplies by it.
	wantNextRunAt := claimAt.Add(backoff * 2)
	if fs.reschedules != 1 {
		t.Fatalf("store saw %d Reschedule calls, want 1", fs.reschedules)
	}
	if !fs.lastResched.nextRunAt.Equal(wantNextRunAt) {
		t.Errorf("Reschedule nextRunAt = %v, want %v (storeNow + backoff*nextAttempt per shared clock)",
			fs.lastResched.nextRunAt, wantNextRunAt)
	}
	if fs.lastResched.owner != owner {
		t.Errorf("Reschedule owner = %q, want %q", fs.lastResched.owner, owner)
	}
	if fs.lastResched.lastErr != "boom" {
		t.Errorf("Reschedule lastErr = %q, want %q", fs.lastResched.lastErr, "boom")
	}

	got, err = fs.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("Get after failed handler: %v", err)
	}
	if got.State != StateRetry || !got.RunAt.Equal(wantNextRunAt) {
		t.Errorf("after failed handler: state=%s RunAt=%v, want retry/%v", got.State, got.RunAt, wantNextRunAt)
	}
	if !got.UpdatedAt.Equal(claimAt) {
		t.Errorf("after failed handler: UpdatedAt = %v, want %v (fakeNow)", got.UpdatedAt, claimAt)
	}

	// Advance to the retry's RunAt; tick 3: the handler succeeds and the
	// job completes.
	completeAt := wantNextRunAt
	fs.Advance(backoff * 2)

	if err := e.tick(ctx); err != nil {
		t.Fatalf("third tick: %v", err)
	}

	if handlerCalls != 2 {
		t.Errorf("handler ran %d times in total, want 2", handlerCalls)
	}
	if fs.reschedules != 1 {
		t.Errorf("store saw %d Reschedule calls after success, want 1", fs.reschedules)
	}

	got, err = fs.Get(ctx, enqueued.ID)
	if err != nil {
		t.Fatalf("Get after success: %v", err)
	}
	if got.State != StateCompleted {
		t.Errorf("after success: state = %s, want %s", got.State, StateCompleted)
	}
	if !got.UpdatedAt.Equal(completeAt) {
		t.Errorf("after success: UpdatedAt = %v, want %v (fakeNow)", got.UpdatedAt, completeAt)
	}
}
