package sched

import (
	"context"
	"errors"
	"strings"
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

type fakeStore struct {
	mu   sync.Mutex
	t    time.Time
	jobs map[string]Job

	reschedules int
	lastResched rescheduleCall

	// rescheduleErr, when set, is returned by Reschedule before any
	// mutation: a non-fencing store failure that must reach the caller.
	rescheduleErr error
	// rescheduleFenced, when set, makes Reschedule return ErrNotClaimed
	// without mutating: our lease expired mid-run and another worker took
	// over (fencing; the engine deliberately ignores it).
	rescheduleFenced bool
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

		// Production transitions: the fake exercises the same claim and
		// dead-letter-at-cap logic the real stores get from sched.ApplyClaim.
		j, okClaimed := ApplyClaim(j, owner, leaseUntil, now)
		s.jobs[id] = j

		if !okClaimed {
			continue
		}

		claimed = append(claimed, s.cloneJob(j))
	}

	return claimed, nil
}

func (s *fakeStore) Complete(_ context.Context, id string, owner string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if err := CheckOwnership(j, ok, owner); err != nil {
		return err
	}

	s.jobs[id] = ApplyComplete(j, s.t)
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

	if s.rescheduleErr != nil {
		return s.rescheduleErr
	}
	if s.rescheduleFenced {
		return ErrNotClaimed
	}

	j, ok := s.jobs[id]
	if err := CheckOwnership(j, ok, owner); err != nil {
		return err
	}

	s.jobs[id] = ApplyReschedule(j, nextRunAt, lastErr, s.t)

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
	if err := CheckOwnership(j, ok, owner); err != nil {
		return err
	}

	s.jobs[id] = ApplyRenewLease(j, leaseUntil, s.t)
	return nil
}

func (s *fakeStore) Dead(_ context.Context, id string, owner string, lastErr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	j, ok := s.jobs[id]
	if err := CheckOwnership(j, ok, owner); err != nil {
		return err
	}

	s.jobs[id] = ApplyDead(j, lastErr, s.t)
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
	// from the store's clock. The claimed job's Attempt is 1, so the first
	// retry waits exactly RetryBackoff (nextRunAt = storeNow + backoff*Attempt).
	wantNextRunAt := claimAt.Add(backoff * 1)
	if fs.reschedules != 1 {
		t.Fatalf("store saw %d Reschedule calls, want 1", fs.reschedules)
	}
	if !fs.lastResched.nextRunAt.Equal(wantNextRunAt) {
		t.Errorf("Reschedule nextRunAt = %v, want %v (storeNow + backoff*Attempt per shared clock)",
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
	fs.Advance(backoff)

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

func TestEngineExhaustsRetriesToDead(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	const (
		owner       = "test-engine"
		lease       = time.Minute
		backoff     = time.Minute
		maxAttempts = 4
	)

	fs := newFakeStore(base)
	e := NewEngine(fs, Config{
		Owner:         owner,
		LeaseDuration: lease,
		BatchSize:     10,
		MaxAttempts:   maxAttempts,
		RetryBackoff:  backoff,
	})

	var calls int
	e.Handle("flaky.job", func(_ context.Context, _ Job) error {
		calls++
		return errors.New("still failing")
	})

	ctx := context.Background()
	job, err := e.EnqueueIn(ctx, "flaky.job", []byte("{}"), 0)
	if err != nil {
		t.Fatalf("EnqueueIn: %v", err)
	}

	// Attempt 1 (claimed with Attempt=1; 1 < 4 -> Reschedule, first retry
	// waits backoff*1)
	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	got, err := fs.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("Get after attempt 1: %v", err)
	}
	if got.State != StateRetry || got.Attempt != 1 {
		t.Fatalf("after attempt 1: state=%s attempt=%d, want retry/1", got.State, got.Attempt)
	}

	// Attempt 2 (claimed with Attempt=2; 2 < 4 -> Reschedule, waits backoff*2)
	fs.Advance(backoff * 1)
	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick 2: %v", err)
	}
	got, err = fs.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("Get after attempt 2: %v", err)
	}
	if got.State != StateRetry || got.Attempt != 2 {
		t.Fatalf("after attempt 2: state=%s attempt=%d, want retry/2", got.State, got.Attempt)
	}

	// Attempt 3 (claimed with Attempt=3; 3 < 4 -> Reschedule, waits backoff*3)
	fs.Advance(backoff * 2)
	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick 3: %v", err)
	}
	got, err = fs.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("Get after attempt 3: %v", err)
	}
	if got.State != StateRetry || got.Attempt != 3 {
		t.Fatalf("after attempt 3: state=%s attempt=%d, want retry/3", got.State, got.Attempt)
	}

	// Attempt 4 (claimed with Attempt=4; 4 >= MaxAttempts -> StateDead)
	fs.Advance(backoff * 3)
	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick 4: %v", err)
	}

	if calls != maxAttempts {
		t.Fatalf("handler called %d times, want %d", calls, maxAttempts)
	}

	got, err = fs.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("Get after attempt 4: %v", err)
	}
	if got.State != StateDead {
		t.Errorf("final state = %s, want %s", got.State, StateDead)
	}
	if got.Attempt != maxAttempts {
		t.Errorf("final attempt = %d, want %d", got.Attempt, maxAttempts)
	}
	if got.LastError != "still failing" {
		t.Errorf("final LastError = %q, want %q", got.LastError, "still failing")
	}
	if got.LeaseOwner != "" || !got.LeaseUntil.IsZero() {
		t.Errorf("dead job lease = (%q, %v), want cleared lease", got.LeaseOwner, got.LeaseUntil)
	}

	// Advancing time further must not re-claim a dead job.
	fs.Advance(24 * time.Hour)
	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick after dead: %v", err)
	}
	if calls != maxAttempts {
		t.Errorf("handler called %d times after Dead, want %d", calls, maxAttempts)
	}
}

func TestEngineUnregisteredKindMarksDead(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	fs := newFakeStore(base)
	e := NewEngine(fs, Config{
		Owner:         "test-engine",
		LeaseDuration: time.Minute,
		BatchSize:     10,
		MaxAttempts:   3,
		RetryBackoff:  time.Minute,
	})

	ctx := context.Background()
	job, err := e.EnqueueIn(ctx, "unknown.kind", []byte("{}"), 0)
	if err != nil {
		t.Fatalf("EnqueueIn: %v", err)
	}

	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick: %v", err)
	}

	got, err := fs.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.State != StateDead {
		t.Fatalf("state = %s, want %s", got.State, StateDead)
	}
	if got.Attempt != 1 {
		t.Errorf("attempt = %d, want 1", got.Attempt)
	}
	if got.LastError == "" {
		t.Errorf("LastError is empty, want missing-handler reason")
	}
	if got.LeaseOwner != "" || !got.LeaseUntil.IsZero() {
		t.Errorf("dead job lease = (%q, %v), want cleared lease", got.LeaseOwner, got.LeaseUntil)
	}
}

// TestEngineEnqueueIsImmediatelyDue pins the immediate-enqueue contract:
// Enqueue is EnqueueIn with delay 0 — RunAt equals the store's Now, so the
// very first tick claims and runs the job.
func TestEngineEnqueueIsImmediatelyDue(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	fs := newFakeStore(base)

	e := NewEngine(fs, Config{Owner: "test-engine"})

	var handlerCalls int
	e.Handle("work", func(_ context.Context, _ Job) error {
		handlerCalls++
		return nil
	})

	ctx := context.Background()

	job, err := e.Enqueue(ctx, "work", []byte("payload"))
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// delay 0: RunAt is the store clock's current time, already due.
	if !job.RunAt.Equal(base) {
		t.Errorf("enqueued RunAt = %v, want %v (fakeNow + 0)", job.RunAt, base)
	}
	if job.State != StatePending || job.MaxAttempts != 3 {
		t.Errorf("enqueued job = %+v, want StatePending with default MaxAttempts", job)
	}

	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick after Enqueue: %v", err)
	}
	if handlerCalls != 1 {
		t.Errorf("handler ran %d times after one tick, want 1", handlerCalls)
	}
}

func TestEngineRunStopsOnContextCancel(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	fs := newFakeStore(base)

	e := NewEngine(fs, Config{
		Owner:         "test-engine",
		TickInterval:  10 * time.Millisecond,
		LeaseDuration: time.Minute,
		BatchSize:     10,
		MaxAttempts:   3,
		RetryBackoff:  time.Minute,
	})

	ctx, cancel := context.WithCancel(context.Background())

	done := make(chan error, 1)
	go func() {
		done <- e.Run(ctx)
	}()

	// Let the initial tick and at least one ticker cycle run before canceling.
	time.Sleep(25 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run() error = %v, want %v", err, context.Canceled)
		}
	case <-time.After(time.Second):
		t.Fatal("Run() did not return promptly after context cancellation")
	}
}

// TestEngineDefaultsOnEmptyConfig pins A1: NewEngine applies withDefaults, so
// a Config{} engine is runnable. The cancelled-ctx Run proves a zero
// TickInterval never reaches time.NewTicker (which would panic), and the
// failing handler proves executeJob used the defaulted RetryBackoff.
func TestEngineDefaultsOnEmptyConfig(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	fs := newFakeStore(base)
	e := NewEngine(fs, Config{})

	// Defaults were applied and stored.
	if e.cfg.TickInterval <= 0 {
		t.Errorf("cfg.TickInterval = %v, want the defaulted %v", e.cfg.TickInterval, 200*time.Millisecond)
	}
	if e.cfg.RetryBackoff <= 0 {
		t.Errorf("cfg.RetryBackoff = %v, want the defaulted %v", e.cfg.RetryBackoff, 5*time.Second)
	}
	if e.cfg.MaxAttempts <= 0 || e.cfg.BatchSize <= 0 || e.cfg.LeaseDuration <= 0 || e.cfg.Owner == "" {
		t.Errorf("cfg not fully defaulted: %+v", e.cfg)
	}

	var calls int
	e.Handle("dflt", func(_ context.Context, _ Job) error {
		calls++
		return errors.New("boom")
	})

	ctx := context.Background()
	if _, err := e.EnqueueIn(ctx, "dflt", []byte("{}"), 0); err != nil {
		t.Fatalf("EnqueueIn: %v", err)
	}

	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick: %v", err)
	}
	if calls != 1 {
		t.Fatalf("handler called %d times, want 1", calls)
	}
	if fs.reschedules != 1 {
		t.Fatalf("store saw %d Reschedule calls, want 1", fs.reschedules)
	}
	wantNextRunAt := base.Add(5 * time.Second) // defaulted RetryBackoff
	if !fs.lastResched.nextRunAt.Equal(wantNextRunAt) {
		t.Errorf("Reschedule nextRunAt = %v, want %v (storeNow + defaulted RetryBackoff)",
			fs.lastResched.nextRunAt, wantNextRunAt)
	}

	// Run with an already-cancelled ctx must return ctx.Err() without
	// panicking: the ticker is built from the defaulted TickInterval.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if err := e.Run(cancelled); !errors.Is(err, context.Canceled) {
		t.Errorf("Run(cancelled ctx) error = %v, want %v", err, context.Canceled)
	}
}

// TestEngineRunsExactlyMaxAttempts pins A2: the store counts the current run
// in job.Attempt, so the dead-letter decision is Attempt >= MaxAttempts. With
// MaxAttempts=2 a failing job runs exactly 2 times and is Dead after; the
// final run must not also be rescheduled.
func TestEngineRunsExactlyMaxAttempts(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	const (
		owner       = "test-engine"
		backoff     = time.Minute
		maxAttempts = 2
	)

	fs := newFakeStore(base)
	e := NewEngine(fs, Config{
		Owner:         owner,
		LeaseDuration: time.Minute,
		BatchSize:     10,
		MaxAttempts:   maxAttempts,
		RetryBackoff:  backoff,
	})

	var calls int
	e.Handle("always.fails", func(_ context.Context, _ Job) error {
		calls++
		return errors.New("nope")
	})

	ctx := context.Background()
	job, err := e.EnqueueIn(ctx, "always.fails", []byte("{}"), 0)
	if err != nil {
		t.Fatalf("EnqueueIn: %v", err)
	}

	// Run 1: claimed with Attempt=1; 1 < 2, so the job is rescheduled and
	// the first retry waits exactly backoff*1.
	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick 1: %v", err)
	}
	got, err := fs.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("Get after run 1: %v", err)
	}
	if got.State != StateRetry || got.Attempt != 1 {
		t.Fatalf("after run 1: state=%s attempt=%d, want retry/1", got.State, got.Attempt)
	}
	if fs.reschedules != 1 {
		t.Fatalf("store saw %d Reschedule calls after run 1, want 1", fs.reschedules)
	}
	if !fs.lastResched.nextRunAt.Equal(base.Add(backoff)) {
		t.Errorf("Reschedule nextRunAt = %v, want %v (storeNow + backoff*1)", fs.lastResched.nextRunAt, base.Add(backoff))
	}

	// Run 2: claimed with Attempt=2; 2 >= 2 -> Dead. No second Reschedule.
	fs.Advance(backoff)
	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick 2: %v", err)
	}

	if calls != 2 {
		t.Errorf("handler called %d times, want 2 (exactly MaxAttempts runs)", calls)
	}
	got, err = fs.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("Get after run 2: %v", err)
	}
	if got.State != StateDead {
		t.Errorf("after run 2: state = %s, want %s", got.State, StateDead)
	}
	if got.Attempt != maxAttempts {
		t.Errorf("after run 2: attempt = %d, want %d", got.Attempt, maxAttempts)
	}
	if got.LastError != "nope" {
		t.Errorf("LastError = %q, want %q", got.LastError, "nope")
	}
	if fs.reschedules != 1 {
		t.Errorf("store saw %d Reschedule calls after the final run, want 1 (no reschedule after Dead)", fs.reschedules)
	}
	if got.LeaseOwner != "" || !got.LeaseUntil.IsZero() {
		t.Errorf("dead job lease = (%q, %v), want cleared lease", got.LeaseOwner, got.LeaseUntil)
	}
}

// TestEngineRecoversHandlerPanic pins A4: a panicking handler cannot unwind
// through tick. The panic is recovered, the job is dead-lettered with the
// panic value as lastErr, and the rest of the batch still executes.
func TestEngineRecoversHandlerPanic(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	fs := newFakeStore(base)
	e := NewEngine(fs, Config{
		Owner:         "test-engine",
		LeaseDuration: time.Minute,
		BatchSize:     10,
		MaxAttempts:   3,
		RetryBackoff:  time.Minute,
	})

	e.Handle("panics", func(_ context.Context, _ Job) error {
		panic("kaboom")
	})
	e.Handle("normal", func(_ context.Context, _ Job) error {
		return nil
	})

	ctx := context.Background()
	panickedJob, err := e.EnqueueIn(ctx, "panics", []byte("{}"), 0)
	if err != nil {
		t.Fatalf("EnqueueIn (panicking kind): %v", err)
	}
	normalJob, err := e.EnqueueIn(ctx, "normal", []byte("{}"), 0)
	if err != nil {
		t.Fatalf("EnqueueIn (normal kind): %v", err)
	}

	// Both jobs are due at base and claimed in one batch; the panic in the
	// first handler must not stop the second.
	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick: %v", err)
	}

	got, err := fs.Get(ctx, panickedJob.ID)
	if err != nil {
		t.Fatalf("Get panicking job: %v", err)
	}
	if got.State != StateDead {
		t.Errorf("panicking job state = %s, want %s", got.State, StateDead)
	}
	if !strings.Contains(got.LastError, "panic:") || !strings.Contains(got.LastError, "kaboom") {
		t.Errorf("panicking job LastError = %q, want it to contain %q and %q", got.LastError, "panic:", "kaboom")
	}
	if got.LeaseOwner != "" || !got.LeaseUntil.IsZero() {
		t.Errorf("dead job lease = (%q, %v), want cleared lease", got.LeaseOwner, got.LeaseUntil)
	}

	got, err = fs.Get(ctx, normalJob.ID)
	if err != nil {
		t.Fatalf("Get normal job: %v", err)
	}
	if got.State != StateCompleted {
		t.Errorf("normal job state = %s, want %s (engine continued after the panic)", got.State, StateCompleted)
	}
}

// TestEnginePropagatesStoreError pins A5 (non-fencing): a store error from
// Reschedule that is NOT ErrNotClaimed must propagate out of tick.
func TestEnginePropagatesStoreError(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	fs := newFakeStore(base)
	e := NewEngine(fs, Config{
		Owner:         "test-engine",
		LeaseDuration: time.Minute,
		BatchSize:     10,
		MaxAttempts:   3,
		RetryBackoff:  time.Minute,
	})

	var calls int
	e.Handle("flaky", func(_ context.Context, _ Job) error {
		calls++
		return errors.New("boom")
	})

	ctx := context.Background()
	job, err := e.EnqueueIn(ctx, "flaky", []byte("{}"), 0)
	if err != nil {
		t.Fatalf("EnqueueIn: %v", err)
	}

	storeErr := errors.New("disk on fire")
	fs.rescheduleErr = storeErr

	if err := e.tick(ctx); !errors.Is(err, storeErr) {
		t.Fatalf("tick error = %v, want %v", err, storeErr)
	}
	if calls != 1 {
		t.Errorf("handler called %d times, want 1", calls)
	}

	// Reschedule failed before mutating, so the job stays claimed.
	got, err := fs.Get(ctx, job.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.State != StateRunning {
		t.Errorf("job state = %s, want %s (Reschedule failed, no transition applied)", got.State, StateRunning)
	}
}

// TestEngineIgnoresFencingError pins A5 (fencing): ErrNotClaimed means the
// lease expired mid-run and another worker took over (at-least-once), so the
// engine deliberately ignores it: tick does not return it and the rest of the
// batch still executes.
func TestEngineIgnoresFencingError(t *testing.T) {
	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	fs := newFakeStore(base)
	e := NewEngine(fs, Config{
		Owner:         "test-engine",
		LeaseDuration: time.Minute,
		BatchSize:     10,
		MaxAttempts:   3,
		RetryBackoff:  time.Minute,
	})

	var failingCalls, normalCalls int
	e.Handle("fenced", func(_ context.Context, _ Job) error {
		failingCalls++
		return errors.New("boom")
	})
	e.Handle("normal", func(_ context.Context, _ Job) error {
		normalCalls++
		return nil
	})

	ctx := context.Background()
	fencedJob, err := e.EnqueueIn(ctx, "fenced", []byte("{}"), 0)
	if err != nil {
		t.Fatalf("EnqueueIn (fenced kind): %v", err)
	}
	normalJob, err := e.EnqueueIn(ctx, "normal", []byte("{}"), 0)
	if err != nil {
		t.Fatalf("EnqueueIn (normal kind): %v", err)
	}

	fs.rescheduleFenced = true

	if err := e.tick(ctx); err != nil {
		t.Fatalf("tick error = %v, want nil (ErrNotClaimed is deliberately ignored)", err)
	}

	if failingCalls != 1 || normalCalls != 1 {
		t.Errorf("handler calls = (fenced %d, normal %d), want (1, 1)", failingCalls, normalCalls)
	}

	got, err := fs.Get(ctx, normalJob.ID)
	if err != nil {
		t.Fatalf("Get normal job: %v", err)
	}
	if got.State != StateCompleted {
		t.Errorf("normal job state = %s, want %s (engine continued past the fencing error)", got.State, StateCompleted)
	}

	// The fenced Reschedule was a no-op: the job is untouched.
	got, err = fs.Get(ctx, fencedJob.ID)
	if err != nil {
		t.Fatalf("Get fenced job: %v", err)
	}
	if got.State != StateRunning || got.LastError != "" {
		t.Errorf("fenced job = (%s, lastErr %q), want untouched (running, empty lastErr)", got.State, got.LastError)
	}
}
