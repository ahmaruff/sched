package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ahmaruff/sched"
)

var jobSeq atomic.Uint64

type jobOption func(*sched.Job)

func newDummyJob(opts ...jobOption) sched.Job {
	id := fmt.Sprintf("job-%d", jobSeq.Add(1))
	baseTime := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	j := sched.Job{
		ID:          id,
		Kind:        "test.job",
		Payload:     []byte(`{"hello":"world"}`),
		RunAt:       baseTime,
		State:       sched.StatePending,
		Attempt:     0,
		MaxAttempts: 3,
		CreatedAt:   baseTime,
		UpdatedAt:   baseTime,
	}

	for _, opt := range opts {
		if opt != nil {
			opt(&j)
		}
	}
	return j
}

func withID(id string) jobOption {
	return func(j *sched.Job) { j.ID = id }
}

func withKind(kind string) jobOption {
	return func(j *sched.Job) { j.Kind = kind }
}

func withPayload(p []byte) jobOption {
	return func(j *sched.Job) { j.Payload = p }
}

func withRunAt(t time.Time) jobOption {
	return func(j *sched.Job) { j.RunAt = t }
}

func withState(st sched.State) jobOption {
	return func(j *sched.Job) { j.State = st }
}

// func withLease(owner string, until time.Time) jobOption {
// 	return func(j *sched.Job) {
// 		j.State = sched.StateRunning
// 		j.LeaseOwner = owner
// 		j.LeaseUntil = until
// 	}
// }

func mustNewStore(t *testing.T) *MemStore {
	t.Helper()
	s, err := NewMemStore()
	if err != nil {
		t.Fatalf("NewMemStore() unexpected error: %v", err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Errorf("Close() unexpected error: %v", err)
		}
	})
	return s
}

func TestEnqueueValidationAndConflict(t *testing.T) {
	ctx := context.Background()
	s := mustNewStore(t)

	// A2: empty ID or empty Kind returns ErrInvalidJob.
	if err := s.Enqueue(ctx, newDummyJob(withID(""))); !errors.Is(err, sched.ErrInvalidJob) {
		t.Fatalf("Enqueue(empty ID) error = %v, want %v", err, sched.ErrInvalidJob)
	}
	if err := s.Enqueue(ctx, newDummyJob(withID("valid-id"), withKind(""))); !errors.Is(err, sched.ErrInvalidJob) {
		t.Fatalf("Enqueue(empty Kind) error = %v, want %v", err, sched.ErrInvalidJob)
	}

	// A3: MaxAttempts < 1 returns ErrInvalidJob.
	badAttempts := newDummyJob(withID("bad-attempts"))
	badAttempts.MaxAttempts = 0
	if err := s.Enqueue(ctx, badAttempts); !errors.Is(err, sched.ErrInvalidJob) {
		t.Fatalf("Enqueue(MaxAttempts=0) error = %v, want %v", err, sched.ErrInvalidJob)
	}

	// A1: duplicate ID returns ErrConflict and leaves original stored job unchanged.
	orig := newDummyJob(
		withID("dup-job"),
		withKind("email.send"),
		withPayload([]byte(`{"step":1}`)),
	)
	if err := s.Enqueue(ctx, orig); err != nil {
		t.Fatalf("initial Enqueue() error = %v", err)
	}

	mutatedCopy := newDummyJob(
		withID("dup-job"),
		withKind("email.other"),
		withPayload([]byte(`{"step":999}`)),
	)
	if err := s.Enqueue(ctx, mutatedCopy); !errors.Is(err, sched.ErrConflict) {
		t.Fatalf("duplicate Enqueue() error = %v, want %v", err, sched.ErrConflict)
	}

	got, err := s.Get(ctx, "dup-job")
	if err != nil {
		t.Fatalf("Get(dup-job) error = %v", err)
	}
	if !reflect.DeepEqual(got, orig) {
		t.Fatalf("stored job after conflict = %+v, want original %+v", got, orig)
	}
}

func TestEnqueueAndGetJob(t *testing.T) {
	ctx := context.Background()
	s := mustNewStore(t)

	// Missing job returns ErrNotFound.
	if _, err := s.Get(ctx, "missing-id"); !errors.Is(err, sched.ErrNotFound) {
		t.Fatalf("Get(missing-id) error = %v, want %v", err, sched.ErrNotFound)
	}

	j := newDummyJob(withID("job-1"), withKind("mail.send"))
	if err := s.Enqueue(ctx, j); err != nil {
		t.Fatalf("Enqueue() unexpected error: %v", err)
	}

	got, err := s.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("Get(job-1) unexpected error: %v", err)
	}

	if !reflect.DeepEqual(got, j) {
		t.Fatalf("Get(job-1) = %+v, want %+v", got, j)
	}
}

func TestPayloadIsolation(t *testing.T) {
	ctx := context.Background()
	s := mustNewStore(t)

	orig := []byte("secret-payload")
	j := newDummyJob(withID("iso-1"), withPayload(orig))
	if err := s.Enqueue(ctx, j); err != nil {
		t.Fatalf("Enqueue() unexpected error: %v", err)
	}

	// Mutate caller slice after Enqueue.
	orig[0] = 'X'

	got1, err := s.Get(ctx, "iso-1")
	if err != nil {
		t.Fatalf("Get() unexpected error: %v", err)
	}
	if !bytes.Equal(got1.Payload, []byte("secret-payload")) {
		t.Fatalf("Payload after caller mutation = %q, want %q", got1.Payload, "secret-payload")
	}

	// Mutate slice returned by Get.
	got1.Payload[1] = 'Y'

	got2, err := s.Get(ctx, "iso-1")
	if err != nil {
		t.Fatalf("Get() second call unexpected error: %v", err)
	}
	if !bytes.Equal(got2.Payload, []byte("secret-payload")) {
		t.Fatalf("Payload after returned slice mutation = %q, want %q", got2.Payload, "secret-payload")
	}
}

func TestClaimDueTimingLimitAndOrdering(t *testing.T) {
	ctx := context.Background()
	s := mustNewStore(t)

	base := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	now := base.Add(10 * time.Second)
	leaseUntil := now.Add(30 * time.Second)

	// Two due jobs with same RunAt -> ordered by ID ("job-a" before "job-b").
	// One earlier due job -> ordered first.
	// One future job -> not claimable at `now`.
	jobs := []sched.Job{
		newDummyJob(withID("job-b"), withRunAt(base.Add(5*time.Second))),
		newDummyJob(withID("job-future"), withRunAt(now.Add(1*time.Minute))),
		newDummyJob(withID("job-a"), withRunAt(base.Add(5*time.Second))),
		newDummyJob(withID("job-earlier"), withRunAt(base)),
	}
	for _, j := range jobs {
		if err := s.Enqueue(ctx, j); err != nil {
			t.Fatalf("Enqueue(%s) error: %v", j.ID, err)
		}
	}

	// Claim batch of 2: should get "job-earlier", then "job-a".
	batch1, err := s.ClaimDue(ctx, now, "worker-1", leaseUntil, 2)
	if err != nil {
		t.Fatalf("ClaimDue() batch 1 error: %v", err)
	}
	if len(batch1) != 2 {
		t.Fatalf("len(batch1) = %d, want 2", len(batch1))
	}
	if batch1[0].ID != "job-earlier" || batch1[1].ID != "job-a" {
		t.Fatalf("claimed order = [%s, %s], want [job-earlier, job-a]", batch1[0].ID, batch1[1].ID)
	}
	for _, claimed := range batch1 {
		if claimed.State != sched.StateRunning {
			t.Errorf("job %s State = %s, want %s", claimed.ID, claimed.State, sched.StateRunning)
		}
		if claimed.LeaseOwner != "worker-1" {
			t.Errorf("job %s LeaseOwner = %q, want %q", claimed.ID, claimed.LeaseOwner, "worker-1")
		}
		if !claimed.LeaseUntil.Equal(leaseUntil) {
			t.Errorf("job %s LeaseUntil = %v, want %v", claimed.ID, claimed.LeaseUntil, leaseUntil)
		}
	}

	// Claim remaining due job ("job-b"); "job-future" stays pending.
	batch2, err := s.ClaimDue(ctx, now, "worker-1", leaseUntil, 5)
	if err != nil {
		t.Fatalf("ClaimDue() batch 2 error: %v", err)
	}
	if len(batch2) != 1 || batch2[0].ID != "job-b" {
		t.Fatalf("batch2 = %+v, want single job-b", batch2)
	}

	futureJob, err := s.Get(ctx, "job-future")
	if err != nil {
		t.Fatalf("Get(job-future) error: %v", err)
	}
	if futureJob.State != sched.StatePending {
		t.Fatalf("job-future State = %s, want %s", futureJob.State, sched.StatePending)
	}
}

func TestExpiredLeaseRecoveryAndFencing(t *testing.T) {
	ctx := context.Background()
	s := mustNewStore(t)

	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	j := newDummyJob(withID("lease-job"), withRunAt(t0))
	if err := s.Enqueue(ctx, j); err != nil {
		t.Fatalf("Enqueue() error: %v", err)
	}

	firstLease := t0.Add(10 * time.Second)
	claimed, err := s.ClaimDue(ctx, t0, "worker-1", firstLease, 1)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("initial ClaimDue() = (%d, %v), want (1, nil)", len(claimed), err)
	}

	// Before expiry: worker-2 cannot claim it.
	beforeExpiry := t0.Add(5 * time.Second)
	stolen, err := s.ClaimDue(ctx, beforeExpiry, "worker-2", beforeExpiry.Add(10*time.Second), 1)
	if err != nil {
		t.Fatalf("ClaimDue() before expiry error: %v", err)
	}
	if len(stolen) != 0 {
		t.Fatalf("len(stolen) before expiry = %d, want 0", len(stolen))
	}

	// After expiry: worker-2 takes over the lease.
	afterExpiry := t0.Add(11 * time.Second)
	secondLease := afterExpiry.Add(10 * time.Second)
	reclaimed, err := s.ClaimDue(ctx, afterExpiry, "worker-2", secondLease, 1)
	if err != nil {
		t.Fatalf("ClaimDue() after expiry error: %v", err)
	}
	if len(reclaimed) != 1 || reclaimed[0].LeaseOwner != "worker-2" {
		t.Fatalf("reclaimed = %+v, want LeaseOwner=worker-2", reclaimed)
	}

	// Stale worker-1 trying to Complete or Reschedule must fail with ErrNotClaimed.
	if err := s.Complete(ctx, "lease-job", "worker-1", afterExpiry); !errors.Is(err, sched.ErrNotClaimed) {
		t.Fatalf("stale Complete() error = %v, want %v", err, sched.ErrNotClaimed)
	}
	if err := s.Reschedule(ctx, "lease-job", "worker-1", afterExpiry.Add(time.Minute), 1, "boom", afterExpiry); !errors.Is(err, sched.ErrNotClaimed) {
		t.Fatalf("stale Reschedule() error = %v, want %v", err, sched.ErrNotClaimed)
	}

	// Active worker-2 can complete cleanly.
	if err := s.Complete(ctx, "lease-job", "worker-2", afterExpiry.Add(time.Second)); err != nil {
		t.Fatalf("worker-2 Complete() error: %v", err)
	}
	doneJob, err := s.Get(ctx, "lease-job")
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}
	if doneJob.State != sched.StateCompleted || doneJob.LeaseOwner != "" || !doneJob.LeaseUntil.IsZero() {
		t.Fatalf("completed job = %+v, want StateCompleted and cleared lease", doneJob)
	}
}

func TestRenewLeaseRescheduleAndDead(t *testing.T) {
	ctx := context.Background()
	s := mustNewStore(t)

	t0 := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	// 1. RenewLease success & wrong-owner rejection.
	j1 := newDummyJob(withID("renew-job"), withRunAt(t0))
	if err := s.Enqueue(ctx, j1); err != nil {
		t.Fatalf("Enqueue() error: %v", err)
	}
	if _, err := s.ClaimDue(ctx, t0, "w1", t0.Add(10*time.Second), 1); err != nil {
		t.Fatalf("ClaimDue() error: %v", err)
	}

	renewedUntil := t0.Add(25 * time.Second)
	if err := s.RenewLease(ctx, "renew-job", "w1", renewedUntil, time.Now()); err != nil {
		t.Fatalf("RenewLease() error: %v", err)
	}
	gotRenewed, err := s.Get(ctx, "renew-job")
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}
	if !gotRenewed.LeaseUntil.Equal(renewedUntil) {
		t.Fatalf("LeaseUntil = %v, want %v", gotRenewed.LeaseUntil, renewedUntil)
	}
	if err := s.RenewLease(ctx, "renew-job", "w2", t0.Add(40*time.Second), time.Now()); !errors.Is(err, sched.ErrNotClaimed) {
		t.Fatalf("RenewLease(wrong owner) error = %v, want %v", err, sched.ErrNotClaimed)
	}

	// 2. Reschedule moves job to StateRetry and respects nextRunAt.
	nextRun := t0.Add(1 * time.Minute)
	if err := s.Reschedule(ctx, "renew-job", "w1", nextRun, 1, "temporary failure", t0.Add(2*time.Second)); err != nil {
		t.Fatalf("Reschedule() error: %v", err)
	}
	retried, err := s.Get(ctx, "renew-job")
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}
	if retried.State != sched.StateRetry || retried.Attempt != 1 || retried.LastError != "temporary failure" || !retried.RunAt.Equal(nextRun) {
		t.Fatalf("retried job = %+v", retried)
	}
	if claimedBeforeRetry, err := s.ClaimDue(ctx, nextRun.Add(-time.Second), "w1", nextRun.Add(10*time.Second), 1); err != nil || len(claimedBeforeRetry) != 0 {
		t.Fatalf("ClaimDue() before nextRun = (%d, %v), want (0, nil)", len(claimedBeforeRetry), err)
	}
	if claimedAtRetry, err := s.ClaimDue(ctx, nextRun, "w1", nextRun.Add(10*time.Second), 1); err != nil || len(claimedAtRetry) != 1 {
		t.Fatalf("ClaimDue() at nextRun = (%d, %v), want (1, nil)", len(claimedAtRetry), err)
	}

	// 3. Dead marks job terminal and prevents future claims.
	if err := s.Dead(ctx, "renew-job", "w1", 3, "fatal error", nextRun.Add(5*time.Second)); err != nil {
		t.Fatalf("Dead() error: %v", err)
	}
	deadJob, err := s.Get(ctx, "renew-job")
	if err != nil {
		t.Fatalf("Get() error: %v", err)
	}
	if deadJob.State != sched.StateDead || deadJob.Attempt != 3 || deadJob.LastError != "fatal error" {
		t.Fatalf("dead job = %+v", deadJob)
	}
	if afterDead, err := s.ClaimDue(ctx, nextRun.Add(time.Hour), "w1", nextRun.Add(2*time.Hour), 10); err != nil || len(afterDead) != 0 {
		t.Fatalf("ClaimDue() after Dead = (%d, %v), want (0, nil)", len(afterDead), err)
	}
}

func TestConcurrentClaimDueNoDuplicates(t *testing.T) {
	ctx := context.Background()
	s := mustNewStore(t)

	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	const totalJobs = 50
	for i := range totalJobs {
		j := newDummyJob(withID(fmt.Sprintf("job-%02d", i)), withRunAt(now))
		if err := s.Enqueue(ctx, j); err != nil {
			t.Fatalf("Enqueue() error: %v", err)
		}
	}

	const goroutines = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimedIDs := make(map[string]int)

	for g := range goroutines {
		wg.Add(1)
		go func(workerID string) {
			defer wg.Done()
			for {
				batch, err := s.ClaimDue(ctx, now, workerID, now.Add(30*time.Second), 4)
				if err != nil {
					t.Errorf("ClaimDue(%s) error: %v", workerID, err)
					return
				}
				if len(batch) == 0 {
					return
				}
				mu.Lock()
				for _, job := range batch {
					claimedIDs[job.ID]++
				}
				mu.Unlock()
			}
		}(fmt.Sprintf("worker-%d", g))
	}

	wg.Wait()

	if len(claimedIDs) != totalJobs {
		t.Fatalf("unique claimed jobs = %d, want %d", len(claimedIDs), totalJobs)
	}
	for id, count := range claimedIDs {
		if count != 1 {
			t.Errorf("job %s claimed %d times, want 1", id, count)
		}
	}
}

func TestClaimDueIgnoresTerminalJobs(t *testing.T) {
	ctx := context.Background()
	s := mustNewStore(t)

	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	jobs := []sched.Job{
		newDummyJob(withID("done-job"), withRunAt(now), withState(sched.StateCompleted)),
		newDummyJob(withID("dead-job"), withRunAt(now), withState(sched.StateDead)),
		newDummyJob(withID("due-job"), withRunAt(now), withState(sched.StatePending)),
	}
	for _, j := range jobs {
		if err := s.Enqueue(ctx, j); err != nil {
			t.Fatalf("Enqueue(%s) error: %v", j.ID, err)
		}
	}

	claimed, err := s.ClaimDue(ctx, now, "worker-1", now.Add(30*time.Second), 10)
	if err != nil {
		t.Fatalf("ClaimDue() error: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != "due-job" {
		t.Fatalf("claimed = %+v, want only due-job", claimed)
	}
}
