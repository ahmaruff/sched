package file_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ahmaruff/sched"
	"github.com/ahmaruff/sched/store/file"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func sampleJob(id string, runAt time.Time, payload []byte) sched.Job {
	return sched.Job{
		ID:          id,
		Kind:        "email.send",
		Payload:     payload,
		RunAt:       runAt,
		State:       sched.StatePending,
		MaxAttempts: 3,
		CreatedAt:   runAt,
		UpdatedAt:   runAt,
	}
}

// TestNewRequiresDirectory pins the explicit-directory contract: opening
// without a directory is an error, and the error names the requirement.
func TestNewRequiresDirectory(t *testing.T) {
	for _, dir := range []string{"", "   "} {
		_, err := file.New(dir)
		if err == nil {
			t.Fatalf("New(%q) = nil error, want error", dir)
		}
		if !strings.Contains(err.Error(), "directory is required") {
			t.Errorf("New(%q) error = %q, want it to name the requirement", dir, err)
		}
	}
}

func TestEnqueueValidationConflictAndPayloadIsolation(t *testing.T) {
	ctx := context.Background()
	clk := &fakeClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}

	s, err := file.NewWithClock(t.TempDir(), clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock: %v", err)
	}
	defer s.Close()

	// Invalid job checks.
	if err := s.Enqueue(ctx, sampleJob("", clk.Now(), nil)); !errors.Is(err, sched.ErrInvalidJob) {
		t.Fatalf("empty ID err = %v, want %v", err, sched.ErrInvalidJob)
	}
	badKind := sampleJob("j1", clk.Now(), nil)
	badKind.Kind = ""
	if err := s.Enqueue(ctx, badKind); !errors.Is(err, sched.ErrInvalidJob) {
		t.Fatalf("empty Kind err = %v, want %v", err, sched.ErrInvalidJob)
	}
	badAttempts := sampleJob("j1", clk.Now(), nil)
	badAttempts.MaxAttempts = 0
	if err := s.Enqueue(ctx, badAttempts); !errors.Is(err, sched.ErrInvalidJob) {
		t.Fatalf("MaxAttempts=0 err = %v, want %v", err, sched.ErrInvalidJob)
	}

	// Enqueue with caller-owned payload slice, then mutate caller slice.
	callerPayload := []byte(`{"to":"user@example.com"}`)
	orig := sampleJob("job-1", clk.Now(), callerPayload)
	if err := s.Enqueue(ctx, orig); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	callerPayload[0] = 'X'

	// Duplicate ID must return ErrConflict and leave original job untouched.
	mutated := sampleJob("job-1", clk.Now().Add(time.Hour), []byte(`{"to":"other@example.com"}`))
	if err := s.Enqueue(ctx, mutated); !errors.Is(err, sched.ErrConflict) {
		t.Fatalf("duplicate Enqueue err = %v, want %v", err, sched.ErrConflict)
	}

	got, err := s.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(got.Payload) != `{"to":"user@example.com"}` {
		t.Fatalf("Payload = %q, want isolated original payload", string(got.Payload))
	}

	// Mutating returned payload slice must not affect subsequent Get.
	got.Payload[1] = '?'
	gotAgain, err := s.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("Get again: %v", err)
	}
	if string(gotAgain.Payload) != `{"to":"user@example.com"}` {
		t.Fatalf("Payload after caller mutation = %q, want unchanged", string(gotAgain.Payload))
	}
}

func TestPersistenceAcrossRestartAndTempCleanup(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := &fakeClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}

	s1, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s1: %v", err)
	}

	jobA := sampleJob("job-a", clk.Now(), []byte("alpha"))
	jobB := sampleJob("job-b", clk.Now().Add(10*time.Second), []byte("beta"))
	if err := s1.Enqueue(ctx, jobA); err != nil {
		t.Fatalf("Enqueue job-a: %v", err)
	}
	if err := s1.Enqueue(ctx, jobB); err != nil {
		t.Fatalf("Enqueue job-b: %v", err)
	}

	claimed, err := s1.ClaimDue(ctx, "worker-1", time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimDue: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != "job-a" {
		t.Fatalf("claimed = %+v, want [job-a]", claimed)
	}
	if err := s1.Complete(ctx, "job-a", "worker-1"); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	// Simulate an orphan temp file left before restart.
	orphan := filepath.Join(dir, ".tmp-stale-12345")
	if err := os.WriteFile(orphan, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write orphan temp: %v", err)
	}

	// Reopen store from disk.
	s2, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s2: %v", err)
	}
	defer s2.Close()

	if _, err := os.Stat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected orphan temp file removed on open, stat err = %v", err)
	}

	gotA, err := s2.Get(ctx, "job-a")
	if err != nil {
		t.Fatalf("Get job-a after restart: %v", err)
	}
	if gotA.State != sched.StateCompleted || gotA.Attempt != 1 {
		t.Fatalf("job-a after restart = state:%s attempt:%d, want completed/1", gotA.State, gotA.Attempt)
	}

	gotB, err := s2.Get(ctx, "job-b")
	if err != nil {
		t.Fatalf("Get job-b after restart: %v", err)
	}
	if gotB.State != sched.StatePending {
		t.Fatalf("job-b state = %s, want pending", gotB.State)
	}

	// Advance clock past job-b RunAt and claim/reschedule/dead.
	clk.Advance(10 * time.Second)
	claimed2, err := s2.ClaimDue(ctx, "worker-2", 30*time.Second, 10)
	if err != nil {
		t.Fatalf("ClaimDue s2: %v", err)
	}
	if len(claimed2) != 1 || claimed2[0].ID != "job-b" {
		t.Fatalf("claimed2 = %+v, want [job-b]", claimed2)
	}

	nextRun := clk.Now().Add(time.Minute)
	if err := s2.Reschedule(ctx, "job-b", "worker-2", nextRun, "temporary failure"); err != nil {
		t.Fatalf("Reschedule: %v", err)
	}

	gotResched, err := s2.Get(ctx, "job-b")
	if err != nil {
		t.Fatalf("Get rescheduled: %v", err)
	}
	if gotResched.State != sched.StateRetry || !gotResched.RunAt.Equal(nextRun) || gotResched.LastError != "temporary failure" {
		t.Fatalf("unexpected rescheduled job: %+v", gotResched)
	}

	// Non-owner cannot Complete/Reschedule/RenewLease/Dead.
	if err := s2.Complete(ctx, "job-b", "wrong-owner"); !errors.Is(err, sched.ErrNotClaimed) {
		t.Fatalf("Complete wrong owner err = %v, want %v", err, sched.ErrNotClaimed)
	}

	// Re-claim after backoff and mark Dead.
	clk.Advance(time.Minute)
	if _, err := s2.ClaimDue(ctx, "worker-2", 30*time.Second, 10); err != nil {
		t.Fatalf("ClaimDue retry: %v", err)
	}
	if err := s2.Dead(ctx, "job-b", "worker-2", "fatal error"); err != nil {
		t.Fatalf("Dead: %v", err)
	}

	gotDead, err := s2.Get(ctx, "job-b")
	if err != nil {
		t.Fatalf("Get dead: %v", err)
	}
	if gotDead.State != sched.StateDead || gotDead.LastError != "fatal error" {
		t.Fatalf("unexpected dead job: %+v", gotDead)
	}

	// Ensure no unexpected extra files remain.
	matches, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	if len(matches) != 2 {
		t.Fatalf("json files count = %d, want 2 (%v)", len(matches), matches)
	}
}

func TestConcurrentEnqueueAndClaimRaceFree(t *testing.T) {
	ctx := context.Background()
	clk := &fakeClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}

	s, err := file.NewWithClock(t.TempDir(), clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock: %v", err)
	}
	defer s.Close()

	const workers = 8
	const jobsPerWorker = 15

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for j := 0; j < jobsPerWorker; j++ {
				id := filepath.Base(t.TempDir()) + "-" + string(rune('a'+workerID)) + "-" + string(rune('0'+(j%10))) + "-" + string(rune('A'+(j/10)))
				job := sampleJob(id, clk.Now(), []byte("work"))
				if err := s.Enqueue(ctx, job); err != nil {
					t.Errorf("Enqueue(%s): %v", id, err)
				}
			}
		}(w)
	}
	wg.Wait()

	var claimedTotal int
	for {
		batch, err := s.ClaimDue(ctx, "runner", time.Minute, 16)
		if err != nil {
			t.Fatalf("ClaimDue: %v", err)
		}
		if len(batch) == 0 {
			break
		}
		claimedTotal += len(batch)
		for _, item := range batch {
			if err := s.Complete(ctx, item.ID, "runner"); err != nil {
				t.Fatalf("Complete(%s): %v", item.ID, err)
			}
		}
	}

	if claimedTotal != workers*jobsPerWorker {
		t.Fatalf("claimedTotal = %d, want %d", claimedTotal, workers*jobsPerWorker)
	}
}

func TestEnqueueRejectsUnsafeIDs(t *testing.T) {
	ctx := context.Background()
	clk := &fakeClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}
	dir := t.TempDir()

	s, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock: %v", err)
	}
	defer s.Close()

	// Hostile and unsafe IDs must be rejected: they would escape the store
	// directory (path traversal) or make unusable file names.
	for _, id := range []string{"../x", "a/b", ".", "..", `a\b`, "/etc/x", " spaced", "trailing "} {
		job := sampleJob(id, clk.Now(), nil)
		if err := s.Enqueue(ctx, job); !errors.Is(err, sched.ErrInvalidJob) {
			t.Fatalf("Enqueue(%q) err = %v, want %v", id, err, sched.ErrInvalidJob)
		}
	}

	// A valid but edge-case ID is accepted.
	if err := s.Enqueue(ctx, sampleJob("a.b-c_1", clk.Now(), nil)); err != nil {
		t.Fatalf("Enqueue(a.b-c_1): %v", err)
	}

	// Nothing escaped the store directory: only the valid job file exists.
	matches, err := filepath.Glob(filepath.Join(dir, "*.json"))
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	if len(matches) != 1 || filepath.Base(matches[0]) != "a.b-c_1.json" {
		t.Fatalf("json files = %v, want only [a.b-c_1.json]", matches)
	}
}

func TestCorruptFileQuarantinedOnOpen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := &fakeClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}

	s1, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s1: %v", err)
	}
	if err := s1.Enqueue(ctx, sampleJob("job-keep", clk.Now(), []byte("ok"))); err != nil {
		t.Fatalf("Enqueue job-keep: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	// Plant an undecodable file and a decodable file with no ID.
	garbage := filepath.Join(dir, "garbage.json")
	if err := os.WriteFile(garbage, []byte("{not json"), 0o600); err != nil {
		t.Fatalf("write garbage: %v", err)
	}
	missingID := filepath.Join(dir, "missing-id.json")
	if err := os.WriteFile(missingID, []byte(`{"Kind":"email.send"}`), 0o600); err != nil {
		t.Fatalf("write missing-id: %v", err)
	}

	// Open must succeed despite the corrupt files.
	s2, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s2: %v", err)
	}
	defer s2.Close()

	got, err := s2.Get(ctx, "job-keep")
	if err != nil {
		t.Fatalf("Get job-keep after reopen: %v", err)
	}
	if got.State != sched.StatePending {
		t.Fatalf("job-keep state = %s, want pending", got.State)
	}

	// Both offenders quarantined as <name>.corrupt; originals gone.
	for _, name := range []string{"garbage.json.corrupt", "missing-id.json.corrupt"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("expected quarantined file %s: %v", name, err)
		}
	}
	for _, name := range []string{"garbage.json", "missing-id.json"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected original %s gone, stat err = %v", name, err)
		}
	}

	// Second open: quarantined files are outside the *.json scan, so they are
	// skipped by construction — never re-quarantined, names unchanged.
	s3, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s3: %v", err)
	}
	defer s3.Close()

	for _, name := range []string{"garbage.json.corrupt", "missing-id.json.corrupt"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Fatalf("expected quarantined file %s unchanged after second open: %v", name, err)
		}
	}
	for _, name := range []string{"garbage.json", "missing-id.json"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("original %s must not reappear, stat err = %v", name, err)
		}
	}
}

func TestClaimDueDeadLettersExhaustedJob(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := &fakeClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}

	s, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock: %v", err)
	}

	job := sampleJob("dead-job", clk.Now(), nil)
	job.MaxAttempts = 1
	if err := s.Enqueue(ctx, job); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// First claim runs the job: Attempt 0 -> 1, budget exhausted.
	claimed, err := s.ClaimDue(ctx, "w1", time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimDue: %v", err)
	}
	if len(claimed) != 1 || claimed[0].ID != "dead-job" {
		t.Fatalf("claimed = %+v, want [dead-job]", claimed)
	}

	// After the lease expires the exhausted job must dead-letter instead of
	// being handed out again.
	clk.Advance(2 * time.Minute)
	retry, err := s.ClaimDue(ctx, "w2", time.Minute, 10)
	if err != nil {
		t.Fatalf("ClaimDue after expiry: %v", err)
	}
	if len(retry) != 0 {
		t.Fatalf("retry = %+v, want no jobs", retry)
	}

	got, err := s.Get(ctx, "dead-job")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.State != sched.StateDead || got.Attempt != 1 || got.LeaseOwner != "" {
		t.Fatalf("dead-job = state:%s attempt:%d owner:%q, want dead/1/empty", got.State, got.Attempt, got.LeaseOwner)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Dead-letter decision is persisted across a restart.
	s2, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s2: %v", err)
	}
	defer s2.Close()

	got2, err := s2.Get(ctx, "dead-job")
	if err != nil {
		t.Fatalf("Get after restart: %v", err)
	}
	if got2.State != sched.StateDead || got2.Attempt != 1 {
		t.Fatalf("dead-job after restart = state:%s attempt:%d, want dead/1", got2.State, got2.Attempt)
	}
}

func TestRenewLeasePersistsAndFences(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := &fakeClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}

	s, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock: %v", err)
	}
	if err := s.Enqueue(ctx, sampleJob("renew-job", clk.Now(), nil)); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, err := s.ClaimDue(ctx, "w1", 30*time.Second, 10); err != nil {
		t.Fatalf("ClaimDue: %v", err)
	}

	// Wrong owner is fenced.
	if err := s.RenewLease(ctx, "renew-job", "w2", clk.Now().Add(time.Hour)); !errors.Is(err, sched.ErrNotClaimed) {
		t.Fatalf("RenewLease wrong owner err = %v, want %v", err, sched.ErrNotClaimed)
	}

	newLease := clk.Now().Add(10 * time.Minute)
	if err := s.RenewLease(ctx, "renew-job", "w1", newLease); err != nil {
		t.Fatalf("RenewLease: %v", err)
	}

	got, err := s.Get(ctx, "renew-job")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.State != sched.StateRunning || !got.LeaseUntil.Equal(newLease) {
		t.Fatalf("renew-job = state:%s leaseUntil:%v, want running/%v", got.State, got.LeaseUntil, newLease)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Renewed lease is persisted across a restart.
	s2, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s2: %v", err)
	}
	defer s2.Close()

	got2, err := s2.Get(ctx, "renew-job")
	if err != nil {
		t.Fatalf("Get after restart: %v", err)
	}
	if !got2.LeaseUntil.Equal(newLease) {
		t.Fatalf("leaseUntil after restart = %v, want %v", got2.LeaseUntil, newLease)
	}
}

func TestAttemptSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	clk := &fakeClock{t: time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)}

	s1, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s1: %v", err)
	}
	if err := s1.Enqueue(ctx, sampleJob("lease-job", clk.Now(), nil)); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	if _, err := s1.ClaimDue(ctx, "w1", time.Minute, 10); err != nil {
		t.Fatalf("ClaimDue: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("Close s1: %v", err)
	}

	// Reopen: the claim (Attempt 0 -> 1, running, lease taken) is on disk.
	s2, err := file.NewWithClock(dir, clk.Now)
	if err != nil {
		t.Fatalf("NewWithClock s2: %v", err)
	}
	defer s2.Close()

	got, err := s2.Get(ctx, "lease-job")
	if err != nil {
		t.Fatalf("Get after restart: %v", err)
	}
	if got.State != sched.StateRunning || got.Attempt != 1 || got.LeaseOwner != "w1" {
		t.Fatalf("lease-job after restart = state:%s attempt:%d owner:%q, want running/1/w1", got.State, got.Attempt, got.LeaseOwner)
	}
}
