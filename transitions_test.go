package sched

import (
	"errors"
	"testing"
	"time"
)

// The helpers are pure: each test builds a Job, applies one transition, and
// pins the fields the transition must set and leave alone.

var transitionNow = time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

func TestCheckOwnership(t *testing.T) {
	leased := Job{
		ID:         "j1",
		State:      StateRunning,
		LeaseOwner: "worker-1",
		LeaseUntil: transitionNow.Add(time.Minute),
	}

	if err := CheckOwnership(leased, false, "worker-1"); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing job: err = %v, want ErrNotFound", err)
	}

	if err := CheckOwnership(leased, true, "worker-1"); err != nil {
		t.Errorf("current owner: err = %v, want nil", err)
	}

	if err := CheckOwnership(leased, true, "worker-2"); !errors.Is(err, ErrNotClaimed) {
		t.Errorf("other owner: err = %v, want ErrNotClaimed", err)
	}

	pending := Job{ID: "j2", State: StatePending}
	if err := CheckOwnership(pending, true, "worker-1"); !errors.Is(err, ErrNotClaimed) {
		t.Errorf("not running: err = %v, want ErrNotClaimed", err)
	}
}

func TestApplyClaim(t *testing.T) {
	leaseUntil := transitionNow.Add(time.Minute)

	capJob := Job{ID: "cap", State: StatePending, Attempt: 3, MaxAttempts: 3}
	got, claimed := ApplyClaim(capJob, "worker-1", leaseUntil, transitionNow)
	if claimed {
		t.Fatal("ApplyClaim at Attempt == MaxAttempts claimed, want dead-letter")
	}
	if got.State != StateDead || got.LeaseOwner != "" || !got.LeaseUntil.IsZero() {
		t.Errorf("dead-lettered job = (%s, owner %q, lease %v), want dead with cleared lease",
			got.State, got.LeaseOwner, got.LeaseUntil)
	}
	if got.Attempt != 3 {
		t.Errorf("dead-lettered Attempt = %d, want untouched 3", got.Attempt)
	}
	if !got.UpdatedAt.Equal(transitionNow) {
		t.Errorf("dead-lettered UpdatedAt = %v, want %v", got.UpdatedAt, transitionNow)
	}

	runJob := Job{ID: "run", State: StatePending, Attempt: 2, MaxAttempts: 3}
	got, claimed = ApplyClaim(runJob, "worker-1", leaseUntil, transitionNow)
	if !claimed {
		t.Fatal("ApplyClaim below the cap dead-lettered, want claim")
	}
	if got.Attempt != 3 || got.State != StateRunning || got.LeaseOwner != "worker-1" ||
		!got.LeaseUntil.Equal(leaseUntil) || !got.UpdatedAt.Equal(transitionNow) {
		t.Errorf("claimed job = %+v, want attempt 3, running, worker-1 lease", got)
	}
}

func TestApplyComplete(t *testing.T) {
	j := Job{
		ID:         "j1",
		State:      StateRunning,
		Attempt:    2,
		LeaseOwner: "worker-1",
		LeaseUntil: transitionNow.Add(time.Minute),
		LastError:  "temporary failure",
	}

	got := ApplyComplete(j, transitionNow)
	if got.State != StateCompleted || got.LeaseOwner != "" || !got.LeaseUntil.IsZero() ||
		got.LastError != "" || !got.UpdatedAt.Equal(transitionNow) {
		t.Errorf("completed job = %+v, want completed with lease and LastError cleared", got)
	}
	if got.Attempt != 2 {
		t.Errorf("completed Attempt = %d, want untouched 2", got.Attempt)
	}
}

func TestApplyReschedule(t *testing.T) {
	nextRunAt := transitionNow.Add(5 * time.Minute)
	j := Job{
		ID:         "j1",
		State:      StateRunning,
		Attempt:    1,
		RunAt:      transitionNow,
		LeaseOwner: "worker-1",
		LeaseUntil: transitionNow.Add(time.Minute),
	}

	got := ApplyReschedule(j, nextRunAt, "boom", transitionNow)
	if got.State != StateRetry || !got.RunAt.Equal(nextRunAt) || got.LastError != "boom" ||
		got.LeaseOwner != "" || !got.LeaseUntil.IsZero() || !got.UpdatedAt.Equal(transitionNow) {
		t.Errorf("rescheduled job = %+v, want retry at nextRunAt with lastErr and cleared lease", got)
	}
	if got.Attempt != 1 {
		t.Errorf("rescheduled Attempt = %d, want untouched 1", got.Attempt)
	}
}

func TestApplyRenewLease(t *testing.T) {
	leaseUntil := transitionNow.Add(10 * time.Minute)
	j := Job{
		ID:         "j1",
		State:      StateRunning,
		Attempt:    1,
		LeaseOwner: "worker-1",
		LeaseUntil: transitionNow.Add(time.Minute),
	}

	got := ApplyRenewLease(j, leaseUntil, transitionNow)
	if !got.LeaseUntil.Equal(leaseUntil) || !got.UpdatedAt.Equal(transitionNow) {
		t.Errorf("renewed job = %+v, want LeaseUntil=%v UpdatedAt=%v", got, leaseUntil, transitionNow)
	}
	if got.State != StateRunning || got.LeaseOwner != "worker-1" || got.Attempt != 1 {
		t.Errorf("renewed job = (%s, owner %q, attempt %d), want state/owner/attempt untouched",
			got.State, got.LeaseOwner, got.Attempt)
	}
}

func TestApplyDead(t *testing.T) {
	j := Job{
		ID:         "j1",
		State:      StateRunning,
		Attempt:    2,
		LeaseOwner: "worker-1",
		LeaseUntil: transitionNow.Add(time.Minute),
	}

	got := ApplyDead(j, "fatal error", transitionNow)
	if got.State != StateDead || got.LastError != "fatal error" || got.LeaseOwner != "" ||
		!got.LeaseUntil.IsZero() || !got.UpdatedAt.Equal(transitionNow) {
		t.Errorf("dead job = %+v, want dead with lastErr and cleared lease", got)
	}
	if got.Attempt != 2 {
		t.Errorf("dead Attempt = %d, want untouched 2", got.Attempt)
	}
}

func TestLessDue(t *testing.T) {
	t0 := transitionNow
	later := t0.Add(time.Minute)

	a := Job{ID: "a", RunAt: t0}
	a2 := Job{ID: "a2", RunAt: t0}
	b := Job{ID: "b", RunAt: later}

	if !LessDue(a, b) || LessDue(b, a) {
		t.Errorf("RunAt ordering wrong: LessDue(a,b)=%v LessDue(b,a)=%v, want true/false", LessDue(a, b), LessDue(b, a))
	}
	if !LessDue(a, a2) || LessDue(a2, a) {
		t.Errorf("ID tie-break wrong: LessDue(a,a2)=%v LessDue(a2,a)=%v, want true/false", LessDue(a, a2), LessDue(a2, a))
	}
}
