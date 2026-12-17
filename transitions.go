package sched

import "time"

// This file is the single home of the job state machine:
// pure functions over Job.  Mutating a Job is the caller's
// decision. Stores keep only persistence.
//
// For Store implementors: these are the shared state transitions backing
// the sched.Store contract. Engine users do not need them.

// CheckOwnership is the ownership guard for every lease-guarded transition.
// It returns ErrNotFound when the job does not exist, and ErrNotClaimed when
// a job that exists is not running under the caller's lease
//
// For Store implementors, not engine users.
func CheckOwnership(j Job, exists bool, owner string) error {
	if !exists {
		return ErrNotFound
	}

	if j.State != StateRunning || j.LeaseOwner != owner {
		return ErrNotClaimed
	}

	return nil
}

// ApplyClaim performs the claim transition. It assumes j.IsClaimable(now)
// already held true — claimability is the caller's judgment. It increments
// Attempt exactly once per run and stamps the lease.
//
// For Store implementors, not engine users.
func ApplyClaim(j Job, owner string, leaseUntil, now time.Time) (Job, bool) {
	if j.Attempt >= j.MaxAttempts {
		j.State = StateDead
		j.LeaseOwner = ""
		j.LeaseUntil = time.Time{}
		j.UpdatedAt = now
		return j, false
	}

	j.Attempt++
	j.State = StateRunning
	j.LeaseOwner = owner
	j.LeaseUntil = leaseUntil
	j.UpdatedAt = now
	return j, true
}

// ApplyComplete performs the completion transition:
// Attempt is left untouched — it records how many runs the job actually had.
//
// For Store implementors, not engine users.
func ApplyComplete(j Job, now time.Time) Job {
	j.State = StateCompleted
	j.LastError = ""
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = now
	return j
}

// ApplyReschedule performs the retry transition:
// Attempt is left untouched — the claim that started the run
// already counted it, so the next claim increments it again.
//
// For Store implementors, not engine users.
func ApplyReschedule(j Job, nextRunAt time.Time, lastErr string, now time.Time) Job {
	j.State = StateRetry
	j.RunAt = nextRunAt
	j.LastError = lastErr
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = now
	return j
}

// ApplyRenewLease extends the lease of a running job:
// State, Attempt, and the owner stay untouched
//
// For Store implementors, not engine users.
func ApplyRenewLease(j Job, leaseUntil, now time.Time) Job {
	j.LeaseUntil = leaseUntil
	j.UpdatedAt = now
	return j
}

// ApplyDead performs the terminal-failure transition:
// Attempt is left untouched — a job that is dead by decision
// may have had fewer than MaxAttempts runs.
//
// For Store implementors, not engine users.
func ApplyDead(j Job, lastErr string, now time.Time) Job {
	j.State = StateDead
	j.LastError = lastErr
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = now
	return j
}

// LessDue is the due-candidate ordering shared by stores' ClaimDue scans:
// earlier RunAt first, ties broken by ID
//
// For Store implementors, not engine users.
func LessDue(a, b Job) bool {
	if !a.RunAt.Equal(b.RunAt) {
		return a.RunAt.Before(b.RunAt)
	}

	return a.ID < b.ID
}
