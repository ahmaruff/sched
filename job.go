package sched

import (
	"errors"
	"time"
	"uuid"
)

var (
	ErrNotFound   = errors.New("sched: job not found")
	ErrNotClaimed = errors.New("sched: job not claimed or lease expired")
	ErrConflict   = errors.New("sched: job already exists")
	ErrInvalidJob = errors.New("sched: invalid job")
)

type State string

const (
	StatePending   State = "pending"
	StateRunning   State = "running"
	StateCompleted State = "completed"
	StateRetry     State = "retry"
	StateDead      State = "dead"
)

type Job struct {
	ID          string
	Kind        string
	Payload     []byte
	RunAt       time.Time
	State       State
	Attempt     int
	MaxAttempts int
	LeaseOwner  string
	LeaseUntil  time.Time
	LastError   string
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

func NewJobID() string {
	id := uuid.NewV7()
	return id.String()
}

func (j *Job) IsClaimable(now time.Time) bool {
	if j == nil {
		return false
	}

	switch j.State {
	case StatePending, StateRetry:
		return !j.RunAt.After(now)
	case StateRunning:
		return !j.LeaseUntil.IsZero() && !j.LeaseUntil.After(now)
	default:
		return false
	}
}
