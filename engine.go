package sched

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

type Handler func(ctx context.Context, job Job) error

type Config struct {
	Owner         string
	TickInterval  time.Duration
	LeaseDuration time.Duration
	BatchSize     int
	MaxAttempts   int
	RetryBackoff  time.Duration
}

func (c *Config) withDefaults() Config {
	cfg := *c

	if cfg.Owner == "" {
		cfg.Owner = "engine-1"
	}

	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 200 * time.Millisecond
	}

	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 30 * time.Second
	}

	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 10
	}

	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}

	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = 5 * time.Second
	}

	return cfg
}

type Engine struct {
	store    Store
	cfg      Config
	mu       sync.RWMutex
	handlers map[string]Handler
}

func NewEngine(s Store, cfg Config) *Engine {
	return &Engine{
		store:    s,
		cfg:      cfg.withDefaults(),
		handlers: make(map[string]Handler),
	}
}

func (e *Engine) Handle(kind string, fn Handler) {
	if kind == "" {
		panic("sched: handler kind must not be empty")
	}

	if fn == nil {
		panic("sched: handler function must not be nil")
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	e.handlers[kind] = fn
}

// Enqueue creates a job that is due immediately; use EnqueueIn for delayed jobs.
func (e *Engine) Enqueue(ctx context.Context, kind string, payload []byte) (Job, error) {
	return e.EnqueueIn(ctx, kind, payload, 0)
}

func (e *Engine) EnqueueIn(
	ctx context.Context,
	kind string,
	payload []byte,
	delay time.Duration,
) (Job, error) {
	now := e.store.Now()

	id := NewJobID()

	j := Job{
		ID:          id,
		Kind:        kind,
		Payload:     payload,
		RunAt:       now.Add(delay),
		State:       StatePending,
		Attempt:     0,
		MaxAttempts: e.cfg.MaxAttempts,
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	if err := e.store.Enqueue(ctx, j); err != nil {
		return Job{}, err
	}

	return j, nil
}

func (e *Engine) Run(ctx context.Context) error {
	ticker := time.NewTicker(e.cfg.TickInterval)
	defer ticker.Stop()

	if err := e.tick(ctx); err != nil && ctx.Err() == nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := e.tick(ctx); err != nil && ctx.Err() == nil {
				return err
			}
		}
	}
}

func (e *Engine) tick(ctx context.Context) error {
	jobs, err := e.store.ClaimDue(ctx, e.cfg.Owner, e.cfg.LeaseDuration, e.cfg.BatchSize)
	if err != nil {
		return err
	}

	for _, job := range jobs {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if err := e.executeJob(ctx, job); err != nil {
			return err
		}
	}
	return nil
}

func (e *Engine) executeJob(ctx context.Context, job Job) error {
	e.mu.RLock()
	fn, ok := e.handlers[job.Kind]
	e.mu.RUnlock()

	now := e.store.Now()

	if !ok {
		lastErr := fmt.Sprintf("no handler registered for kind %q", job.Kind)
		return storeOutcome(e.store.Dead(ctx, job.ID, e.cfg.Owner, lastErr))
	}

	err, panicked := e.runHandler(ctx, fn, job)

	// A recovered panic is a bug in the handler, not a transient failure:
	// retrying the same crashing code cannot help, so dead-letter at once.
	if panicked {
		return storeOutcome(e.store.Dead(ctx, job.ID, e.cfg.Owner, err.Error()))
	}

	if err != nil {
		// The store counted the current run in job.Attempt, so the job
		// has had exactly MaxAttempts runs once Attempt reaches it.
		if job.Attempt >= job.MaxAttempts {
			return storeOutcome(e.store.Dead(ctx, job.ID, e.cfg.Owner, err.Error()))
		}

		nextRunAt := now.Add(e.cfg.RetryBackoff * time.Duration(job.Attempt))
		return storeOutcome(e.store.Reschedule(ctx, job.ID, e.cfg.Owner, nextRunAt, err.Error()))
	}

	return storeOutcome(e.store.Complete(ctx, job.ID, e.cfg.Owner))
}

// runHandler invokes fn, converting a handler panic into an error instead of
// letting it unwind through tick into Run's caller.
func (e *Engine) runHandler(ctx context.Context, fn Handler, job Job) (err error, panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
			panicked = true
		}
	}()

	return fn(ctx, job), false
}

// storeOutcome filters fencing errors. ErrNotClaimed means the lease expired
// mid-run and another worker took the job over; with at-least-once delivery
// that is expected and deliberately ignored. Any other store error is real
// and must reach the caller.
func storeOutcome(err error) error {
	if errors.Is(err, ErrNotClaimed) {
		return nil
	}
	return err
}
