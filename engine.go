package sched

import (
	"context"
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

// Engine drives jobs through a Store. It has no clock of its own: every
// timestamp it computes (RunAt/CreatedAt on EnqueueIn, retry backoff in
// executeJob) is read from the Store's time authority via Store.Now, so
// engine arithmetic and store judgment cannot disagree.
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
		e.executeJob(ctx, job)
	}
	return nil
}

func (e *Engine) executeJob(ctx context.Context, job Job) {
	e.mu.RLock()
	fn, ok := e.handlers[job.Kind]
	e.mu.RUnlock()

	now := e.store.Now()
	nextAttempt := job.Attempt + 1

	if !ok {
		_ = e.store.Dead(ctx, job.ID, e.cfg.Owner, fmt.Sprintf("no handler registered for kind %q", job.Kind))
		return
	}

	if err := fn(ctx, job); err != nil {
		if nextAttempt >= job.MaxAttempts {
			_ = e.store.Dead(ctx, job.ID, e.cfg.Owner, err.Error())
			return
		}
		nextRunAt := now.Add(e.cfg.RetryBackoff * time.Duration(nextAttempt))
		_ = e.store.Reschedule(ctx, job.ID, e.cfg.Owner, nextRunAt, err.Error())
		return
	}

	_ = e.store.Complete(ctx, job.ID, e.cfg.Owner)
}
