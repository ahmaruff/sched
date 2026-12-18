package sched

import (
	"context"
	"errors"
	"fmt"
	"strings"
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
	store     Store
	cfg       Config
	mu        sync.RWMutex
	handlers  map[string]Handler
	schedules map[string]scheduleEntry
}

// scheduleEntry is one registered recurring kind. anchor is the store clock
// at registration: grid point n is the anchor advanced n times by the
// Schedule. cursor is the last grid point this process seeded (zero until
// the first seed) so each tick advances from there instead of replaying the
// whole grid since the anchor.
type scheduleEntry struct {
	sched   Schedule
	payload []byte
	anchor  time.Time
	cursor  time.Time
}

func NewEngine(s Store, cfg Config) *Engine {
	return &Engine{
		store:     s,
		cfg:       cfg.withDefaults(),
		handlers:  make(map[string]Handler),
		schedules: make(map[string]scheduleEntry),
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

// Schedule registers a recurring kind: once the engine is running, it
// enqueues one occurrence of kind per schedule step, as an ordinary job.
// Occurrences carry payload, are due at the schedule's grid points (anchor
// plus the schedule's steps from the store's clock), and succeed, retry, or
// dead-letter independently — a dead occurrence does not stop the chain.
// An occurrence is enqueued only once its grid point has arrived, at most
// one per tick: ticks that outrun the grid never stack future occurrences.
//
// The occurrence ID is deterministic per grid point, so seeding is
// idempotent: a restart or a duplicate registration re-seeds the same ID and
// the store's duplicate rejection skips it. Missed grid points (engine not
// running) are skipped, not replayed.
//
// Like Handle, the schedule spec lives in memory: after a restart the
// process re-registers, and the grid re-anchors at that moment. Cancel
// stops the seeding; see Cancel.
//
// Panics on an empty kind or a nil Schedule.
func (e *Engine) Schedule(kind string, payload []byte, s Schedule) {
	if kind == "" {
		panic("sched: schedule kind must not be empty")
	}

	if s == nil {
		panic("sched: schedule must not be nil")
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	e.schedules[kind] = scheduleEntry{
		sched:   s,
		payload: payload,
		anchor:  e.store.Now(),
	}
}

// Cancel drops the registration for kind: nothing further is seeded. An
// occurrence already enqueued stays in the store and still runs once —
// there is no Store.Delete. Cancelling an unregistered kind is a no-op.
func (e *Engine) Cancel(kind string) {
	e.mu.Lock()
	defer e.mu.Unlock()

	delete(e.schedules, kind)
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
	if err := e.seedSchedules(ctx); err != nil {
		return err
	}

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

// seedSchedules enqueues, per registered schedule, the occurrence for the
// schedule's most recent grid point that has arrived (not after the store's
// now), at most one per tick. A grid point in the future is never enqueued:
// ticks that outrun the grid must not stack occurrences ahead of time (the
// cursor would outpace wall time and the store would grow unboundedly).
// The occurrence ID is deterministic (occurrenceID), so a seed that already
// happened — in this process or a previous one — collides with the stored
// job and is skipped (ErrConflict).
func (e *Engine) seedSchedules(ctx context.Context) error {
	e.mu.RLock()
	type pending struct {
		kind string
		ent  scheduleEntry
	}
	entries := make([]pending, 0, len(e.schedules))
	for kind, ent := range e.schedules {
		entries = append(entries, pending{kind: kind, ent: ent})
	}
	e.mu.RUnlock()

	now := e.store.Now()

	for _, p := range entries {
		from := p.ent.cursor
		if from.IsZero() {
			from = p.ent.anchor
		}

		next, ok := nextGridPoint(p.ent.sched, from, now)
		if !ok {
			continue // schedule ended or stopped advancing
		}

		job := Job{
			ID:          occurrenceID(p.kind, next),
			Kind:        p.kind,
			Payload:     p.ent.payload,
			RunAt:       next,
			State:       StatePending,
			MaxAttempts: e.cfg.MaxAttempts,
			CreatedAt:   now,
			UpdatedAt:   now,
		}

		if err := e.store.Enqueue(ctx, job); err != nil && !errors.Is(err, ErrConflict) {
			return err
		}

		e.mu.Lock()
		// Only advance the cursor of the registration we read: a
		// concurrent Cancel or re-Schedule owns the fresh entry.
		if ent, ok := e.schedules[p.kind]; ok && ent.anchor.Equal(p.ent.anchor) {
			ent.cursor = next
			e.schedules[p.kind] = ent
		}
		e.mu.Unlock()
	}

	return nil
}

// nextGridPoint advances s from from to the most recent grid point that
// has arrived (not after now) and is strictly after from. ok=false means no
// grid point has arrived since from — nothing to seed this tick — or that
// the schedule ended or stopped advancing (a Schedule whose Next does not
// move forward would otherwise spin forever).
func nextGridPoint(s Schedule, from, now time.Time) (time.Time, bool) {
	due, ok := s.Next(from)
	var arrived time.Time
	found := false

	for ok && !due.After(now) {
		if !due.After(from) {
			return time.Time{}, false
		}
		arrived, found, from = due, true, due
		due, ok = s.Next(from)
	}

	return arrived, found
}

// occurrenceID is the deterministic job ID of kind's occurrence at grid time
// t: two seeds for the same grid point produce the same ID, so the store's
// duplicate-ID rejection makes seeding idempotent. Kind characters outside
// the file-store ID charset ([A-Za-z0-9._-]) become '_'; kinds differing
// only in replaced characters can collide (documented edge).
func occurrenceID(kind string, at time.Time) string {
	var b strings.Builder
	for _, r := range kind {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9',
			r == '.', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}

	return fmt.Sprintf("sched-%s-%d", b.String(), at.UnixNano())
}
