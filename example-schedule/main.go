package main

// This example shows how sched.Schedule (and sched.Every) are used today.
//
// Until the Engine consumes Schedule, recurring = self-rescheduling: a handler
// that re-enqueues its own next occurrence using Schedule.Next against the
// store's clock. This example is the supported way today

import (
	"context"
	"errors"
	"log"
	"sync/atomic"
	"time"

	"github.com/ahmaruff/sched"
	"github.com/ahmaruff/sched/store/mem"
)

func main() {
	demoScheduleAPI()
	demoLivePattern()
}

// demoScheduleAPI shows the pure, deterministic side of the Schedule API:
// Every(d) + Next(after) returning (time, bool) for each future run.
func demoScheduleAPI() {
	log.Println("--- Schedule.Next: pure API (deterministic) ---")

	// Fixed start time so the output is fully deterministic.
	start := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	s := sched.Every(time.Hour)

	const runs = 3
	for i := 0; i < runs; i++ {
		// Next computes the next run time; ok says whether another run
		// exists at all. For Every it is always true, but a terminating
		// Schedule (e.g. one with a fixed number of occurrences — no such
		// type exists yet) would return ok=false and the zero time.
		next, ok := s.Next(start)
		if !ok {
			log.Printf("run %d: schedule ended (no more runs) — this branch is unreachable for Every", i+1)
			break
		}
		log.Printf("run %d: next run at %s (ok=%v)", i+1, next.Format(time.RFC3339), ok)
		start = next
	}

	log.Println()
}

const heartbeatKind = "heartbeat"

// demoLivePattern shows the supported recurring pattern today: the heartbeat
// handler re-enqueues its own next occurrence, computed from the store's
// clock via Every(500ms).Next(store.Now()).
func demoLivePattern() {
	log.Println("--- Self-rescheduling heartbeat (live, ~2s run) ---")

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	st, err := mem.New()
	if err != nil {
		log.Fatalf("init store: %v", err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			log.Printf("close store: %v", err)
		}
	}()

	eng := sched.NewEngine(st, sched.Config{
		Owner:         "schedule-example-1",
		TickInterval:  100 * time.Millisecond,
		LeaseDuration: 10 * time.Second,
		BatchSize:     10,
		MaxAttempts:   3,
		RetryBackoff:  200 * time.Millisecond,
	})

	// Until the Engine consumes Schedule, recurring = self-rescheduling.
	// The handler schedules its own next run: compute next, ok :=
	// sched.Every(500ms).Next(now) against the store's clock, then re-enqueue
	// the SAME kind with the SAME payload and delay = next.Sub(now).
	// A job that dies mid-run still gets re-claimed by the store, but nobody
	// re-enqueues a NEW occurrence
	var beats atomic.Int64
	eng.Handle(heartbeatKind, func(ctx context.Context, job sched.Job) error {
		n := beats.Add(1)

		// The store is the clock; capture it in the closure.
		now := st.Now()
		next, ok := sched.Every(500 * time.Millisecond).Next(now)
		if !ok {
			// Unreachable for Every (it always returns true), but this is
			// the contract: a schedule that has ended does NOT re-enqueue.
			log.Printf("[SCHEDULE END] beat %d: no next run; stopping the recurrence", n)
			return nil
		}

		delay := next.Sub(now)
		if _, err := eng.EnqueueIn(ctx, heartbeatKind, job.Payload, delay); err != nil {
			return err
		}
		log.Printf("[BEAT] job=%s beat=%d next run in %v", job.ID, n, delay)
		return nil
	})

	// One seed job; everything after it is self-rescheduled by the handler.
	if _, err := eng.Enqueue(ctx, heartbeatKind, []byte(`{"source":"example-schedule"}`)); err != nil {
		log.Fatalf("enqueue heartbeat: %v", err)
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- eng.Run(ctx)
	}()

	// Bounded demo: wait for the timeout, then stop.
	<-ctx.Done()
	cancel()

	if runErr := <-errCh; runErr != nil && !errors.Is(runErr, context.Canceled) && !errors.Is(runErr, context.DeadlineExceeded) {
		log.Fatalf("engine exited with error: %v", runErr)
	}

	log.Printf("engine stopped after ~2s; heartbeats ran: %d", beats.Load())
}
