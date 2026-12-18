package main

// This example shows engine-side recurring jobs: eng.Schedule registers a
// recurring kind and the engine seeds one ordinary job occurrence per grid
// point (anchored at registration). Occurrences retry and dead-letter like
// any other job; the schedule itself is just Every(d) — or any custom
// Schedule whose Next computes the next run time.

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
	demoLiveRecurring()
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
		// Schedule would return ok=false and the engine would stop
		// seeding it.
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

// demoLiveRecurring shows the engine-side pattern: register a handler and a
// schedule, run the engine, and each interval the engine enqueues one
// occurrence as an ordinary job — no self-rescheduling inside the handler.
func demoLiveRecurring() {
	log.Println("--- eng.Schedule heartbeat (live, ~2s run) ---")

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

	var beats atomic.Int64
	eng.Handle(heartbeatKind, func(ctx context.Context, job sched.Job) error {
		n := beats.Add(1)
		log.Printf("[BEAT] job=%s beat=%d (due %s)", job.ID, n, job.RunAt.Format("15:04:05.000"))
		return nil
	})

	// The engine owns the recurrence: one registration, no re-enqueue in
	// the handler. Occurrences fire on the grid t0+500ms, t0+1s, ...
	eng.Schedule(heartbeatKind, []byte(`{"source":"example-schedule"}`), sched.Every(500*time.Millisecond))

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
