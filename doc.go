// Package sched is a small durable job queue: jobs survive restarts through
// a Store, are claimed under leases, and are retried until they complete or
// dead-letter.
//
// The golden path, using the in-memory driver (nothing persists):
//
//	st, _ := mem.New()                       // or file.New(dir)
//	eng := sched.NewEngine(st, sched.Config{Owner: "worker-1"})
//	eng.Handle("email.welcome", func(ctx context.Context, j sched.Job) error { ... })
//	eng.Enqueue(ctx, "email.welcome", payload)        // due now
//	eng.EnqueueIn(ctx, "email.welcome", payload, time.Hour) // due later
//	eng.Schedule("heartbeat", payload, sched.Every(time.Hour)) // recurring
//	_ = eng.Run(ctx)                         // claims and runs until ctx is done
//
// Drivers satisfy sched.Store; see sched/store/mem and sched/store/file.
package sched
