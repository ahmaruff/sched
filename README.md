# sched

[![CI](https://github.com/ahmaruff/sched/actions/workflows/ci.yml/badge.svg)](https://github.com/ahmaruff/sched/actions/workflows/ci.yml)
[![Go version](https://img.shields.io/badge/go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

A small durable job queue for Go. Jobs survive restarts through a `Store`, are
claimed under leases, retried with backoff until they succeed, and dead-letter
when they exhaust their attempts.

```go
st, err := mem.New()                        // or file.New(dir)
if err != nil { /* ... */ }

eng := sched.NewEngine(st, sched.Config{Owner: "worker-1"})

eng.Handle("email.welcome", func(ctx context.Context, j sched.Job) error {
    // do the work; return an error to retry
    return nil
})

eng.Enqueue(ctx, "email.welcome", payload)              // due now
eng.EnqueueIn(ctx, "email.welcome", payload, time.Hour) // due later

err = eng.Run(ctx) // claims and runs jobs until ctx is done
```

## Install

```sh
go get github.com/ahmaruff/sched@latest
```

Zero external dependencies — UUIDv7 IDs come from the standard library.

**Why sched, and not X?** sched is for the space between "a goroutine and a
channel" and "a full queueing system": you want work to survive a restart, be
retryable, and not silently vanish — without standing up Postgres, Redis, or
a broker. One `Store` interface, two built-in drivers, ~500 lines of core.

## How it works

- **Handlers, not workers.** Register a handler per job kind
  (`eng.Handle(kind, fn)`), enqueue jobs, and run the engine loop with
  `eng.Run(ctx)`. The engine claims due jobs in batches and executes them
  sequentially.
- **Leases.** A claim takes a time-bounded lease. If a worker crashes
  mid-run, the lease expires and another worker re-claims the job —
  delivery is **at-least-once** (a job can run twice if a lease expires
  while its handler is still running).
- **Attempts.** The store counts every claim. A job runs at most
  `MaxAttempts` times, whether its handler fails gracefully or the worker
  crashes; past the cap it is dead-lettered by the store, not retried forever.
- **One clock.** The store is the time authority (`Store.Now`). The engine
  computes run times and retry backoff from the same clock, so arithmetic
  and lease judgments cannot disagree.
- **Fencing.** A worker whose lease expired cannot `Complete`, `Reschedule`,
  or renew — the store rejects it with `sched.ErrNotClaimed`.

## Drivers

| Driver | Import | Persistence |
|---|---|---|
| Memory | `sched/store/mem` → `mem.New()` | None — zero-config, for tests and ephemeral use |
| File | `sched/store/file` → `file.New(dir)` | One JSON file per job, atomic writes (temp + rename + fsync of file and directory) |

The file store's directory is **explicitly required — there is no default**,
by design. Zero-config users should use the memory driver. File-store job IDs
become file names and are restricted to `^[A-Za-z0-9][A-Za-z0-9._-]*$`.
On open, undecodable job files are quarantined as `<name>.corrupt` for
inspection; the store opens with the remaining jobs.

Any `sched.Store` implementation is welcome: the interface is small
(`Enqueue`, `Get`, `ClaimDue`, `Complete`, `Reschedule`, `RenewLease`,
`Dead`, `Close`, `Now`), and package `sched` exports the shared state
transitions (`ApplyClaim`, `ApplyComplete`, `ApplyReschedule`, `ApplyDead`,
`ApplyRenewLease`, `CheckOwnership`, `LessDue`) so implementors get the same
attempt-counting, dead-lettering, and fencing semantics as the built-in
drivers. These helpers are for Store implementors, not engine users.

## Handlers

- A handler that returns an error is rescheduled with linear backoff
  (`RetryBackoff * attempt` — the first retry waits exactly `RetryBackoff`).
- A handler that panics is recovered by the engine and the job is
  dead-lettered immediately with the panic value as the last error.
- Store errors (other than lease fencing) surface from `eng.Run`; handler
  errors do not — they are the retry mechanism.
- There is no concurrent execution yet: one handler at a time, in claim
  order.

## Recurring jobs (experimental)

`sched.Schedule` and `sched.Every` are public but not yet consumed by the
engine. The supported pattern today is **self-rescheduling**: the handler
schedules its own next occurrence.

```go
eng.Handle("heartbeat", func(ctx context.Context, j sched.Job) error {
    now := st.Now()
    next, ok := sched.Every(500 * time.Millisecond).Next(now)
    if !ok {
        return nil // schedule ended; do not re-enqueue
    }
    _, err := eng.EnqueueIn(ctx, "heartbeat", j.Payload, next.Sub(now))
    return err
})
```

A job that dies mid-run is still re-claimed by the store, but nobody
re-enqueues a *new* occurrence — that is the known gap engine-side schedule
support will close. See `example-schedule/` for a full runnable version.

## Examples

| Example | Shows |
|---|---|
| [`example/`](example/) | Golden path with the memory driver: immediate, delayed, retrying, and unhandled jobs |
| [`example-file/`](example-file/) | File driver with an explicit directory argument, plus persistence across a store restart |
| [`example-schedule/`](example-schedule/) | `Schedule.Next` / `Every` — the pure API and the self-rescheduling heartbeat |

```sh
go run ./example
go run ./example-file ./data
go run ./example-schedule
```

## Status

Early stage, pre-1.0; the API is still moving — pin a version. Marked
`EXPERIMENTAL` in the godoc: `Schedule`/`Every` (not yet wired into the
engine).

Known gaps, in rough order of payoff:

- **No lease renewal yet** — a handler that runs longer than its lease will
  be stolen and re-run (`RenewLease` exists in the interface; nothing calls
  it).
- No concurrent handler execution.
- No metrics/observability hooks.

## Requirements

- Go 1.27 or later (`uuid` comes from the standard library).

## License

[MIT](LICENSE) © 2026 Ahmaruff
