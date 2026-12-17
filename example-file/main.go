// Command example-file is the file-store variant of example: the same jobs,
// but every state change is written as a JSON file under an explicit
// directory, so closing and reopening the store (a restart) shows the same
// jobs with their final states.
//
// There is no default directory, by design. Usage:
//
//	go run ./example-file <directory>
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ahmaruff/sched"
	"github.com/ahmaruff/sched/store/file"
)

type welcomePayload struct {
	UserID int    `json:"user_id"`
	Email  string `json:"email"`
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: example-file <directory>")
		fmt.Fprintln(os.Stderr, "the directory holds the job files; there is no default, pass one explicitly")
		os.Exit(2)
	}
	dir := os.Args[1]

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Pass 1: run the demo work against a fresh (or pre-existing) directory.
	enqueued := runDemo(ctx, dir)

	// Close and reopen the store at the same directory: the restart.
	// Everything the engine wrote in pass 1 must still be there.
	store2, err := file.New(dir)
	if err != nil {
		log.Fatalf("reopen store: %v", err)
	}
	defer func() {
		if err := store2.Close(); err != nil {
			log.Printf("close reopened store: %v", err)
		}
	}()

	log.Println("--- restart: store closed and reopened at the same directory ---")
	for _, j := range enqueued {
		got, err := store2.Get(ctx, j.ID)
		if err != nil {
			log.Fatalf("get job %s after restart: %v", j.ID, err)
		}
		log.Printf("[AFTER RESTART] job=%s kind=%s state=%s attempt=%d last_error=%q",
			got.ID, got.Kind, got.State, got.Attempt, got.LastError)
	}

	log.Println("example-file finished cleanly")
}

// runDemo enqueues the same jobs as example (immediate + delayed welcome
// email, flaky webhook retry, unhandled kind), runs the engine until they
// settle, and returns the enqueued jobs so the restart pass can look them up.
func runDemo(ctx context.Context, dir string) []sched.Job {
	st, err := file.New(dir)
	if err != nil {
		log.Fatalf("init store: %v", err)
	}
	defer func() {
		if err := st.Close(); err != nil {
			log.Printf("close store: %v", err)
		}
	}()

	eng := sched.NewEngine(st, sched.Config{
		Owner:         "worker-example-file-1",
		TickInterval:  250 * time.Millisecond,
		LeaseDuration: 10 * time.Second,
		BatchSize:     10,
		MaxAttempts:   3,
		RetryBackoff:  500 * time.Millisecond,
	})

	// 1. Handler sukses dengan JSON payload.
	eng.Handle("email.welcome", func(ctx context.Context, job sched.Job) error {
		var p welcomePayload
		if err := json.Unmarshal(job.Payload, &p); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
			log.Printf("[OK] sent welcome email to %s (user_id=%d, job=%s, attempt=%d)",
				p.Email, p.UserID, job.ID, job.Attempt)
			return nil
		}
	})

	// 2. Handler gagal 2x lalu sukses di percobaan ke-3.
	var flakyCount atomic.Int32
	eng.Handle("webhook.sync", func(_ context.Context, job sched.Job) error {
		n := flakyCount.Add(1)
		if n < 3 {
			log.Printf("[RETRY] webhook job=%s attempt=%d failed transiently", job.ID, job.Attempt)
			return errors.New("upstream 503")
		}
		log.Printf("[OK] webhook job=%s succeeded on attempt=%d", job.ID, job.Attempt)
		return nil
	})

	// 3. Job dengan kind tanpa handler -> akan langsung masuk StateDead.
	//    State tiap job tetap hidup di direktori walau engine berhenti.

	rawWelcome, err := json.Marshal(welcomePayload{UserID: 42, Email: "budi@example.com"})
	if err != nil {
		log.Fatalf("marshal payload: %v", err)
	}
	var enqueued []sched.Job

	job, err := eng.Enqueue(ctx, "email.welcome", rawWelcome)
	if err != nil {
		log.Fatalf("enqueue welcome: %v", err)
	}
	enqueued = append(enqueued, job)

	job, err = eng.EnqueueIn(ctx, "email.welcome", rawWelcome, 400*time.Millisecond)
	if err != nil {
		log.Fatalf("enqueue delayed welcome: %v", err)
	}
	enqueued = append(enqueued, job)

	job, err = eng.EnqueueIn(ctx, "webhook.sync", []byte(`{"event":"invoice.paid"}`), 100*time.Millisecond)
	if err != nil {
		log.Fatalf("enqueue webhook: %v", err)
	}
	enqueued = append(enqueued, job)

	job, err = eng.Enqueue(ctx, "unhandled.kind", []byte(`{}`))
	if err != nil {
		log.Fatalf("enqueue unhandled: %v", err)
	}
	enqueued = append(enqueued, job)

	// Jalankan engine di goroutine terpisah lalu tunggu job selesai.
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	errCh := make(chan error, 1)
	go func() {
		errCh <- eng.Run(runCtx)
	}()

	select {
	case <-time.After(3 * time.Second):
		cancelRun()
	case <-ctx.Done():
		cancelRun()
	}

	if runErr := <-errCh; runErr != nil && !errors.Is(runErr, context.Canceled) {
		log.Fatalf("engine exited with error: %v", runErr)
	}

	return enqueued
}
