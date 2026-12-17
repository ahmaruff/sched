package main

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ahmaruff/sched"
	"github.com/ahmaruff/sched/store/mem"
)

type welcomePayload struct {
	UserID int    `json:"user_id"`
	Email  string `json:"email"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	memStore, err := mem.New()
	if err != nil {
		log.Fatalf("init store: %v", err)
	}
	defer func() {
		if err := memStore.Close(); err != nil {
			log.Printf("close store: %v", err)
		}
	}()

	eng := sched.NewEngine(memStore, sched.Config{
		Owner:         "worker-example-1",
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

	// Enqueue job yang langsung jalan (Enqueue) dan yang di-delay (EnqueueIn).
	rawWelcome, err := json.Marshal(welcomePayload{UserID: 42, Email: "budi@example.com"})
	if err != nil {
		log.Fatalf("marshal payload: %v", err)
	}
	if _, err := eng.Enqueue(ctx, "email.welcome", rawWelcome); err != nil {
		log.Fatalf("enqueue welcome: %v", err)
	}
	if _, err := eng.EnqueueIn(ctx, "email.welcome", rawWelcome, 400*time.Millisecond); err != nil {
		log.Fatalf("enqueue delayed welcome: %v", err)
	}
	if _, err := eng.EnqueueIn(ctx, "webhook.sync", []byte(`{"event":"invoice.paid"}`), 100*time.Millisecond); err != nil {
		log.Fatalf("enqueue webhook: %v", err)
	}
	// Job dengan kind tanpa handler -> akan langsung masuk StateDead.
	if _, err := eng.Enqueue(ctx, "unhandled.kind", []byte(`{}`)); err != nil {
		log.Fatalf("enqueue unhandled: %v", err)
	}

	// Jalankan engine di goroutine terpisah lalu tunggu sebentar atau Ctrl+C.
	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	errCh := make(chan error, 1)
	go func() {
		errCh <- eng.Run(runCtx)
	}()

	// Beri waktu job instant, delayed, dan retry selesai, lalu matikan bersih.
	select {
	case <-time.After(3 * time.Second):
		cancelRun()
	case <-ctx.Done():
		cancelRun()
	}

	if runErr := <-errCh; runErr != nil && !errors.Is(runErr, context.Canceled) {
		log.Fatalf("engine exited with error: %v", runErr)
	}

	log.Println("example finished cleanly")
}
