package sched

import (
	"strings"
	"testing"
	"time"
)

func TestEvery(t *testing.T) {
	start := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)

	next, ok := Every(time.Hour).Next(start)
	if !ok {
		t.Fatal("expected ok=true for interval schedule")
	}

	want := start.Add(time.Hour)
	if !next.Equal(want) {
		t.Fatalf("got %v, want %v", next, want)
	}
}

func TestEveryNonPositivePanics(t *testing.T) {
	for _, d := range []time.Duration{0, -1} {
		d := d
		func() {
			defer func() {
				r := recover()
				if r == nil {
					t.Fatalf("Every(%v): expected panic, got none", d)
				}
				msg, ok := r.(string)
				if !ok {
					t.Fatalf("Every(%v): panic value is %T, want string", d, r)
				}
				if !strings.Contains(msg, "d > 0") {
					t.Fatalf("Every(%v): panic message %q does not mention the d > 0 constraint", d, msg)
				}
			}()
			Every(d)
		}()
	}
}
