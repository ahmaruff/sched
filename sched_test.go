package sched

import (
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
