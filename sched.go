package sched

import "time"

// Schedule computes the next run time after a given timestamp.
// The bool return indicates whether another run exists — a terminating
// schedule returns false and the engine stops seeding it.
//
// Engine.Schedule advances a registered Schedule from its anchor to seed
// recurring occurrences; see example-schedule for a runnable demo.
type Schedule interface {
	Next(after time.Time) (time.Time, bool)
}

type intervalSchedule struct {
	every time.Duration
}

func (s intervalSchedule) Next(after time.Time) (time.Time, bool) {
	return after.Add(s.every), true
}

// Every returns a Schedule that runs at fixed intervals of d.
// Register it with Engine.Schedule to run a kind on that interval.
// It panics if d <= 0 (like time.Tick).
func Every(d time.Duration) Schedule {
	if d <= 0 {
		panic("sched: Every: d must satisfy d > 0")
	}

	return intervalSchedule{every: d}
}
