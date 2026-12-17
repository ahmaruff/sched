package sched

import "time"

// Schedule computes the next run time after a given timestamp.
// the bool return indicates whether another run exists
//
// See example-schedule for the current usage pattern.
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
// It panics if d <= 0 (like time.Tick).
//
// See example-schedule for the current usage pattern.
func Every(d time.Duration) Schedule {
	if d <= 0 {
		panic("sched: Every: d must satisfy d > 0")
	}

	return intervalSchedule{every: d}
}
