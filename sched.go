package sched

import "time"

// Schedule computes the next run time after a given timestamp.
// the bool return indicates whether another run exists
//
// EXPERIMENTAL: not yet consumed by the Engine; will be wired into
// recurring jobs.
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
//
// EXPERIMENTAL: not yet consumed by the Engine; will be wired into
// recurring jobs.
func Every(d time.Duration) Schedule {
	if d <= 0 {
		d = time.Second
	}

	return intervalSchedule{every: d}
}
