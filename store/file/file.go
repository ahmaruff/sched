// Package file provides a file-backed sched.Store that persists one JSON
// document per job in a single directory.
//
// Job IDs become file names (<id>.json),
//
// At open, files that cannot be decoded or that lack an ID are quarantined by
// renaming them to <name>.corrupt in the same directory for inspection;
package file

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/ahmaruff/sched"
)

const tempFilePattern = ".tmp-*"

// validIDRe is the ID whitelist for the file store. IDs become file names, so
// anything outside this charset could escape the store directory via
// filepath.Join (path traversal). "." and ".." are excluded automatically:
// neither starts with an alphanumeric character.
var validIDRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func cloneJob(j sched.Job) sched.Job {
	if j.Payload != nil {
		cp := make([]byte, len(j.Payload))
		copy(cp, j.Payload)
		j.Payload = cp
	}
	return j
}

type Store struct {
	mu      sync.RWMutex
	dir     string
	dirFile *os.File
	now     func() time.Time
	jobs    map[string]sched.Job
	closed  bool
}

var _ sched.Store = (*Store)(nil)

func New(dir string) (*Store, error) {
	return NewWithClock(dir, time.Now)
}

func NewWithClock(dir string, now func() time.Time) (*Store, error) {
	if strings.TrimSpace(dir) == "" {
		return nil, fmt.Errorf("file store: directory must not be empty")
	}
	if now == nil {
		now = time.Now
	}

	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("file store: resolve path: %w", err)
	}

	if err := os.MkdirAll(absDir, 0o755); err != nil {
		return nil, fmt.Errorf("file store: mkdir: %w", err)
	}

	// Keep the directory open for the store's lifetime: writeJobAtomic must
	// fsync it after every rename (see the comment there).
	dirFile, err := os.Open(absDir)
	if err != nil {
		return nil, fmt.Errorf("file store: open dir: %w", err)
	}

	s := &Store{
		dir:     absDir,
		dirFile: dirFile,
		now:     now,
		jobs:    make(map[string]sched.Job),
	}

	if err := s.loadExisting(); err != nil {
		_ = dirFile.Close()
		return nil, err
	}

	return s, nil
}

func (s *Store) loadExisting() error {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return fmt.Errorf("file store: read dir: %w", err)
	}

	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			continue
		}

		// Clean up orphan temp files from a prior crash.
		if strings.HasPrefix(name, ".tmp-") {
			_ = os.Remove(filepath.Join(s.dir, name))
			continue
		}

		if !strings.HasSuffix(name, ".json") {
			continue
		}

		fullPath := filepath.Join(s.dir, name)
		data, err := os.ReadFile(fullPath)
		if err != nil {
			return fmt.Errorf("file store: read %s: %w", name, err)
		}

		var job sched.Job
		if err := json.Unmarshal(data, &job); err != nil || job.ID == "" {
			// Quarantine instead of failing the open: one corrupt file must
			// not take the whole store down. The file is kept on disk as
			// <name>.corrupt for inspection. The suffix keeps it outside the
			// *.json scan, so later opens skip it by construction — no
			// re-quarantine — and no job ID can ever produce a .corrupt
			// name (jobPath always appends .json).
			quarantined := filepath.Join(s.dir, name+".corrupt")
			if err := os.Rename(fullPath, quarantined); err != nil {
				return fmt.Errorf("file store: quarantine %s: %w", name, err)
			}
			continue
		}

		s.jobs[job.ID] = cloneJob(job)
	}

	return nil
}

func (s *Store) jobPath(id string) string {
	return filepath.Join(s.dir, id+".json")
}

// writeJobAtomic serializes and atomically persists a job to disk.
// Caller must hold s.mu.Lock().
func (s *Store) writeJobAtomic(job sched.Job) error {
	data, err := json.MarshalIndent(job, "", "  ")
	if err != nil {
		return fmt.Errorf("file store: marshal job %s: %w", job.ID, err)
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(s.dir, tempFilePattern)
	if err != nil {
		return fmt.Errorf("file store: create temp file: %w", err)
	}
	tmpName := tmp.Name()

	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}

	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("file store: write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("file store: sync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("file store: close temp file: %w", err)
	}

	target := s.jobPath(job.ID)
	if err := os.Rename(tmpName, target); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("file store: rename temp file: %w", err)
	}

	// fsync the containing directory so the rename itself is durable
	if err := s.dirFile.Sync(); err != nil {
		return fmt.Errorf("file store: sync directory: %w", err)
	}

	return nil
}

func (s *Store) Now() time.Time {
	return s.now()
}

func (s *Store) Enqueue(ctx context.Context, job sched.Job) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return fmt.Errorf("file store: closed")
	}

	if job.ID == "" || job.Kind == "" || job.MaxAttempts < 1 {
		return sched.ErrInvalidJob
	}
	// IDs become file names; anything outside the whitelist could traverse
	// out of the store directory
	if !validIDRe.MatchString(job.ID) {
		return sched.ErrInvalidJob
	}
	if job.Attempt > job.MaxAttempts {
		return sched.ErrInvalidJob
	}
	if _, exists := s.jobs[job.ID]; exists {
		return sched.ErrConflict
	}

	j := cloneJob(job)
	if j.State == "" {
		j.State = sched.StatePending
	}

	if err := s.writeJobAtomic(j); err != nil {
		return err
	}

	s.jobs[j.ID] = j
	return nil
}

func (s *Store) Get(ctx context.Context, id string) (sched.Job, error) {
	if err := ctx.Err(); err != nil {
		return sched.Job{}, err
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return sched.Job{}, fmt.Errorf("file store: closed")
	}

	j, ok := s.jobs[id]
	if !ok {
		return sched.Job{}, sched.ErrNotFound
	}

	return cloneJob(j), nil
}

// ClaimDue claims up to limit claimable jobs for owner, granting each a lease
// of the given duration. Jobs whose attempt budget is exhausted are
// dead-lettered instead of being returned.
//
// On a write error mid-batch, jobs earlier in the batch are already persisted
// as claimed (StateRunning with the lease taken) and will re-run after lease
// expiry (at-least-once); a returned error means the batch result is
// unreliable.
func (s *Store) ClaimDue(
	ctx context.Context,
	owner string,
	lease time.Duration,
	limit int,
) ([]sched.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, fmt.Errorf("file store: closed")
	}
	if limit <= 0 {
		return nil, nil
	}

	now := s.now()
	leaseUntil := now.Add(lease)

	var candidates []sched.Job
	for _, j := range s.jobs {
		if j.IsClaimable(now) {
			candidates = append(candidates, j)
		}
	}

	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].RunAt.Equal(candidates[j].RunAt) {
			return candidates[i].RunAt.Before(candidates[j].RunAt)
		}
		return candidates[i].ID < candidates[j].ID
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	claimed := make([]sched.Job, 0, len(candidates))
	for _, c := range candidates {
		j := s.jobs[c.ID]

		if j.Attempt >= j.MaxAttempts {
			prev := cloneJob(j)
			j.State = sched.StateDead
			j.LeaseOwner = ""
			j.LeaseUntil = time.Time{}
			j.UpdatedAt = now
			if err := s.writeJobAtomic(j); err != nil {
				s.jobs[j.ID] = prev
				return nil, err
			}
			s.jobs[j.ID] = j
			continue
		}

		prev := cloneJob(j)
		j.Attempt++
		j.State = sched.StateRunning
		j.LeaseOwner = owner
		j.LeaseUntil = leaseUntil
		j.UpdatedAt = now

		if err := s.writeJobAtomic(j); err != nil {
			s.jobs[j.ID] = prev
			return nil, err
		}

		s.jobs[j.ID] = j
		claimed = append(claimed, cloneJob(j))
	}

	return claimed, nil
}

func (s *Store) Complete(ctx context.Context, id string, owner string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return fmt.Errorf("file store: closed")
	}

	j, ok := s.jobs[id]
	if !ok {
		return sched.ErrNotFound
	}
	if j.State != sched.StateRunning || j.LeaseOwner != owner {
		return sched.ErrNotClaimed
	}

	prev := cloneJob(j)
	j.State = sched.StateCompleted
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = s.now()

	if err := s.writeJobAtomic(j); err != nil {
		s.jobs[id] = prev
		return err
	}

	s.jobs[id] = j
	return nil
}

func (s *Store) Reschedule(
	ctx context.Context,
	id string,
	owner string,
	nextRunAt time.Time,
	lastErr string,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return fmt.Errorf("file store: closed")
	}

	j, ok := s.jobs[id]
	if !ok {
		return sched.ErrNotFound
	}
	if j.State != sched.StateRunning || j.LeaseOwner != owner {
		return sched.ErrNotClaimed
	}

	prev := cloneJob(j)
	j.State = sched.StateRetry
	j.RunAt = nextRunAt
	j.LastError = lastErr
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = s.now()

	if err := s.writeJobAtomic(j); err != nil {
		s.jobs[id] = prev
		return err
	}

	s.jobs[id] = j
	return nil
}

func (s *Store) RenewLease(
	ctx context.Context,
	id string,
	owner string,
	leaseUntil time.Time,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return fmt.Errorf("file store: closed")
	}

	j, ok := s.jobs[id]
	if !ok {
		return sched.ErrNotFound
	}
	if j.State != sched.StateRunning || j.LeaseOwner != owner {
		return sched.ErrNotClaimed
	}

	prev := cloneJob(j)
	j.LeaseUntil = leaseUntil
	j.UpdatedAt = s.now()

	if err := s.writeJobAtomic(j); err != nil {
		s.jobs[id] = prev
		return err
	}

	s.jobs[id] = j
	return nil
}

func (s *Store) Dead(ctx context.Context, id string, owner string, lastErr string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return fmt.Errorf("file store: closed")
	}

	j, ok := s.jobs[id]
	if !ok {
		return sched.ErrNotFound
	}
	if j.State != sched.StateRunning || j.LeaseOwner != owner {
		return sched.ErrNotClaimed
	}

	prev := cloneJob(j)
	j.State = sched.StateDead
	j.LastError = lastErr
	j.LeaseOwner = ""
	j.LeaseUntil = time.Time{}
	j.UpdatedAt = s.now()

	if err := s.writeJobAtomic(j); err != nil {
		s.jobs[id] = prev
		return err
	}

	s.jobs[id] = j
	return nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.dirFile != nil {
		err := s.dirFile.Close()
		s.dirFile = nil
		if err != nil {
			return fmt.Errorf("file store: close dir: %w", err)
		}
	}
	return nil
}
