package storage

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/justsurfingit/lsm-db/shared"
	"github.com/justsurfingit/lsm-db/wal"
)

// JobRecord is what we persist to the WAL — plain struct, no channel/mutex baggage
type JobRecord struct {
	ID       string
	Payload  string
	Retries  int
	WorkerID string
}

// Store wraps the WAL for job queue persistence
type Store struct {
	wal *wal.Wal
}

// NewStore creates a WAL-backed store at the given directory
func NewStore(dataDir string) (*Store, error) {
	w, err := wal.NewWal(dataDir)
	if err != nil {
		return nil, fmt.Errorf("storage: failed to open WAL at %s: %w", dataDir, err)
	}
	return &Store{wal: w}, nil
}

// WriteJob persists a job to the WAL before it enters the memory queue.
// WAL is written first — if broker crashes after this but before the channel
// send, the job is recovered on restart. Job is never silently lost.
func (s *Store) WriteJob(job JobRecord) error {
	data, err := json.Marshal(job)
	if err != nil {
		return fmt.Errorf("storage: failed to marshal job %s: %w", job.ID, err)
	}
	return s.wal.Append(job.ID, data)
}

// Acknowledge writes a tombstone for the job — marks it as completed on disk.
// On the next startup, tombstoned jobs are skipped during WAL replay.
func (s *Store) Acknowledge(jobID string) error {
	return s.wal.Append(jobID, shared.Tombstone)
}

// Recover replays the WAL and returns all jobs that were never ACKed.
// Call this on broker startup before accepting new connections.
//
// How it works:
//  1. Read all WAL entries (sequential scan)
//  2. Build map[jobID]latestValue — later entries overwrite earlier ones
//  3. Skip entries whose latest value is a tombstone (ACK'd jobs)
//  4. Unmarshal remaining entries into JobRecords
func (s *Store) Recover() ([]JobRecord, error) {
	pairs, err := s.wal.GetAll()
	if err != nil {
		return nil, fmt.Errorf("storage: WAL replay failed: %w", err)
	}

	// Last write wins — if a job was written then tombstoned,
	// the tombstone overwrites the job data in this map
	latest := make(map[string][]byte)
	for _, pair := range pairs {
		latest[pair.Key] = pair.Value
	}

	var jobs []JobRecord
	for _, value := range latest {
		// Skip tombstoned (ACK'd) jobs
		if bytes.Equal(value, shared.Tombstone) {
			continue
		}
		var job JobRecord
		if err := json.Unmarshal(value, &job); err != nil {
			// Corrupted entry — skip rather than crash the broker
			continue
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

// Compact rewrites the WAL with only live (non-ACK'd) jobs.
// Call this after Recover() on startup to keep the WAL lean —
// dead entries (tombstoned jobs) are permanently removed.
func (s *Store) Compact(liveJobs []JobRecord) error {
	if err := s.wal.Clear(); err != nil {
		return fmt.Errorf("storage: WAL clear failed during compaction: %w", err)
	}
	for _, job := range liveJobs {
		if err := s.WriteJob(job); err != nil {
			return fmt.Errorf("storage: failed to rewrite job %s during compaction: %w", job.ID, err)
		}
	}
	return nil
}