package queuemanager

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/AhmedAshraf780/jober/types"
)

var (
	ErrQueueClosed   = errors.New("queue manager is shutting down")
	ErrJobExists     = errors.New("job already exists")
	ErrJobNotFound   = errors.New("job not found")
	ErrUnknownStatus = errors.New("no such status")
	ErrQueueFull     = errors.New("queue is full")
	ErrNoEligibleJob = errors.New("no eligible job")
	ErrLeaseMismatch = errors.New("stale or unknown lease")
	ErrJobRunning    = errors.New("job is running and cannot be deleted")
)

const (
	defaultMaxAttempts = 3
	defaultLeaseTTL    = 30 * time.Second
	defaultQueueCap    = 1000
	defaultBackoff     = 2 * time.Second
	maxBackoff         = 5 * time.Minute
)

type Manager struct {
	mu sync.RWMutex

	jobs  map[string]*types.Entry
	ready map[string][]*types.Entry

	maxAttempts int
	leaseTTL    time.Duration
	queueCap    int
	wake        chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func New(ctx context.Context) *Manager {
	ctx, cancel := context.WithCancel(ctx)
	return &Manager{
		ctx:         ctx,
		cancel:      cancel,
		jobs:        make(map[string]*types.Entry, 100),
		ready:       make(map[string][]*types.Entry, 8),
		wake:        make(chan struct{}, 1),
		maxAttempts: defaultMaxAttempts,
		leaseTTL:    defaultLeaseTTL,
		queueCap:    defaultQueueCap,
	}
}

func (m *Manager) Done() <-chan struct{} {
	return m.ctx.Done()
}

func (m *Manager) Wake() <-chan struct{} {
	return m.wake
}

func (m *Manager) Notify() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *Manager) AddJob(job types.Job) error {
	if job.Status == "" {
		job.Status = types.JobStatusPending
	}

	// if status is not pending so the transition is incorrect
	if job.Status != types.JobStatusPending {
		return ErrUnknownStatus
	}

	if job.Queue == "" {
		job.Queue = "default_queue"
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.ctx.Err() != nil {
		return ErrQueueClosed
	}

	if _, existed := m.jobs[job.Job_Id]; existed {
		return ErrJobExists
	}

	if len(m.ready[job.Queue]) >= m.queueCap {
		return ErrQueueFull
	}

	stored := job
	e := &types.Entry{Job: &stored, Available: time.Now()}
	m.jobs[stored.Job_Id] = e
	m.ready[job.Queue] = append(m.ready[job.Queue], e)

	// wake the dispatcher
	m.Notify()
	return nil
}

func (m *Manager) GetNextEntryForWorker(worker_id string, queues []string, ttl time.Duration) (*types.Job, *types.Lease, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.ctx.Err() != nil {
		return nil, nil, ErrQueueClosed
	}

	if ttl <= 0 {
		ttl = m.leaseTTL
	}

	now := time.Now()

	for _, queue := range queues {
		list := m.ready[queue]
		for i, e := range list {
			if e.Available.After(now) {
				continue
			}

			// remove that entry from ready cause it's will be running
			m.ready[queue] = append(list[:i], list[i+1:]...)

			e.Job.Status = types.JobStatusRunning
			e.Job.Attempts++

			e.Lease = &types.Lease{
				WorkerID:  worker_id,
				ID:        newLeaseID(),
				ExpiresAt: now.Add(ttl),
			}

			jobCopied := *e.Job
			leaseCopied := *e.Lease
			return &jobCopied, &leaseCopied, nil
		}
	}
	return nil, nil, ErrNoEligibleJob
}

// ExpireLeases reclaims jobs whose lease has run out. An expired lease means
// the worker stopped heartbeating (it crashed, disconnected, or stalled), so
// the attempt is over and the job is offered to another worker. Jobs that have
// used up their attempts are moved to dead instead.
//
// Callers pass a single timestamp so a whole sweep is decided against the same
// clock. It returns the number of jobs that were reclaimed.
func (m *Manager) ExpireLeases(now time.Time) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	expired := 0
	for _, e := range m.jobs {
		if e.Job.Status != types.JobStatusRunning || e.Lease == nil {
			continue
		}
		if e.Lease.ExpiresAt.After(now) {
			continue
		}

		// The attempt is over. Dropping the lease fences the old worker: any
		// later Ack/Fail carrying that lease ID is rejected as stale.
		e.Lease = nil
		expired++

		if e.Job.Attempts >= m.maxAttempts {
			e.Job.Status = types.JobStatusDead
			continue
		}

		e.Job.Status = types.JobStatusPending
		e.Available = now
		m.ready[e.Job.Queue] = append(m.ready[e.Job.Queue], e)
	}

	if expired > 0 {
		m.Notify()
	}
	return expired
}

func (m *Manager) NextWake() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now()
	var next time.Time

	consider := func(t time.Time) {
		if t.IsZero() {
			return
		}
		if next.IsZero() || t.Before(next) {
			next = t
		}
	}
	for _, e := range m.jobs {
		// consider the expiration of the current runnning jobs
		if e.Job.Status == types.JobStatusRunning && e.Lease != nil {
			consider(e.Lease.ExpiresAt)
		}
	}

	// Only future availability is worth a timer. Jobs that are ready right now
	// cannot make progress while a timer is pending, so waking for them would
	// just spin the dispatcher.
	for _, list := range m.ready {
		for _, e := range list {
			if e.Available.After(now) {
				consider(e.Available)
			}
		}
	}
	return next
}

func (m *Manager) ReadyQueues(now time.Time) []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	queues := make([]string, 0, len(m.ready))
	for q, list := range m.ready {
		for _, e := range list {
			if !e.Available.After(now) {
				queues = append(queues, q)
				break
			}
		}
	}
	return queues
}

func (m *Manager) Ack(job_id string, lease_id string, ttl time.Duration) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	e, err := m.runningEntryLocked(job_id, lease_id)
	if err != nil {
		return err
	}

	if ttl <= 0 {
		ttl = m.leaseTTL
	}
	e.Lease.ExpiresAt = time.Now().Add(ttl)
	return nil
}

func (m *Manager) Complete(job_id, lease_id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.jobs[job_id]
	if !ok {
		return ErrJobNotFound
	}

	// A duplicate Complete after the job already settled is not an error, and
	// must be checked before the lease guard: the lease is nil by then.
	if e.Job.Status == types.JobStatusCompleted {
		return nil
	}

	if _, err := m.runningEntryLocked(job_id, lease_id); err != nil {
		return err
	}

	e.Lease = nil
	e.Job.Status = types.JobStatusCompleted

	m.Notify()
	return nil
}

func (m *Manager) Fail(job_id, lease_id string, retriable bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	e, err := m.runningEntryLocked(job_id, lease_id)
	if err != nil {
		return err
	}

	// The attempt is over either way. Dropping the lease here is what prevents a
	// late Ack/Fail with the same lease ID from matching and reviving the job.
	e.Lease = nil

	if !retriable || e.Job.Attempts >= m.maxAttempts {
		e.Job.Status = types.JobStatusDead
		return nil
	}

	e.Job.Status = types.JobStatusPending
	e.Available = time.Now().Add(backoff(e.Job.Attempts))
	m.ready[e.Job.Queue] = append(m.ready[e.Job.Queue], e)

	// The retry is scheduled for the future; wake the dispatcher so it can
	// recompute NextWake instead of sleeping on its previous deadline.
	m.Notify()
	return nil
}

// runningEntryLocked returns the entry for jobID only when it is currently
// running under leaseID. It also guards the nil lease that every settled or
// undispatched job has. The caller must hold m.mu.
func (m *Manager) runningEntryLocked(jobID, leaseID string) (*types.Entry, error) {
	e, ok := m.jobs[jobID]
	if !ok {
		return nil, ErrJobNotFound
	}
	if e.Job.Status != types.JobStatusRunning || e.Lease == nil || e.Lease.ID != leaseID {
		return nil, ErrLeaseMismatch
	}
	return e, nil
}

func (m *Manager) GetJobById(jobID string) *types.Job {
	m.mu.RLock()
	defer m.mu.RUnlock()

	e, ok := m.jobs[jobID]
	if !ok {
		return nil
	}
	copied := *e.Job
	return &copied
}

func (m *Manager) GetAllJobs() []*types.Job {
	m.mu.RLock()
	defer m.mu.RUnlock()

	jobs := make([]*types.Job, 0, len(m.jobs))
	for _, e := range m.jobs {
		copied := *e.Job
		jobs = append(jobs, &copied)
	}
	return jobs
}

func (m *Manager) GetJobsByStatus(status types.JobStatus) []*types.Job {
	m.mu.RLock()
	defer m.mu.RUnlock()

	jobs := make([]*types.Job, 0)
	for _, e := range m.jobs {
		if e.Job.Status != status {
			continue
		}
		copied := *e.Job
		jobs = append(jobs, &copied)
	}
	return jobs
}

func (m *Manager) DeleteJobById(job_id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	e, ok := m.jobs[job_id]
	if !ok {
		return ErrJobNotFound
	}

	// if it's running
	if e.Job.Status == types.JobStatusRunning {
		return ErrJobRunning
	}

	delete(m.jobs, job_id)
	return nil
}

func (m *Manager) GetAllJobsByQueue(queue string) []types.Job {
	m.mu.Lock()
	defer m.mu.Unlock()

	jobs := make([]types.Job, 0)
	for _, e := range m.jobs {
		if e.Job.Queue == queue && e.Job.Status != types.JobStatusCompleted {
			jobs = append(jobs, *e.Job)
		}
	}
	return jobs
}

func (m *Manager) Shutdown(ctx context.Context) error {
	m.cancel()

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newLeaseID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("queuemanager: cannot generate lease id: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}

func (m *Manager) MarkHeartBeat(worker_id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
}

// backoff returns how long a job should wait before its next attempt.
// Attempt 1 waits defaultBackoff, attempt 2 waits 2x, and so on, capped at
// maxBackoff. The attempt counter is 1-based (GetNextEntryForWorker increments
// it before the job is dispatched), so backoff(1) is a single base delay.
func backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}

	d := defaultBackoff
	for i := 1; i < attempt; i++ {
		if d >= maxBackoff/2 {
			return maxBackoff
		}
		d *= 2
	}

	if d > maxBackoff {
		return maxBackoff
	}
	return d
}
