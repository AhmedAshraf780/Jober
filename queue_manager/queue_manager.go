package queuemanager

import (
	"context"
	"errors"
	"sync"

	"github.com/AhmedAshraf780/jober/types"
)

var (
	ErrQueueClosed   = errors.New("queue manager is shutting down")
	ErrJobExists     = errors.New("job already exists")
	ErrJobNotFound   = errors.New("job not found")
	ErrUnknownStatus = errors.New("no such status")
)

type Manager struct {
	mu   sync.RWMutex
	jobs map[string]*types.Job

	pending   chan types.Job
	running   chan types.Job
	completed chan types.Job
	retried   chan types.Job
	dead      chan types.Job

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func New(ctx context.Context) *Manager {
	ctx, cancel := context.WithCancel(ctx)
	return &Manager{
		ctx:       ctx,
		cancel:    cancel,
		jobs:      make(map[string]*types.Job, 100),
		pending:   make(chan types.Job, 10),
		running:   make(chan types.Job, 10),
		completed: make(chan types.Job, 10),
		retried:   make(chan types.Job, 5),
		dead:      make(chan types.Job, 5),
	}
}

func (m *Manager) AddJob(job types.Job) error {
	queue, err := m.queueFor(job.Status)
	if err != nil {
		return err
	}

	m.mu.Lock()
	if _, exists := m.jobs[job.Job_Id]; exists {
		m.mu.Unlock()
		return ErrJobExists
	}
	stored := job
	m.jobs[job.Job_Id] = &stored
	m.mu.Unlock()

	select {
	case <-m.ctx.Done():
		m.mu.Lock()
		delete(m.jobs, job.Job_Id)
		m.mu.Unlock()
		return ErrQueueClosed
	case queue <- stored:
		return nil
	}
}

func (m *Manager) queueFor(status types.JobStatus) (chan types.Job, error) {
	switch status {
	case types.JobStatusPending:
		return m.pending, nil
	case types.JobStatusRunning:
		return m.running, nil
	case types.JobStatusCompleted:
		return m.completed, nil
	case types.JobStatusFailed:
		return m.dead, nil
	default:
		return nil, ErrUnknownStatus
	}
}

func (m *Manager) GetJobById(jobID string) *types.Job {
	m.mu.RLock()
	defer m.mu.RUnlock()

	job, ok := m.jobs[jobID]
	if !ok {
		return nil
	}
	copied := *job
	return &copied
}

func (m *Manager) GetAllJobs() []*types.Job {
	m.mu.RLock()
	defer m.mu.RUnlock()

	jobs := make([]*types.Job, 0, len(m.jobs))
	for _, job := range m.jobs {
		copied := *job
		jobs = append(jobs, &copied)
	}
	return jobs
}

func (m *Manager) GetJobsByStatus(status types.JobStatus) []*types.Job {
	if _, err := m.queueFor(status); err != nil {
		return nil
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	jobs := make([]*types.Job, 0)
	for _, job := range m.jobs {
		if job.Status != status {
			continue
		}
		copied := *job
		jobs = append(jobs, &copied)
	}
	return jobs
}

func (m *Manager) DeleteJobById(job_id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	_, ok := m.jobs[job_id]
	if !ok {
		return ErrJobNotFound
	}
	delete(m.jobs, job_id)
	return nil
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
