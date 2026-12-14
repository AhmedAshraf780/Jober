package workermanager

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/AhmedAshraf780/jober/types"
)

var (
	ErrWorkerExists   = errors.New("worker is already registered")
	ErrWorkerNotFound = errors.New("worker not found")
	ErrNoWorker       = errors.New("no worker with a free slot")
)

type Manager struct {
	mu       sync.RWMutex
	workers  map[string]*types.Worker
	inFlight map[string]int
	wake     chan struct{}

	ctx    context.Context
	cancel context.CancelFunc
}

func New(ctx context.Context) *Manager {
	ctx, cancel := context.WithCancel(ctx)
	return &Manager{
		ctx:      ctx,
		mu:       sync.RWMutex{},
		cancel:   cancel,
		workers:  make(map[string]*types.Worker, 8),
		inFlight: make(map[string]int, 8),
		wake:     make(chan struct{}, 1),
	}
}

// Wake is signalled whenever capacity may have become available: a worker
// registered, a slot was released, or a worker was removed. The dispatcher
// selects on it so a job that could not be dispatched earlier is retried.
func (m *Manager) Wake() <-chan struct{} {
	return m.wake
}

// Notify is non-blocking: a pending wake already covers any new capacity.
func (m *Manager) Notify() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *Manager) AddWorker(w *types.Worker) error {
	if w == nil || w.Worker_Id == "" {
		return ErrWorkerNotFound
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.workers[w.Worker_Id]; ok {
		return ErrWorkerExists
	}
	if w.Concurrency <= 0 {
		w.Concurrency = 1
	}
	if w.Status == "" {
		w.Status = types.WorkerStatusActive
	}

	m.workers[w.Worker_Id] = w
	m.inFlight[w.Worker_Id] = 0
	m.Notify()
	return nil
}

func (m *Manager) RemoveWorker(workerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, ok := m.workers[workerID]; !ok {
		return ErrWorkerNotFound
	}
	delete(m.workers, workerID)
	delete(m.inFlight, workerID)
	return nil
}

func (m *Manager) AcquireFor(queue string) (*types.Worker, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	w := m.PickWorkerWithFreeSlot([]string{queue})
	if w == nil {
		return nil, ErrNoWorker
	}
	m.inFlight[w.Worker_Id]++
	return w, nil
}

func (m *Manager) Release(workerID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.inFlight[workerID] > 0 {
		m.inFlight[workerID]--
	}
	m.Notify()
}

func (m *Manager) InFlight(workerID string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.inFlight[workerID]
}

func (m *Manager) SetStatus(workerID string, status types.WorkerStatus) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if w, ok := m.workers[workerID]; ok {
		w.Status = status
		m.Notify()
	}
}

func (m *Manager) PickWorkerWithFreeSlot(queues []string) *types.Worker {
	var best *types.Worker
	bestFree := 0

	for _, w := range m.workers {
		if w.Status != types.WorkerStatusActive {
			continue
		}
		if !servesAny(w.Queues, queues) {
			continue
		}

		free := w.Concurrency - m.inFlight[w.Worker_Id]
		if free <= 0 {
			continue
		}

		if best == nil || free > bestFree {
			best = w
			bestFree = free
		}
	}
	return best
}

func servesAny(workerQueues, wanted []string) bool {
	if len(wanted) == 0 {
		return true
	}
	for _, q := range wanted {
		for _, wq := range workerQueues {
			if q == wq {
				return true
			}
		}
	}
	return false
}

func (m *Manager) GetWorker(worker_id string) *types.Worker {
	m.mu.RLock()
	defer m.mu.RUnlock()

	w, ok := m.workers[worker_id]
	if !ok {
		return nil
	}

	return w
}

func (m *Manager) GetAllActiveWorkers() []*types.Worker {
	m.mu.RLock()
	defer m.mu.RUnlock()
	workers := make([]*types.Worker, 0, len(m.workers))

	for _, w := range m.workers {
		if w.Status == types.WorkerStatusDisconnected {
			continue
		}
		workers = append(workers, w)
	}

	return workers
}

func (m *Manager) MarkHeartBeat(worker_id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	w, ok := m.workers[worker_id]

	if !ok {
		return ErrNoWorker
	}

	w.Status = types.WorkerStatusActive
	w.LastHeartBeat = time.Now()
	return nil
}

func (m *Manager) MarkTimedoutWorkers(now time.Time, timeout time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()

	for _, worker := range m.workers {
		if worker.Status == types.WorkerStatusDisconnected {
			continue
		}
		if now.Sub(worker.LastHeartBeat) >= timeout {
			worker.Status = types.WorkerStatusActive
		}
	}
}

func (m *Manager) Shutdown(_ context.Context) error {
	m.cancel()
	return nil
}
