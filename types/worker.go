package types

import (
	"errors"
	"sync"
	"time"

	"github.com/AhmedAshraf780/jober/proto"
)

type WorkerStatus string

var (
	WorkerStatusActive       WorkerStatus = "active"
	WorkerStatusDisconnected WorkerStatus = "disconnected"
)

var ErrWorkerClosed = errors.New("worker connection is closed")

type Worker struct {
	Worker_Id string
	Queues    []string

	Concurrency int
	Status      WorkerStatus

	LastHeartBeat time.Time

	Outbox chan *proto.ServerMessage

	done      chan struct{}
	closeOnce sync.Once
}

func NewWorker(id string, queues []string, concurrency int) *Worker {
	if concurrency <= 0 {
		concurrency = 1
	}
	return &Worker{
		Worker_Id:     id,
		Queues:        queues,
		Concurrency:   concurrency,
		Status:        WorkerStatusActive,
		LastHeartBeat: time.Now(),
		Outbox:        make(chan *proto.ServerMessage, concurrency+8),
		done:          make(chan struct{}),
	}
}

// Close tells the writer to stop. Outbox is deliberately not closed: senders
// may still hold a reference and would panic on send.
func (w *Worker) Close() {
	w.closeOnce.Do(func() { close(w.done) })
}

func (w *Worker) Done() <-chan struct{} {
	return w.done
}

func (w *Worker) Enqueue(msg *proto.ServerMessage) error {
	select {
	case w.Outbox <- msg:
		return nil
	case <-w.done:
		return ErrWorkerClosed
	}
}

func (w *Worker) SendJob(job Job, leaseID string) error {
	return w.Enqueue(&proto.ServerMessage{
		Message: &proto.ServerMessage_Job{
			Job: &proto.Job{
				JobId:    job.Job_Id,
				Type:     job.Type,
				Queue:    job.Queue,
				Attempts: uint32(job.Attempts),
				Payload:  job.Payload,
				LeaseId:  leaseID,
			},
		},
	})
}

func (w *Worker) SendCancel(jobID string) error {
	return w.Enqueue(&proto.ServerMessage{
		Message: &proto.ServerMessage_Cancel{
			Cancel: &proto.Cancel{JobId: jobID},
		},
	})
}

func (w *Worker) SendRegistered(r *proto.Registered) error {
	return w.Enqueue(&proto.ServerMessage{
		Message: &proto.ServerMessage_Registered{Registered: r},
	})
}
