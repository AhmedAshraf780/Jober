package workermanager_test

import (
	"context"
	"testing"

	"github.com/AhmedAshraf780/jober/types"
	workermanager "github.com/AhmedAshraf780/jober/worker_manager"
)

func TestAddWorker(t *testing.T) {
	ctx := context.WithoutCancel(t.Context())
	wm := workermanager.New(ctx)

	// add worker
	worker := types.Worker{
		Worker_Id:   "worker_1",
		Queues:      []string{"emails", "tests"},
		Concurrency: 4,
	}
	err := wm.AddWorker(&worker)
	if err != nil {
		t.Fatal("Should be created just fine")
	}

	// getting worker
	w := wm.GetWorker(worker.Worker_Id)
	if w == nil {
		t.Fatal("Worker should have been created")
	}

	if w.Status != types.WorkerStatusActive {
		t.Fatal("Worker Status should be active")
	}
}

func TestWorkerStatus(t *testing.T) {
	ctx := context.WithoutCancel(t.Context())
	wm := workermanager.New(ctx)

	// add worker
	worker := types.Worker{
		Worker_Id:   "worker_1",
		Queues:      []string{"emails", "tests"},
		Concurrency: 4,
	}
	err := wm.AddWorker(&worker)
	if err != nil {
		t.Fatal("Should be created just fine")
	}

	w := wm.GetWorker(worker.Worker_Id)
	w.Status = types.WorkerStatusDisconnected

	workers := wm.GetAllActiveWorkers()
	for _, wor := range workers {
		if wor.Worker_Id == w.Worker_Id {
			t.Fatal("worker that disconnected shouldn't be in active workers retrieval")
		}
	}
}
