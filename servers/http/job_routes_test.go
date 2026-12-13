package http

import (
	"context"
	"encoding/json"
	nethttp "net/http"
	"net/http/httptest"
	"sort"
	"testing"
	"time"

	queuemanager "github.com/AhmedAshraf780/jober/queue_manager"
	"github.com/AhmedAshraf780/jober/types"
)

func newTestServer(t *testing.T) *HttpServer {
	t.Helper()

	qm := queuemanager.New(context.Background())
	t.Cleanup(func() { _ = qm.Shutdown(context.Background()) })
	return NewHttpServer(qm, 0, "localhost")
}

func addTestJobs(t *testing.T, hs *HttpServer) {
	t.Helper()

	for _, job := range []types.Job{
		{Job_Id: "pending-1", Status: types.JobStatusPending},
		{Job_Id: "pending-2", Status: types.JobStatusPending},
		// A separate queue lets us promote this one to running below without
		// touching the pending jobs.
		{Job_Id: "running-1", Status: types.JobStatusPending, Queue: "running_queue"},
	} {
		if err := hs.qm.AddJob(job); err != nil {
			t.Fatalf("AddJob(%s): %v", job.Job_Id, err)
		}
	}

	// AddJob only accepts initially-pending jobs, so drive running-1 through the
	// real dispatch transition instead of seeding it as running.
	if _, _, err := hs.qm.GetNextEntryForWorker("test-worker", []string{"running_queue"}, time.Minute); err != nil {
		t.Fatalf("dispatch running-1: %v", err)
	}
}

func get(t *testing.T, hs *HttpServer, target string) *httptest.ResponseRecorder {
	t.Helper()

	rec := httptest.NewRecorder()
	hs.handler.ServeHTTP(rec, httptest.NewRequest(nethttp.MethodGet, target, nil))
	return rec
}

func jobIDs(t *testing.T, rec *httptest.ResponseRecorder) []string {
	t.Helper()

	var jobs []*types.Job
	if err := json.NewDecoder(rec.Body).Decode(&jobs); err != nil {
		t.Fatalf("decode jobs: %v", err)
	}

	ids := make([]string, 0, len(jobs))
	for _, job := range jobs {
		ids = append(ids, job.Job_Id)
	}
	return ids
}

func TestGetAllJobs(t *testing.T) {
	hs := newTestServer(t)
	addTestJobs(t, hs)

	rec := get(t, hs, "/jobs/")
	if rec.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, nethttp.StatusOK)
	}
	if got, want := len(jobIDs(t, rec)), 3; got != want {
		t.Fatalf("job count = %d, want %d", got, want)
	}
}

func TestGetJobsByStatus(t *testing.T) {
	hs := newTestServer(t)
	addTestJobs(t, hs)

	rec := get(t, hs, "/jobs/?status=pending")
	if rec.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, nethttp.StatusOK)
	}
	ids := jobIDs(t, rec)
	sort.Strings(ids)
	if len(ids) != 2 || ids[0] != "pending-1" || ids[1] != "pending-2" {
		t.Fatalf("pending jobs = %v, want [pending-1 pending-2]", ids)
	}

	// The filter must not consume jobs from the queues.
	rec = get(t, hs, "/jobs/?status=pending")
	if got := len(jobIDs(t, rec)); got != 2 {
		t.Fatalf("second pending query returned %d jobs, want 2", got)
	}
}

func TestGetJobsByInvalidStatus(t *testing.T) {
	hs := newTestServer(t)
	addTestJobs(t, hs)

	rec := get(t, hs, "/jobs/?status=bogus")
	if rec.Code != nethttp.StatusBadRequest {
		t.Fatalf("status = %d, want %d", rec.Code, nethttp.StatusBadRequest)
	}
}

func TestGetJobByIDStillWorks(t *testing.T) {
	hs := newTestServer(t)
	addTestJobs(t, hs)

	rec := get(t, hs, "/jobs/running-1")
	if rec.Code != nethttp.StatusOK {
		t.Fatalf("status = %d, want %d", rec.Code, nethttp.StatusOK)
	}

	var job types.Job
	if err := json.NewDecoder(rec.Body).Decode(&job); err != nil {
		t.Fatalf("decode job: %v", err)
	}
	if job.Job_Id != "running-1" {
		t.Fatalf("job id = %q, want %q", job.Job_Id, "running-1")
	}
}
