package http

import (
	"encoding/json"
	"errors"
	"io/ioutil"
	"log"
	"net/http"

	queuemanager "github.com/AhmedAshraf780/jober/queue_manager"
	"github.com/AhmedAshraf780/jober/types"
)

/*
	POST /jobs
	client wants to publish a job

*     JOB Paylod
  - type
  - job_id
  - payload
  - queue

*
*/
func (hs *HttpServer) publishJob(w http.ResponseWriter, r *http.Request) {
	var jobReq types.CreateJobRequest

	body, err := ioutil.ReadAll(r.Body)
	if err != nil {
		w.Write([]byte("Failed to read body bytes"))
		return
	}
	if err := json.Unmarshal(body, &jobReq); err != nil {
		w.Write([]byte("Failed to parse body request"))
		return
	}
	log.Println(jobReq)
	job := types.Job{
		Type:     jobReq.Type,
		Job_Id:   jobReq.Job_Id,
		Payload:  jobReq.Payload,
		Queue:    jobReq.Queue,
		Attempts: 0,
		Status:   types.JobStatusPending,
	}
	if err := hs.qm.AddJob(job); err != nil {
		status := http.StatusBadRequest
		switch {
		case errors.Is(err, queuemanager.ErrJobExists):
			status = http.StatusConflict
		case errors.Is(err, queuemanager.ErrQueueClosed):
			status = http.StatusServiceUnavailable
		}
		http.Error(w, err.Error(), status)
		return
	}
	w.WriteHeader(http.StatusCreated)
	w.Write([]byte("Job is stored successfully and it's now pending"))
}

// GET /jobs/{$}
// client wants to GET all jobs, optionally filtered by ?status=
func (hs *HttpServer) getAllJobs(w http.ResponseWriter, r *http.Request) {
	if values, ok := r.URL.Query()["status"]; ok {
		hs.getJobByStatus(w, values[0])
		return
	}

	jobs := hs.qm.GetAllJobs()
	data, err := json.Marshal(jobs)
	if err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	if _, err := w.Write(data); err != nil {
		log.Printf("error writing response: %v", err)
	}
}

// GET /jobs/{job_id}
// client wants to GET job with id
func (hs *HttpServer) getJobById(w http.ResponseWriter, r *http.Request) {
	job_id := r.PathValue("job_id")
	job := hs.qm.GetJobById(job_id)
	if job == nil {
		w.Write([]byte("Job is not found"))
		return
	}

	data, err := json.Marshal(job)
	if err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	if _, err := w.Write(data); err != nil {
		log.Printf("error writing response: %v", err)
	}
}

// GET /jobs/{$}?status=pending
// client wants to GET all jobs with a specific status {pending,running,completed,failed}
func (hs *HttpServer) getJobByStatus(w http.ResponseWriter, status string) {
	switch types.JobStatus(status) {
	case types.JobStatusPending, types.JobStatusRunning, types.JobStatusCompleted, types.JobStatusFailed:
	default:
		http.Error(w, "invalid status: expected pending, running, completed, or failed", http.StatusBadRequest)
		return
	}

	jobs := hs.qm.GetJobsByStatus(types.JobStatus(status))

	data, err := json.Marshal(jobs)
	if err != nil {
		http.Error(w, "failed to encode response", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	if _, err := w.Write(data); err != nil {
		log.Printf("error writing response: %v", err)
	}
}

// DELETE /jobs/{job_id}
// client wants to delete/cancel a job
func (hs *HttpServer) cancelJobById(w http.ResponseWriter, r *http.Request) {
	job_id := r.PathValue("job_id")
	err := hs.qm.DeleteJobById(job_id)
	if err == queuemanager.ErrJobNotFound {
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte("Job Not found"))
		return
	}
	w.WriteHeader(http.StatusOK)
	w.Write([]byte("Job deleted successfully..."))
}
