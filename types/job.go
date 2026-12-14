package types

import (
	"encoding/json"
	"time"
)

type JobStatus string

const (
	JobStatusPending   JobStatus = "pending"
	JobStatusRunning   JobStatus = "running"
	JobStatusCompleted JobStatus = "completed"
	JobStatusDead      JobStatus = "dead"
)

type Job struct {
	Type     string
	Job_Id   string
	Payload  []byte
	Queue    string
	Attempts int
	RunAt    time.Time
	Status   JobStatus
}

type Lease struct {
	ID        string
	WorkerID  string
	ExpiresAt time.Time
}

type Entry struct {
	Job       *Job
	Lease     *Lease
	Available time.Time
}

type CreateJobRequest struct {
	Type        string          `json:"type"`
	Job_Id      string          `json:"job_id"`
	Payload     json.RawMessage `json:"payload"`
	Queue       string          `json:"queue"`
	MaxAttempts int             `json:"max_attempts"`
}
