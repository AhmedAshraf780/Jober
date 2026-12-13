package types

import "encoding/json"

type JobStatus string

const (
	JobStatusPending   JobStatus = "pending"
	JobStatusRunning   JobStatus = "running"
	JobStatusCompleted JobStatus = "completed"
	JobStatusFailed    JobStatus = "failed"
)

type Job struct {
	Type     string          `json:"type"`
	Job_Id   string          `json:"job_id"`
	Payload  json.RawMessage `json:"paylod"`
	Queue    string          `json:"queue"`
	Attempts int             `json:"attempts"`
	Status   JobStatus       `json:"status"`
}

type CreateJobRequest struct {
	Type    string          `json:"type"`
	Job_Id  string          `json:"job_id"`
	Payload json.RawMessage `json:"payload"`
	Queue   string          `json:"queue"`
}
