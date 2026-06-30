package domain

import "time"

type JobType string

const (
	JobTypeEcho  JobType = "echo"
	JobTypeSleep JobType = "sleep"
	JobTypeFail  JobType = "fail"
)

type JobStatus string

const (
	JobStatusPending   JobStatus = "pending"
	JobStatusRunning   JobStatus = "running"
	JobStatusSucceeded JobStatus = "succeeded"
	JobStatusFailed    JobStatus = "failed"
	JobStatusCanceled  JobStatus = "canceled"
	JobStatusTimeout   JobStatus = "timeout"
)

type Job struct {
	ID         string
	Type       JobType
	Status     JobStatus
	Payload    string
	Result     string
	Error      string
	Attempt    int
	Timeout    time.Duration
	CreatedAt  time.Time
	StartedAt  time.Time
	FinishedAt time.Time
}

func CanTransition(from JobStatus, to JobStatus) bool {
	switch from {
	case JobStatusPending:
		return to == JobStatusRunning || to == JobStatusCanceled
	case JobStatusRunning:
		return to == JobStatusSucceeded || to == JobStatusFailed || to == JobStatusCanceled || to == JobStatusTimeout
	default:
		return false
	}
}

func (j *Job) TransitionTo(status JobStatus, now time.Time) error {
	if !CanTransition(j.Status, status) {
		return ErrInvalidTransition
	}

	j.Status = status
	switch status {
	case JobStatusRunning:
		j.StartedAt = now
	case JobStatusSucceeded, JobStatusFailed, JobStatusCanceled, JobStatusTimeout:
		j.FinishedAt = now
	}
	return nil
}

func (j Job) IsTerminal() bool {
	switch j.Status {
	case JobStatusSucceeded, JobStatusFailed, JobStatusCanceled, JobStatusTimeout:
		return true
	default:
		return false
	}
}
