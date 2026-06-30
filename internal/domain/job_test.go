package domain

import (
	"errors"
	"testing"
	"time"
)

func TestCanTransitionAllowsPhaseOneTransitions(t *testing.T) {
	tests := []struct {
		name string
		from JobStatus
		to   JobStatus
	}{
		{name: "pending to running", from: JobStatusPending, to: JobStatusRunning},
		{name: "running to succeeded", from: JobStatusRunning, to: JobStatusSucceeded},
		{name: "running to failed", from: JobStatusRunning, to: JobStatusFailed},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !CanTransition(tt.from, tt.to) {
				t.Fatalf("expected transition %s -> %s to be allowed", tt.from, tt.to)
			}
		})
	}
}

func TestTransitionToRejectsInvalidTransition(t *testing.T) {
	job := Job{Status: JobStatusPending}

	err := job.TransitionTo(JobStatusSucceeded, time.Unix(10, 0))

	if !errors.Is(err, ErrInvalidTransition) {
		t.Fatalf("expected ErrInvalidTransition, got %v", err)
	}
	if job.Status != JobStatusPending {
		t.Fatalf("expected status to remain pending, got %s", job.Status)
	}
}

func TestTransitionToSetsTimestamps(t *testing.T) {
	startedAt := time.Unix(10, 0)
	finishedAt := time.Unix(20, 0)
	job := Job{Status: JobStatusPending}

	if err := job.TransitionTo(JobStatusRunning, startedAt); err != nil {
		t.Fatalf("transition to running failed: %v", err)
	}
	if !job.StartedAt.Equal(startedAt) {
		t.Fatalf("expected started_at %v, got %v", startedAt, job.StartedAt)
	}

	if err := job.TransitionTo(JobStatusSucceeded, finishedAt); err != nil {
		t.Fatalf("transition to succeeded failed: %v", err)
	}
	if !job.FinishedAt.Equal(finishedAt) {
		t.Fatalf("expected finished_at %v, got %v", finishedAt, job.FinishedAt)
	}
	if !job.IsTerminal() {
		t.Fatal("expected succeeded job to be terminal")
	}
}

func TestCanTransitionAllowsPhaseTwoTransitions(t *testing.T) {
	tests := []struct {
		name string
		from JobStatus
		to   JobStatus
	}{
		{name: "pending to canceled", from: JobStatusPending, to: JobStatusCanceled},
		{name: "running to canceled", from: JobStatusRunning, to: JobStatusCanceled},
		{name: "running to timeout", from: JobStatusRunning, to: JobStatusTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !CanTransition(tt.from, tt.to) {
				t.Fatalf("expected transition %s -> %s to be allowed", tt.from, tt.to)
			}
		})
	}
}

func TestCanTransitionRejectsTerminalTransitions(t *testing.T) {
	tests := []struct {
		name string
		from JobStatus
		to   JobStatus
	}{
		{name: "succeeded to canceled", from: JobStatusSucceeded, to: JobStatusCanceled},
		{name: "failed to timeout", from: JobStatusFailed, to: JobStatusTimeout},
		{name: "canceled to running", from: JobStatusCanceled, to: JobStatusRunning},
		{name: "timeout to running", from: JobStatusTimeout, to: JobStatusRunning},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if CanTransition(tt.from, tt.to) {
				t.Fatalf("expected transition %s -> %s to be rejected", tt.from, tt.to)
			}
		})
	}
}

func TestJobCarriesTimeout(t *testing.T) {
	job := Job{Timeout: 5 * time.Second}

	if job.Timeout != 5*time.Second {
		t.Fatalf("expected timeout 5s, got %s", job.Timeout)
	}
}

func TestPhaseTwoDomainErrorsExist(t *testing.T) {
	if ErrJobAlreadyTerminal == nil {
		t.Fatal("expected ErrJobAlreadyTerminal")
	}
	if ErrInvalidTimeout == nil {
		t.Fatal("expected ErrInvalidTimeout")
	}
}
