package domain

import "errors"

var (
	ErrJobNotFound        = errors.New("job not found")
	ErrInvalidJobType     = errors.New("invalid job type")
	ErrInvalidJobPayload  = errors.New("invalid job payload")
	ErrInvalidTransition  = errors.New("invalid job status transition")
	ErrJobAlreadyExists   = errors.New("job already exists")
	ErrJobAlreadyTerminal = errors.New("job is already terminal")
	ErrInvalidTimeout     = errors.New("invalid job timeout")
	ErrQueueFull          = errors.New("job queue is full")
	ErrWorkerPoolStopped  = errors.New("worker pool stopped")
)
