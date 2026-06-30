package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorpc-lab/internal/domain"
)

type ExecutionResult struct {
	Output string
}

type Executor interface {
	Execute(ctx context.Context, job domain.Job) (ExecutionResult, error)
}

type ExecutorRegistry interface {
	Get(jobType domain.JobType) (Executor, error)
}

type StaticExecutorRegistry struct {
	executors map[domain.JobType]Executor
}

func NewExecutorRegistry() *StaticExecutorRegistry {
	return &StaticExecutorRegistry{
		executors: map[domain.JobType]Executor{
			domain.JobTypeEcho:  EchoExecutor{},
			domain.JobTypeSleep: SleepExecutor{},
			domain.JobTypeFail:  FailExecutor{},
		},
	}
}

func (r *StaticExecutorRegistry) Get(jobType domain.JobType) (Executor, error) {
	executor, ok := r.executors[jobType]
	if !ok {
		return nil, domain.ErrInvalidJobType
	}
	return executor, nil
}

type EchoExecutor struct{}

func (EchoExecutor) Execute(ctx context.Context, job domain.Job) (ExecutionResult, error) {
	if err := ctx.Err(); err != nil {
		return ExecutionResult{}, err
	}
	if job.Payload == "" {
		return ExecutionResult{}, domain.ErrInvalidJobPayload
	}
	return ExecutionResult{Output: job.Payload}, nil
}

type SleepExecutor struct{}

func (SleepExecutor) Execute(ctx context.Context, job domain.Job) (ExecutionResult, error) {
	duration, err := time.ParseDuration(job.Payload)
	if err != nil || duration < 0 {
		return ExecutionResult{}, domain.ErrInvalidJobPayload
	}

	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-timer.C:
		return ExecutionResult{Output: fmt.Sprintf("slept %s", duration)}, nil
	case <-ctx.Done():
		return ExecutionResult{}, ctx.Err()
	}
}

type FailExecutor struct{}

func (FailExecutor) Execute(ctx context.Context, job domain.Job) (ExecutionResult, error) {
	if err := ctx.Err(); err != nil {
		return ExecutionResult{}, err
	}
	if job.Payload != "" {
		return ExecutionResult{}, errors.New(job.Payload)
	}
	return ExecutionResult{}, errors.New("job failed")
}
