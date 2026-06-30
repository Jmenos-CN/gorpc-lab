package worker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"gorpc-lab/internal/domain"
	"gorpc-lab/internal/queue"
	"gorpc-lab/internal/repository"
)

type WorkerPool interface {
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
	Running() int
}

type Pool struct {
	workerCount int
	repo        repository.JobRepository
	queue       queue.JobQueue
	registry    ExecutorRegistry
	events      EventPublisher
	controller  JobController

	started atomic.Bool
	running atomic.Int64
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

func NewPool(workerCount int, repo repository.JobRepository, queue queue.JobQueue, registry ExecutorRegistry, events EventPublisher) *Pool {
	return NewPoolWithController(workerCount, repo, queue, registry, events, NewJobController())
}

func NewPoolWithController(workerCount int, repo repository.JobRepository, queue queue.JobQueue, registry ExecutorRegistry, events EventPublisher, controller JobController) *Pool {
	return &Pool{
		workerCount: workerCount,
		repo:        repo,
		queue:       queue,
		registry:    registry,
		events:      events,
		controller:  controller,
	}
}

func (p *Pool) Start(ctx context.Context) error {
	if p.workerCount <= 0 {
		return errors.New("worker count must be greater than zero")
	}
	if p.started.Swap(true) {
		return nil
	}

	workerCtx, cancel := context.WithCancel(ctx)
	p.cancel = cancel
	for i := 0; i < p.workerCount; i++ {
		p.wg.Add(1)
		go p.runWorker(workerCtx)
	}
	return nil
}

func (p *Pool) Stop(ctx context.Context) error {
	_ = p.queue.Close()

	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		if p.cancel != nil {
			p.cancel()
		}
		return ctx.Err()
	}
}

func (p *Pool) Running() int {
	return int(p.running.Load())
}

func (p *Pool) runWorker(ctx context.Context) {
	defer p.wg.Done()
	for {
		jobID, err := p.queue.Dequeue(ctx)
		if err != nil {
			return
		}
		p.executeJob(ctx, jobID)
	}
}

func (p *Pool) executeJob(ctx context.Context, jobID string) {
	job, err := p.repo.Get(ctx, jobID)
	if err != nil {
		return
	}
	if job.IsTerminal() {
		return
	}

	now := time.Now()
	if err := job.TransitionTo(domain.JobStatusRunning, now); err != nil {
		return
	}
	job.Attempt++
	if err := p.repo.Update(ctx, job); err != nil {
		return
	}
	p.events.PublishJobUpdated(ctx, job)

	p.running.Add(1)
	jobCtx, cancel := context.WithCancel(ctx)
	if job.Timeout > 0 {
		jobCtx, cancel = context.WithTimeout(ctx, job.Timeout)
	}
	p.controller.Register(job.ID, cancel)
	p.events.PublishJobLog(jobCtx, job.ID, fmt.Sprintf("starting %s job", job.Type))
	result, execErr := p.execute(jobCtx, job)
	p.controller.Unregister(job.ID)
	cancel()
	p.running.Add(-1)

	finishedAt := time.Now()
	if execErr != nil {
		job.Status = domain.JobStatusRunning
		switch {
		case errors.Is(execErr, context.Canceled):
			_ = job.TransitionTo(domain.JobStatusCanceled, finishedAt)
		case errors.Is(execErr, context.DeadlineExceeded):
			_ = job.TransitionTo(domain.JobStatusTimeout, finishedAt)
		default:
			_ = job.TransitionTo(domain.JobStatusFailed, finishedAt)
		}
		job.Error = execErr.Error()
	} else {
		job.Status = domain.JobStatusRunning
		_ = job.TransitionTo(domain.JobStatusSucceeded, finishedAt)
		job.Result = result.Output
	}
	_ = p.repo.Update(ctx, job)
	p.events.PublishJobLog(ctx, job.ID, fmt.Sprintf("finished %s job with status %s", job.Type, job.Status))
	p.events.PublishJobUpdated(ctx, job)
}

func (p *Pool) execute(ctx context.Context, job domain.Job) (ExecutionResult, error) {
	executor, err := p.registry.Get(job.Type)
	if err != nil {
		return ExecutionResult{}, err
	}
	return executor.Execute(ctx, job)
}
