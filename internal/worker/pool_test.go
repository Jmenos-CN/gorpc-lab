package worker

import (
	"context"
	"testing"
	"time"

	"gorpc-lab/internal/domain"
	"gorpc-lab/internal/events"
	"gorpc-lab/internal/queue"
	"gorpc-lab/internal/repository"
)

func TestPoolExecutesEchoJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(10)
	pool := NewPool(1, repo, q, NewExecutorRegistry(), NoopEventPublisher{})

	job := domain.Job{ID: "job-1", Type: domain.JobTypeEcho, Status: domain.JobStatusPending, Payload: "hello", CreatedAt: time.Now()}
	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("create job failed: %v", err)
	}
	if err := q.Enqueue(ctx, job.ID); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := pool.Start(ctx); err != nil {
		t.Fatalf("pool start failed: %v", err)
	}
	defer pool.Stop(context.Background())

	got := waitForJobStatus(t, repo, job.ID, domain.JobStatusSucceeded)
	if got.Result != "hello" {
		t.Fatalf("expected result hello, got %q", got.Result)
	}
}

func TestPoolMarksFailJobFailed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(10)
	pool := NewPool(1, repo, q, NewExecutorRegistry(), NoopEventPublisher{})

	job := domain.Job{ID: "job-1", Type: domain.JobTypeFail, Status: domain.JobStatusPending, Payload: "boom", CreatedAt: time.Now()}
	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("create job failed: %v", err)
	}
	if err := q.Enqueue(ctx, job.ID); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := pool.Start(ctx); err != nil {
		t.Fatalf("pool start failed: %v", err)
	}
	defer pool.Stop(context.Background())

	got := waitForJobStatus(t, repo, job.ID, domain.JobStatusFailed)
	if got.Error == "" {
		t.Fatal("expected failed job to record error")
	}
}

func TestPoolRejectsInvalidWorkerCount(t *testing.T) {
	pool := NewPool(0, repository.NewMemoryJobRepository(), queue.NewMemoryJobQueue(1), NewExecutorRegistry(), NoopEventPublisher{})

	if err := pool.Start(context.Background()); err == nil {
		t.Fatal("expected invalid worker count to fail")
	}
}

func TestPoolStopWaitsForRunningJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(10)
	pool := NewPool(1, repo, q, NewExecutorRegistry(), NoopEventPublisher{})

	job := domain.Job{ID: "job-1", Type: domain.JobTypeSleep, Status: domain.JobStatusPending, Payload: "50ms", CreatedAt: time.Now()}
	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("create job failed: %v", err)
	}
	if err := q.Enqueue(ctx, job.ID); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := pool.Start(ctx); err != nil {
		t.Fatalf("pool start failed: %v", err)
	}

	stopCtx, stopCancel := context.WithTimeout(context.Background(), time.Second)
	defer stopCancel()
	if err := pool.Stop(stopCtx); err != nil {
		t.Fatalf("stop failed: %v", err)
	}

	got, err := repo.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get job failed: %v", err)
	}
	if got.Status != domain.JobStatusSucceeded {
		t.Fatalf("expected graceful stop to let job succeed, got %s with error %q", got.Status, got.Error)
	}
}

func TestPoolSkipsPendingCanceledJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(10)
	pool := NewPool(1, repo, q, NewExecutorRegistry(), NoopEventPublisher{})

	job := domain.Job{ID: "job-1", Type: domain.JobTypeEcho, Status: domain.JobStatusCanceled, Payload: "hello", CreatedAt: time.Now()}
	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("create job failed: %v", err)
	}
	if err := q.Enqueue(ctx, job.ID); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := pool.Start(ctx); err != nil {
		t.Fatalf("pool start failed: %v", err)
	}
	defer pool.Stop(context.Background())

	time.Sleep(50 * time.Millisecond)
	got, err := repo.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get job failed: %v", err)
	}
	if got.Status != domain.JobStatusCanceled {
		t.Fatalf("expected job to remain canceled, got %s", got.Status)
	}
}

func TestPoolCancelRunningJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(10)
	controller := NewJobController()
	pool := NewPoolWithController(1, repo, q, NewExecutorRegistry(), NoopEventPublisher{}, controller)

	job := domain.Job{ID: "job-1", Type: domain.JobTypeSleep, Status: domain.JobStatusPending, Payload: "5s", CreatedAt: time.Now()}
	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("create job failed: %v", err)
	}
	if err := q.Enqueue(ctx, job.ID); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := pool.Start(ctx); err != nil {
		t.Fatalf("pool start failed: %v", err)
	}
	defer pool.Stop(context.Background())

	waitForJobStatus(t, repo, job.ID, domain.JobStatusRunning)
	if !controller.Cancel(job.ID) {
		t.Fatal("expected running job cancel to return true")
	}
	got := waitForJobStatus(t, repo, job.ID, domain.JobStatusCanceled)
	if got.Error == "" {
		t.Fatal("expected canceled job to record error")
	}
}

func TestPoolMarksTimedOutJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(10)
	pool := NewPool(1, repo, q, NewExecutorRegistry(), NoopEventPublisher{})

	job := domain.Job{ID: "job-1", Type: domain.JobTypeSleep, Status: domain.JobStatusPending, Payload: "5s", Timeout: 20 * time.Millisecond, CreatedAt: time.Now()}
	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("create job failed: %v", err)
	}
	if err := q.Enqueue(ctx, job.ID); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := pool.Start(ctx); err != nil {
		t.Fatalf("pool start failed: %v", err)
	}
	defer pool.Stop(context.Background())

	got := waitForJobStatus(t, repo, job.ID, domain.JobStatusTimeout)
	if got.Error == "" {
		t.Fatal("expected timeout job to record error")
	}
}

func TestPoolPublishesJobEventsAndLogs(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(10)
	bus := events.NewEventBus()
	eventCh, unsubscribe := bus.SubscribeJobs(context.Background(), events.JobEventFilter{JobID: "job-1"})
	defer unsubscribe()
	logCh, unsubscribeLogs, err := bus.SubscribeJobLogs(context.Background(), "job-1", true)
	if err != nil {
		t.Fatalf("subscribe logs failed: %v", err)
	}
	defer unsubscribeLogs()
	pool := NewPool(1, repo, q, NewExecutorRegistry(), bus)

	job := domain.Job{ID: "job-1", Type: domain.JobTypeEcho, Status: domain.JobStatusPending, Payload: "hello", CreatedAt: time.Now()}
	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("create job failed: %v", err)
	}
	if err := q.Enqueue(ctx, job.ID); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}
	if err := pool.Start(ctx); err != nil {
		t.Fatalf("pool start failed: %v", err)
	}
	defer pool.Stop(context.Background())

	first := receiveWorkerJobEvent(t, eventCh)
	second := receiveWorkerJobEvent(t, eventCh)
	if first.Status != domain.JobStatusRunning || second.Status != domain.JobStatusSucceeded {
		t.Fatalf("expected running then succeeded, got %s then %s", first.Status, second.Status)
	}
	logEvent := receiveWorkerLogEvent(t, logCh)
	if logEvent.Line == "" {
		t.Fatal("expected worker log line")
	}
}

func waitForJobStatus(t *testing.T, repo repository.JobRepository, jobID string, status domain.JobStatus) domain.Job {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		job, err := repo.Get(context.Background(), jobID)
		if err != nil {
			t.Fatalf("get job failed: %v", err)
		}
		if job.Status == status {
			return job
		}
		time.Sleep(10 * time.Millisecond)
	}
	job, err := repo.Get(context.Background(), jobID)
	if err != nil {
		t.Fatalf("get job after deadline failed: %v", err)
	}
	t.Fatalf("expected status %s, got %s", status, job.Status)
	return domain.Job{}
}

func receiveWorkerJobEvent(t *testing.T, ch <-chan events.JobEvent) events.JobEvent {
	t.Helper()
	select {
	case event := <-ch:
		return event
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for job event")
		return events.JobEvent{}
	}
}

func receiveWorkerLogEvent(t *testing.T, ch <-chan events.JobLogEvent) events.JobLogEvent {
	t.Helper()
	select {
	case event := <-ch:
		return event
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for log event")
		return events.JobLogEvent{}
	}
}
