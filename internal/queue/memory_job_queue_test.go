package queue

import (
	"context"
	"errors"
	"testing"
	"time"

	"gorpc-lab/internal/domain"
)

func TestMemoryJobQueueEnqueueAndDequeue(t *testing.T) {
	ctx := context.Background()
	q := NewMemoryJobQueue(1)

	if err := q.Enqueue(ctx, "job-1"); err != nil {
		t.Fatalf("enqueue failed: %v", err)
	}

	got, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatalf("dequeue failed: %v", err)
	}
	if got != "job-1" {
		t.Fatalf("expected job-1, got %q", got)
	}
}

func TestMemoryJobQueueReturnsQueueFull(t *testing.T) {
	ctx := context.Background()
	q := NewMemoryJobQueue(1)

	if err := q.Enqueue(ctx, "job-1"); err != nil {
		t.Fatalf("enqueue first job failed: %v", err)
	}

	err := q.Enqueue(ctx, "job-2")
	if !errors.Is(err, domain.ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}
}

func TestMemoryJobQueueDequeueRespectsContextCancellation(t *testing.T) {
	q := NewMemoryJobQueue(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_, err := q.Dequeue(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
}

func TestMemoryJobQueueCloseUnblocksDequeueAndRejectsEnqueue(t *testing.T) {
	q := NewMemoryJobQueue(1)
	if err := q.Close(); err != nil {
		t.Fatalf("close failed: %v", err)
	}

	_, err := q.Dequeue(context.Background())
	if !errors.Is(err, domain.ErrWorkerPoolStopped) {
		t.Fatalf("expected ErrWorkerPoolStopped from dequeue, got %v", err)
	}

	err = q.Enqueue(context.Background(), "job-1")
	if !errors.Is(err, domain.ErrWorkerPoolStopped) {
		t.Fatalf("expected ErrWorkerPoolStopped from enqueue, got %v", err)
	}
}

func TestMemoryJobQueueConcurrentCloseAndEnqueueDoesNotPanic(t *testing.T) {
	q := NewMemoryJobQueue(1)
	done := make(chan struct{})

	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			_ = q.Enqueue(context.Background(), "job")
		}
	}()

	_ = q.Close()
	<-done
}
