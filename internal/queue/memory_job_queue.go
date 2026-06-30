package queue

import (
	"context"
	"sync"

	"gorpc-lab/internal/domain"
)

type MemoryJobQueue struct {
	ch     chan string
	mu     sync.RWMutex
	closed bool
}

func NewMemoryJobQueue(capacity int) *MemoryJobQueue {
	return &MemoryJobQueue{
		ch: make(chan string, capacity),
	}
}

func (q *MemoryJobQueue) Enqueue(ctx context.Context, jobID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.closed {
		return domain.ErrWorkerPoolStopped
	}

	select {
	case q.ch <- jobID:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return domain.ErrQueueFull
	}
}

func (q *MemoryJobQueue) Dequeue(ctx context.Context) (string, error) {
	select {
	case jobID, ok := <-q.ch:
		if !ok {
			return "", domain.ErrWorkerPoolStopped
		}
		return jobID, nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (q *MemoryJobQueue) Len() int {
	return len(q.ch)
}

func (q *MemoryJobQueue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return nil
	}
	q.closed = true
	close(q.ch)
	return nil
}
