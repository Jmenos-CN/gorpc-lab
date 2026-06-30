package worker

import (
	"context"

	"gorpc-lab/internal/domain"
)

type EventPublisher interface {
	PublishJobUpdated(ctx context.Context, job domain.Job)
	PublishJobLog(ctx context.Context, jobID string, line string)
}

type NoopEventPublisher struct{}

func (NoopEventPublisher) PublishJobUpdated(ctx context.Context, job domain.Job) {}

func (NoopEventPublisher) PublishJobLog(ctx context.Context, jobID string, line string) {}
