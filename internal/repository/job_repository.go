package repository

import (
	"context"

	"gorpc-lab/internal/domain"
)

const (
	defaultPageSize = 20
	maxPageSize     = 100
)

type JobRepository interface {
	Create(ctx context.Context, job domain.Job) error
	Get(ctx context.Context, id string) (domain.Job, error)
	Update(ctx context.Context, job domain.Job) error
	List(ctx context.Context, query ListJobsQuery) (ListJobsResult, error)
}

type ListJobsQuery struct {
	PageSize  int
	PageToken string
}

type ListJobsResult struct {
	Jobs          []domain.Job
	NextPageToken string
}
