package repository

import (
	"context"
	"strconv"
	"sync"

	"gorpc-lab/internal/domain"
)

type MemoryJobRepository struct {
	mu    sync.RWMutex
	jobs  map[string]domain.Job
	order []string
}

func NewMemoryJobRepository() *MemoryJobRepository {
	return &MemoryJobRepository{
		jobs: make(map[string]domain.Job),
	}
}

func (r *MemoryJobRepository) Create(ctx context.Context, job domain.Job) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, exists := r.jobs[job.ID]; exists {
		return domain.ErrJobAlreadyExists
	}
	r.jobs[job.ID] = job
	r.order = append(r.order, job.ID)
	return nil
}

func (r *MemoryJobRepository) Get(ctx context.Context, id string) (domain.Job, error) {
	if err := ctx.Err(); err != nil {
		return domain.Job{}, err
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	job, ok := r.jobs[id]
	if !ok {
		return domain.Job{}, domain.ErrJobNotFound
	}
	return job, nil
}

func (r *MemoryJobRepository) Update(ctx context.Context, job domain.Job) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.jobs[job.ID]; !ok {
		return domain.ErrJobNotFound
	}
	r.jobs[job.ID] = job
	return nil
}

func (r *MemoryJobRepository) List(ctx context.Context, query ListJobsQuery) (ListJobsResult, error) {
	if err := ctx.Err(); err != nil {
		return ListJobsResult{}, err
	}

	pageSize := normalizePageSize(query.PageSize)
	offset, err := parsePageToken(query.PageToken)
	if err != nil {
		offset = 0
	}

	r.mu.RLock()
	defer r.mu.RUnlock()

	if offset > len(r.order) {
		offset = len(r.order)
	}
	end := offset + pageSize
	if end > len(r.order) {
		end = len(r.order)
	}

	jobs := make([]domain.Job, 0, end-offset)
	for _, id := range r.order[offset:end] {
		jobs = append(jobs, r.jobs[id])
	}

	result := ListJobsResult{Jobs: jobs}
	if end < len(r.order) {
		result.NextPageToken = strconv.Itoa(end)
	}
	return result, nil
}

func normalizePageSize(pageSize int) int {
	if pageSize <= 0 {
		return defaultPageSize
	}
	if pageSize > maxPageSize {
		return maxPageSize
	}
	return pageSize
}

func parsePageToken(token string) (int, error) {
	if token == "" {
		return 0, nil
	}
	return strconv.Atoi(token)
}
