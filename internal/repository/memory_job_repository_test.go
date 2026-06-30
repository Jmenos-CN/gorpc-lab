package repository

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"gorpc-lab/internal/domain"
)

func TestMemoryJobRepositoryCreateGetAndUpdate(t *testing.T) {
	ctx := context.Background()
	repo := NewMemoryJobRepository()
	job := domain.Job{
		ID:        "job-1",
		Type:      domain.JobTypeEcho,
		Status:    domain.JobStatusPending,
		Payload:   "hello",
		CreatedAt: time.Unix(10, 0),
	}

	if err := repo.Create(ctx, job); err != nil {
		t.Fatalf("create failed: %v", err)
	}

	got, err := repo.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("get failed: %v", err)
	}
	if got.Payload != "hello" {
		t.Fatalf("expected payload hello, got %q", got.Payload)
	}

	got.Status = domain.JobStatusRunning
	if err := repo.Update(ctx, got); err != nil {
		t.Fatalf("update failed: %v", err)
	}

	updated, err := repo.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("get updated failed: %v", err)
	}
	if updated.Status != domain.JobStatusRunning {
		t.Fatalf("expected running, got %s", updated.Status)
	}
}

func TestMemoryJobRepositoryReturnsNotFound(t *testing.T) {
	ctx := context.Background()
	repo := NewMemoryJobRepository()

	_, err := repo.Get(ctx, "missing")
	if !errors.Is(err, domain.ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound from get, got %v", err)
	}

	err = repo.Update(ctx, domain.Job{ID: "missing"})
	if !errors.Is(err, domain.ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound from update, got %v", err)
	}
}

func TestMemoryJobRepositoryListUsesCreationOrderAndPagination(t *testing.T) {
	ctx := context.Background()
	repo := NewMemoryJobRepository()
	for i := 1; i <= 3; i++ {
		job := domain.Job{
			ID:        fmt.Sprintf("job-%d", i),
			Type:      domain.JobTypeEcho,
			Status:    domain.JobStatusPending,
			CreatedAt: time.Unix(int64(i), 0),
		}
		if err := repo.Create(ctx, job); err != nil {
			t.Fatalf("create job %d failed: %v", i, err)
		}
	}

	first, err := repo.List(ctx, ListJobsQuery{PageSize: 2})
	if err != nil {
		t.Fatalf("list first page failed: %v", err)
	}
	if len(first.Jobs) != 2 || first.Jobs[0].ID != "job-1" || first.Jobs[1].ID != "job-2" {
		t.Fatalf("unexpected first page: %+v", first.Jobs)
	}
	if first.NextPageToken == "" {
		t.Fatal("expected next page token")
	}

	second, err := repo.List(ctx, ListJobsQuery{PageSize: 2, PageToken: first.NextPageToken})
	if err != nil {
		t.Fatalf("list second page failed: %v", err)
	}
	if len(second.Jobs) != 1 || second.Jobs[0].ID != "job-3" {
		t.Fatalf("unexpected second page: %+v", second.Jobs)
	}
}
