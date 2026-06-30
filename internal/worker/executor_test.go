package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"gorpc-lab/internal/domain"
)

func TestExecutorRegistryRunsEchoExecutor(t *testing.T) {
	registry := NewExecutorRegistry()
	executor, err := registry.Get(domain.JobTypeEcho)
	if err != nil {
		t.Fatalf("get echo executor failed: %v", err)
	}

	result, err := executor.Execute(context.Background(), domain.Job{
		Type:    domain.JobTypeEcho,
		Payload: "hello",
	})
	if err != nil {
		t.Fatalf("execute echo failed: %v", err)
	}
	if result.Output != "hello" {
		t.Fatalf("expected hello, got %q", result.Output)
	}
}

func TestEchoExecutorRejectsEmptyPayload(t *testing.T) {
	executor := EchoExecutor{}

	_, err := executor.Execute(context.Background(), domain.Job{Type: domain.JobTypeEcho})

	if !errors.Is(err, domain.ErrInvalidJobPayload) {
		t.Fatalf("expected ErrInvalidJobPayload, got %v", err)
	}
}

func TestSleepExecutorSleepsForDuration(t *testing.T) {
	executor := SleepExecutor{}
	startedAt := time.Now()

	result, err := executor.Execute(context.Background(), domain.Job{
		Type:    domain.JobTypeSleep,
		Payload: "10ms",
	})
	if err != nil {
		t.Fatalf("execute sleep failed: %v", err)
	}
	if time.Since(startedAt) < 10*time.Millisecond {
		t.Fatal("sleep executor returned before requested duration")
	}
	if result.Output != "slept 10ms" {
		t.Fatalf("expected sleep output, got %q", result.Output)
	}
}

func TestSleepExecutorRejectsInvalidDuration(t *testing.T) {
	executor := SleepExecutor{}

	_, err := executor.Execute(context.Background(), domain.Job{
		Type:    domain.JobTypeSleep,
		Payload: "not-a-duration",
	})

	if !errors.Is(err, domain.ErrInvalidJobPayload) {
		t.Fatalf("expected ErrInvalidJobPayload, got %v", err)
	}
}

func TestFailExecutorAlwaysFails(t *testing.T) {
	executor := FailExecutor{}

	_, err := executor.Execute(context.Background(), domain.Job{
		Type:    domain.JobTypeFail,
		Payload: "boom",
	})

	if err == nil {
		t.Fatal("expected fail executor to return error")
	}
}
