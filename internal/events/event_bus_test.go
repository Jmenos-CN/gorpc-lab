package events

import (
	"context"
	"testing"
	"time"

	"gorpc-lab/internal/domain"
)

func TestEventBusSubscriberReceivesJobEvent(t *testing.T) {
	bus := NewEventBus()
	ch, unsubscribe := bus.SubscribeJobs(context.Background(), JobEventFilter{})
	defer unsubscribe()

	job := domain.Job{ID: "job-1", Status: domain.JobStatusRunning}
	bus.PublishJobUpdated(context.Background(), job)

	event := receiveJobEvent(t, ch)
	if event.JobID != "job-1" || event.Status != domain.JobStatusRunning {
		t.Fatalf("unexpected event: %+v", event)
	}
}

func TestEventBusJobFilterOnlyReceivesMatchingJob(t *testing.T) {
	bus := NewEventBus()
	ch, unsubscribe := bus.SubscribeJobs(context.Background(), JobEventFilter{JobID: "job-2"})
	defer unsubscribe()

	bus.PublishJobUpdated(context.Background(), domain.Job{ID: "job-1", Status: domain.JobStatusRunning})
	bus.PublishJobUpdated(context.Background(), domain.Job{ID: "job-2", Status: domain.JobStatusSucceeded})

	event := receiveJobEvent(t, ch)
	if event.JobID != "job-2" {
		t.Fatalf("expected job-2, got %s", event.JobID)
	}
}

func TestEventBusLogSubscriberReceivesHistory(t *testing.T) {
	bus := NewEventBus()
	bus.PublishJobLog(context.Background(), "job-1", "first")
	bus.PublishJobLog(context.Background(), "job-1", "second")

	ch, unsubscribe, err := bus.SubscribeJobLogs(context.Background(), "job-1", true)
	if err != nil {
		t.Fatalf("subscribe logs failed: %v", err)
	}
	defer unsubscribe()

	first := receiveLogEvent(t, ch)
	second := receiveLogEvent(t, ch)
	if first.Line != "first" || second.Line != "second" {
		t.Fatalf("unexpected history: %q, %q", first.Line, second.Line)
	}
}

func TestEventBusLogHistoryIsCapped(t *testing.T) {
	bus := NewEventBus()
	for i := 0; i < maxLogHistory+5; i++ {
		bus.PublishJobLog(context.Background(), "job-1", "line")
	}

	ch, unsubscribe, err := bus.SubscribeJobLogs(context.Background(), "job-1", true)
	if err != nil {
		t.Fatalf("subscribe logs failed: %v", err)
	}
	defer unsubscribe()

	count := 0
	timeout := time.After(100 * time.Millisecond)
	for {
		select {
		case <-ch:
			count++
			if count == maxLogHistory {
				return
			}
		case <-timeout:
			t.Fatalf("expected %d history events, got %d", maxLogHistory, count)
		}
	}
}

func TestEventBusUnsubscribeClosesChannel(t *testing.T) {
	bus := NewEventBus()
	ch, unsubscribe := bus.SubscribeJobs(context.Background(), JobEventFilter{})
	unsubscribe()

	_, ok := <-ch
	if ok {
		t.Fatal("expected channel to be closed")
	}
}

func TestEventBusContextCancelClosesChannel(t *testing.T) {
	bus := NewEventBus()
	ctx, cancel := context.WithCancel(context.Background())
	ch, _ := bus.SubscribeJobs(ctx, JobEventFilter{})
	cancel()

	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected channel to be closed")
		}
	case <-time.After(time.Second):
		t.Fatal("expected channel to close after context cancel")
	}
}

func TestEventBusPublishDoesNotBlockWhenSubscriberBufferFull(t *testing.T) {
	bus := NewEventBus()
	_, unsubscribe := bus.SubscribeJobs(context.Background(), JobEventFilter{})
	defer unsubscribe()

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < subscriberBufferSize+10; i++ {
			bus.PublishJobUpdated(context.Background(), domain.Job{ID: "job-1", Status: domain.JobStatusRunning})
		}
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("publish blocked on full subscriber buffer")
	}
}

func receiveJobEvent(t *testing.T, ch <-chan JobEvent) JobEvent {
	t.Helper()
	select {
	case event := <-ch:
		return event
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for job event")
		return JobEvent{}
	}
}

func receiveLogEvent(t *testing.T, ch <-chan JobLogEvent) JobLogEvent {
	t.Helper()
	select {
	case event := <-ch:
		return event
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for log event")
		return JobLogEvent{}
	}
}
