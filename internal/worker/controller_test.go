package worker

import (
	"context"
	"sync"
	"testing"
)

func TestJobControllerRegisterAndCancel(t *testing.T) {
	controller := NewJobController()
	ctx, cancel := context.WithCancel(context.Background())
	controller.Register("job-1", cancel)

	if !controller.Cancel("job-1") {
		t.Fatal("expected cancel to return true")
	}

	select {
	case <-ctx.Done():
	default:
		t.Fatal("expected context to be canceled")
	}
}

func TestJobControllerCancelUnknownReturnsFalse(t *testing.T) {
	controller := NewJobController()

	if controller.Cancel("missing") {
		t.Fatal("expected cancel unknown to return false")
	}
}

func TestJobControllerUnregisterRemovesCancelFunc(t *testing.T) {
	controller := NewJobController()
	_, cancel := context.WithCancel(context.Background())
	controller.Register("job-1", cancel)
	controller.Unregister("job-1")

	if controller.Cancel("job-1") {
		t.Fatal("expected cancel after unregister to return false")
	}
}

func TestJobControllerConcurrentUseDoesNotRace(t *testing.T) {
	controller := NewJobController()
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, cancel := context.WithCancel(context.Background())
			controller.Register("job-1", cancel)
			_ = controller.Cancel("job-1")
			controller.Unregister("job-1")
		}()
	}

	wg.Wait()
}
