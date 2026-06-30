package worker

import (
	"context"
	"sync"
)

type JobController interface {
	Register(jobID string, cancel context.CancelFunc)
	Cancel(jobID string) bool
	Unregister(jobID string)
}

type Controller struct {
	mu      sync.Mutex
	cancels map[string]context.CancelFunc
}

func NewJobController() *Controller {
	return &Controller{cancels: make(map[string]context.CancelFunc)}
}

func (c *Controller) Register(jobID string, cancel context.CancelFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cancels[jobID] = cancel
}

func (c *Controller) Cancel(jobID string) bool {
	c.mu.Lock()
	cancel, ok := c.cancels[jobID]
	c.mu.Unlock()
	if !ok {
		return false
	}
	cancel()
	return true
}

func (c *Controller) Unregister(jobID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.cancels, jobID)
}
