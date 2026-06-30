package events

import (
	"context"
	"sync"
	"time"

	"gorpc-lab/internal/domain"
)

const (
	subscriberBufferSize = 64
	maxLogHistory        = 200
)

type JobEvent struct {
	JobID     string
	Job       domain.Job
	Status    domain.JobStatus
	Sequence  int64
	EmittedAt time.Time
}

type JobLogEvent struct {
	JobID     string
	Line      string
	Sequence  int64
	EmittedAt time.Time
}

type JobEventFilter struct {
	JobID           string
	IncludeExisting bool
}

type EventBus struct {
	mu sync.Mutex

	nextSubscriberID int64
	jobSequence      int64
	logSequences     map[string]int64
	jobSubscribers   map[int64]*jobSubscriber
	logSubscribers   map[int64]*logSubscriber
	logHistory       map[string][]JobLogEvent
}

type jobSubscriber struct {
	filter JobEventFilter
	ch     chan JobEvent
}

type logSubscriber struct {
	jobID string
	ch    chan JobLogEvent
}

func NewEventBus() *EventBus {
	return &EventBus{
		logSequences:   make(map[string]int64),
		jobSubscribers: make(map[int64]*jobSubscriber),
		logSubscribers: make(map[int64]*logSubscriber),
		logHistory:     make(map[string][]JobLogEvent),
	}
}

func (b *EventBus) PublishJobUpdated(ctx context.Context, job domain.Job) {
	if err := ctx.Err(); err != nil {
		return
	}

	b.mu.Lock()
	b.jobSequence++
	event := JobEvent{
		JobID:     job.ID,
		Job:       job,
		Status:    job.Status,
		Sequence:  b.jobSequence,
		EmittedAt: time.Now(),
	}
	subscribers := make([]chan JobEvent, 0, len(b.jobSubscribers))
	for _, sub := range b.jobSubscribers {
		if sub.filter.JobID == "" || sub.filter.JobID == job.ID {
			subscribers = append(subscribers, sub.ch)
		}
	}
	b.mu.Unlock()

	for _, ch := range subscribers {
		select {
		case ch <- event:
		default:
		}
	}
}

func (b *EventBus) PublishJobLog(ctx context.Context, jobID string, line string) {
	if err := ctx.Err(); err != nil {
		return
	}

	b.mu.Lock()
	b.logSequences[jobID]++
	event := JobLogEvent{
		JobID:     jobID,
		Line:      line,
		Sequence:  b.logSequences[jobID],
		EmittedAt: time.Now(),
	}
	history := append(b.logHistory[jobID], event)
	if len(history) > maxLogHistory {
		history = history[len(history)-maxLogHistory:]
	}
	b.logHistory[jobID] = history

	subscribers := make([]chan JobLogEvent, 0, len(b.logSubscribers))
	for _, sub := range b.logSubscribers {
		if sub.jobID == jobID {
			subscribers = append(subscribers, sub.ch)
		}
	}
	b.mu.Unlock()

	for _, ch := range subscribers {
		select {
		case ch <- event:
		default:
		}
	}
}

func (b *EventBus) SubscribeJobs(ctx context.Context, filter JobEventFilter) (<-chan JobEvent, func()) {
	ch := make(chan JobEvent, subscriberBufferSize)

	b.mu.Lock()
	id := b.nextIDLocked()
	b.jobSubscribers[id] = &jobSubscriber{filter: filter, ch: ch}
	b.mu.Unlock()

	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.jobSubscribers, id)
			close(ch)
			b.mu.Unlock()
		})
	}

	go func() {
		<-ctx.Done()
		unsubscribe()
	}()

	return ch, unsubscribe
}

func (b *EventBus) SubscribeJobLogs(ctx context.Context, jobID string, includeHistory bool) (<-chan JobLogEvent, func(), error) {
	ch := make(chan JobLogEvent, subscriberBufferSize+maxLogHistory)

	b.mu.Lock()
	if includeHistory {
		for _, event := range b.logHistory[jobID] {
			ch <- event
		}
	}
	id := b.nextIDLocked()
	b.logSubscribers[id] = &logSubscriber{jobID: jobID, ch: ch}
	b.mu.Unlock()

	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			b.mu.Lock()
			delete(b.logSubscribers, id)
			close(ch)
			b.mu.Unlock()
		})
	}

	go func() {
		<-ctx.Done()
		unsubscribe()
	}()

	return ch, unsubscribe, nil
}

func (b *EventBus) nextIDLocked() int64 {
	b.nextSubscriberID++
	return b.nextSubscriberID
}
