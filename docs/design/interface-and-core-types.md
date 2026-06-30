# GoRPC Lab Interface And Core Type Design

## 1. Design Goal

This document defines the first stable API and core type boundaries for GoRPC Lab.

The project starts as a single-process gRPC Job Runner:

- Clients submit jobs through gRPC.
- Jobs are persisted in an in-memory repository.
- Jobs are pushed into an in-memory queue.
- A fixed-size worker pool executes jobs.
- Clients query job state through gRPC.

The design deliberately avoids Redis, MySQL, PostgreSQL, Prometheus, grpc-gateway, and distributed workers in the first implementation. The first implementation should prove the core Go/gRPC model before adding middleware.

## 2. First Implementation Scope

Phase 1 must implement:

- `SubmitJob`
- `GetJob`
- `ListJobs`
- `ECHO`, `SLEEP`, and `FAIL` job executors
- in-memory repository
- in-memory queue
- worker pool
- status transition validation
- no-op event publisher for future streaming support
- graceful worker pool stop boundary

Phase 1 must not implement:

- `CancelJob`
- `StreamJobLogs`
- `WatchJobs`
- database persistence
- Redis queue
- auth
- metrics
- HTTP gateway

## 3. gRPC API Design

### 3.1 Proto File

Target file:

```text
api/proto/gorpc/v1/job.proto
```

### 3.2 Service Definition

Phase 1 service:

```proto
syntax = "proto3";

package gorpc.v1;

option go_package = "gorpc-lab/internal/gen/gorpc/v1;gorpcv1";

service JobService {
  rpc SubmitJob(SubmitJobRequest) returns (SubmitJobResponse);
  rpc GetJob(GetJobRequest) returns (GetJobResponse);
  rpc ListJobs(ListJobsRequest) returns (ListJobsResponse);
}
```

Phase 2 will extend the same service with:

```proto
rpc CancelJob(CancelJobRequest) returns (CancelJobResponse);
rpc StreamJobLogs(StreamJobLogsRequest) returns (stream JobLogEvent);
rpc WatchJobs(WatchJobsRequest) returns (stream JobEvent);
```

These Phase 2 APIs should not be added until Phase 1 is tested and reviewed.

### 3.3 Enums

```proto
enum JobType {
  JOB_TYPE_UNSPECIFIED = 0;
  JOB_TYPE_ECHO = 1;
  JOB_TYPE_SLEEP = 2;
  JOB_TYPE_FAIL = 3;
}

enum JobStatus {
  JOB_STATUS_UNSPECIFIED = 0;
  JOB_STATUS_PENDING = 1;
  JOB_STATUS_RUNNING = 2;
  JOB_STATUS_SUCCEEDED = 3;
  JOB_STATUS_FAILED = 4;
  JOB_STATUS_CANCELED = 5;
  JOB_STATUS_TIMEOUT = 6;
}
```

Phase 1 uses only:

- `PENDING`
- `RUNNING`
- `SUCCEEDED`
- `FAILED`

`CANCELED` and `TIMEOUT` are reserved for Phase 2 so the enum will not need a breaking change.

### 3.4 Messages

```proto
message Job {
  string id = 1;
  JobType type = 2;
  JobStatus status = 3;
  string payload = 4;
  string result = 5;
  string error = 6;
  int32 attempt = 7;
  int64 created_at_unix_ms = 8;
  int64 started_at_unix_ms = 9;
  int64 finished_at_unix_ms = 10;
}

message SubmitJobRequest {
  JobType type = 1;
  string payload = 2;
}

message SubmitJobResponse {
  Job job = 1;
}

message GetJobRequest {
  string id = 1;
}

message GetJobResponse {
  Job job = 1;
}

message ListJobsRequest {
  int32 page_size = 1;
  string page_token = 2;
}

message ListJobsResponse {
  repeated Job jobs = 1;
  string next_page_token = 2;
}
```

### 3.5 gRPC Error Mapping

Phase 1 error mapping:

| Case | gRPC Code |
| --- | --- |
| Empty job ID | `InvalidArgument` |
| Unknown job ID | `NotFound` |
| Unspecified job type | `InvalidArgument` |
| Unsupported job type | `InvalidArgument` |
| Empty payload for `ECHO` | `InvalidArgument` |
| Invalid `SLEEP` payload | `InvalidArgument` |
| Queue full | `ResourceExhausted` |
| Repository write failure | `Internal` |
| Worker pool stopped | `Unavailable` |

## 4. Core Package And Type Design

## 4.1 `internal/domain`

### `Job`

File:

```text
internal/domain/job.go
```

Responsibility:

- Own the canonical in-process job model.
- Avoid depending on protobuf generated types.
- Hold state needed by repository, queue, and worker.

Fields:

```go
type Job struct {
    ID         string
    Type       JobType
    Status     JobStatus
    Payload    string
    Result     string
    Error      string
    Attempt    int
    CreatedAt  time.Time
    StartedAt  time.Time
    FinishedAt time.Time
}
```

### `JobType`

Responsibility:

- Represent supported executor types inside the domain.

Values:

```go
type JobType string

const (
    JobTypeEcho  JobType = "echo"
    JobTypeSleep JobType = "sleep"
    JobTypeFail  JobType = "fail"
)
```

### `JobStatus`

Responsibility:

- Represent job lifecycle state.
- Provide transition validation.

Values:

```go
type JobStatus string

const (
    JobStatusPending   JobStatus = "pending"
    JobStatusRunning   JobStatus = "running"
    JobStatusSucceeded JobStatus = "succeeded"
    JobStatusFailed    JobStatus = "failed"
    JobStatusCanceled  JobStatus = "canceled"
    JobStatusTimeout   JobStatus = "timeout"
)
```

Phase 1 valid transitions:

```text
PENDING -> RUNNING
RUNNING -> SUCCEEDED
RUNNING -> FAILED
```

Reserved for Phase 2:

```text
PENDING -> CANCELED
RUNNING -> CANCELED
RUNNING -> TIMEOUT
```

Required functions:

```go
func CanTransition(from JobStatus, to JobStatus) bool
func (j *Job) TransitionTo(status JobStatus, now time.Time) error
func (j Job) IsTerminal() bool
```

### `errors.go`

File:

```text
internal/domain/errors.go
```

Responsibility:

- Define domain-level sentinel errors.
- Keep gRPC status mapping out of the domain package.

Required errors:

```go
var (
    ErrJobNotFound       = errors.New("job not found")
    ErrInvalidJobType    = errors.New("invalid job type")
    ErrInvalidJobPayload = errors.New("invalid job payload")
    ErrInvalidTransition = errors.New("invalid job status transition")
    ErrQueueFull         = errors.New("job queue is full")
    ErrWorkerPoolStopped = errors.New("worker pool stopped")
)
```

## 4.2 `internal/repository`

### `JobRepository`

File:

```text
internal/repository/job_repository.go
```

Responsibility:

- Provide storage boundary for jobs.
- Allow Phase 1 memory storage and later SQLite/PostgreSQL implementations.

Interface:

```go
type JobRepository interface {
    Create(ctx context.Context, job domain.Job) error
    Get(ctx context.Context, id string) (domain.Job, error)
    Update(ctx context.Context, job domain.Job) error
    List(ctx context.Context, query ListJobsQuery) (ListJobsResult, error)
}
```

Supporting types:

```go
type ListJobsQuery struct {
    PageSize  int
    PageToken string
}

type ListJobsResult struct {
    Jobs          []domain.Job
    NextPageToken string
}
```

Phase 1 pagination rule:

- `PageSize <= 0` uses default page size `20`.
- `PageSize > 100` is capped to `100`.
- `PageToken` can be a simple offset string in memory implementation.

### `MemoryJobRepository`

File:

```text
internal/repository/memory_job_repository.go
```

Responsibility:

- Thread-safe in-memory job storage.
- Preserve insertion order for deterministic listing.

Fields:

```go
type MemoryJobRepository struct {
    mu    sync.RWMutex
    jobs  map[string]domain.Job
    order []string
}
```

Required behavior:

- `Create` fails if ID already exists.
- `Get` returns `domain.ErrJobNotFound` for unknown ID.
- `Update` returns `domain.ErrJobNotFound` for unknown ID.
- `List` returns jobs in creation order.
- Returned jobs must be value copies.

## 4.3 `internal/queue`

### `JobQueue`

File:

```text
internal/queue/job_queue.go
```

Responsibility:

- Decouple submission from worker execution.
- Allow later replacement by Redis or durable queue without changing service code.

Interface:

```go
type JobQueue interface {
    Enqueue(ctx context.Context, jobID string) error
    Dequeue(ctx context.Context) (string, error)
    Len() int
    Close() error
}
```

Behavior:

- `Enqueue` returns `domain.ErrQueueFull` when capacity is reached.
- `Dequeue` respects context cancellation.
- `Close` unblocks waiting workers.
- After `Close`, `Enqueue` returns `domain.ErrWorkerPoolStopped`.

### `MemoryJobQueue`

File:

```text
internal/queue/memory_job_queue.go
```

Responsibility:

- Channel-backed queue for Phase 1.

Fields:

```go
type MemoryJobQueue struct {
    ch     chan string
    closed atomic.Bool
}
```

Required behavior:

- Capacity is configured at construction.
- Enqueue is non-blocking when queue is full.
- Dequeue blocks until job ID, context cancellation, or close.

## 4.4 `internal/worker`

### `Executor`

File:

```text
internal/worker/executor.go
```

Responsibility:

- Execute one job.
- Keep job-type-specific behavior out of the worker pool.

Interface:

```go
type Executor interface {
    Execute(ctx context.Context, job domain.Job) (ExecutionResult, error)
}
```

Supporting type:

```go
type ExecutionResult struct {
    Output string
}
```

### `ExecutorRegistry`

Responsibility:

- Select executor by job type.

Interface:

```go
type ExecutorRegistry interface {
    Get(jobType domain.JobType) (Executor, error)
}
```

Required Phase 1 executors:

| Executor | Payload | Success Behavior | Error Behavior |
| --- | --- | --- | --- |
| `EchoExecutor` | non-empty string | returns payload as output | empty payload returns `ErrInvalidJobPayload` |
| `SleepExecutor` | duration string like `100ms` or `1s` | sleeps then returns `slept <duration>` | invalid duration returns `ErrInvalidJobPayload` |
| `FailExecutor` | any string | always fails | returns an execution error |

### `WorkerPool`

File:

```text
internal/worker/pool.go
```

Responsibility:

- Start fixed worker goroutines.
- Dequeue job IDs.
- Load jobs from repository.
- Mark jobs running.
- Execute jobs.
- Mark jobs succeeded or failed.
- Publish no-op job events for future Phase 2 streaming.
- Stop cleanly.

Interface:

```go
type WorkerPool interface {
    Start(ctx context.Context) error
    Stop(ctx context.Context) error
    Running() int
}
```

Concrete type:

```go
type Pool struct {
    workerCount int
    repo        repository.JobRepository
    queue       queue.JobQueue
    registry    ExecutorRegistry
    events      EventPublisher
}
```

Required behavior:

- `Start` starts exactly `workerCount` goroutines.
- `workerCount <= 0` is invalid.
- Workers stop when parent context is canceled.
- `Stop` closes the queue and waits for workers.
- If `Stop(ctx)` times out, it returns context error.
- Worker ignores unknown deleted jobs only if repository returns `ErrJobNotFound`; other repository errors should be logged and retried only in a later phase.

## 4.5 `internal/worker` Event Boundary

### `EventPublisher`

File:

```text
internal/worker/events.go
```

Responsibility:

- Provide a Phase 1 no-op extension point for Phase 2 streaming.
- Avoid rewriting worker status update code when adding `WatchJobs`.

Interface:

```go
type EventPublisher interface {
    PublishJobUpdated(ctx context.Context, job domain.Job)
    PublishJobLog(ctx context.Context, jobID string, line string)
}
```

Phase 1 implementation:

```go
type NoopEventPublisher struct{}
```

Behavior:

- Never blocks.
- Never returns errors.
- Safe to call from worker goroutines.

## 4.6 `internal/service`

### `JobService`

File:

```text
internal/service/job_service.go
```

Responsibility:

- Implement generated gRPC `JobServiceServer`.
- Validate gRPC requests.
- Convert proto request/response types to domain types.
- Submit jobs into repository and queue.
- Map domain errors to gRPC status codes.

Fields:

```go
type JobService struct {
    repo repository.JobRepository
    queue queue.JobQueue
    idgen IDGenerator
    clock Clock
}
```

### `IDGenerator`

Responsibility:

- Generate job IDs.
- Keep random/UUID logic testable.

Interface:

```go
type IDGenerator interface {
    NewID() string
}
```

Phase 1 implementation:

```text
UUIDGenerator
```

Tests can use:

```text
FixedIDGenerator
```

### `Clock`

Responsibility:

- Make timestamps deterministic in tests.

Interface:

```go
type Clock interface {
    Now() time.Time
}
```

Phase 1 implementation:

```text
SystemClock
```

Tests can use:

```text
FixedClock
```

### `SubmitJob`

Responsibilities:

- Validate `type`.
- Validate `payload`.
- Create domain job with status `PENDING`.
- Persist job.
- Enqueue job ID.
- Return created job.

Failure handling:

- If repository create succeeds but enqueue fails, mark job as `FAILED` with error `enqueue failed` or delete it.
- Phase 1 decision: mark job as `FAILED` because repository has no delete method and the failure is visible to the user.

### `GetJob`

Responsibilities:

- Validate ID.
- Load job.
- Return job.

### `ListJobs`

Responsibilities:

- Normalize pagination.
- Load jobs.
- Return jobs and next page token.

## 4.7 `internal/app`

### `Server`

File:

```text
internal/app/server.go
```

Responsibility:

- Compose repository, queue, worker pool, and gRPC service.
- Own process-level start and stop.

Fields:

```go
type Server struct {
    cfg        config.Config
    grpcServer *grpc.Server
    workerPool worker.WorkerPool
}
```

Required behavior:

- Start listener.
- Start worker pool.
- Register `JobService`.
- Stop accepting requests during shutdown.
- Stop worker pool with context timeout.
- Return startup and shutdown errors to caller.

## 4.8 `internal/config`

### `Config`

File:

```text
internal/config/config.go
```

Responsibility:

- Hold runtime configuration.
- Keep Phase 1 config small.

Fields:

```go
type Config struct {
    GRPCAddr    string
    WorkerCount int
    QueueSize   int
}
```

Defaults:

```text
GRPCAddr = "127.0.0.1:9090"
WorkerCount = 4
QueueSize = 100
```

Validation:

- `GRPCAddr` must not be empty.
- `WorkerCount` must be greater than 0.
- `QueueSize` must be greater than 0.

## 5. Phase 1 Dependency Flow

```text
cmd/gorpc-server
  -> internal/app.Server
      -> internal/config.Config
      -> internal/repository.MemoryJobRepository
      -> internal/queue.MemoryJobQueue
      -> internal/worker.Pool
          -> internal/worker.ExecutorRegistry
          -> internal/worker.NoopEventPublisher
      -> internal/service.JobService
          -> repository.JobRepository
          -> queue.JobQueue
          -> IDGenerator
          -> Clock
```

`domain` must not import any internal package.

`repository`, `queue`, and `worker` may import `domain`.

`service` may import `domain`, `repository`, `queue`, and generated proto code.

`app` may import all construction-time packages.

## 6. Required Phase 1 Test Targets

### Domain Tests

- `PENDING -> RUNNING` is valid.
- `RUNNING -> SUCCEEDED` is valid.
- `RUNNING -> FAILED` is valid.
- `PENDING -> SUCCEEDED` is invalid.
- Terminal jobs cannot transition again.

### Repository Tests

- Create then get job.
- Get unknown job returns `ErrJobNotFound`.
- Update existing job.
- Update unknown job returns `ErrJobNotFound`.
- List returns creation order.
- List with page size cap works.

### Queue Tests

- Enqueue then dequeue returns same job ID.
- Full queue returns `ErrQueueFull`.
- Dequeue respects context cancellation.
- Close unblocks dequeue.
- Enqueue after close returns `ErrWorkerPoolStopped`.

### Executor Tests

- Echo returns payload.
- Echo rejects empty payload.
- Sleep accepts valid duration.
- Sleep rejects invalid duration.
- Fail always returns error.

### Worker Tests

- Echo job eventually becomes `SUCCEEDED`.
- Fail job eventually becomes `FAILED`.
- Worker count 1 processes jobs sequentially.
- Stop closes queue and exits workers.

### gRPC Integration Tests

- Submit echo job returns job with `PENDING` or later status.
- Get submitted job returns same ID.
- List returns submitted job.
- Unknown job ID returns `NotFound`.
- Unsupported type returns `InvalidArgument`.
- Queue full returns `ResourceExhausted`.

## 7. Design Risks To Watch

- Do not let generated protobuf types leak into domain, repository, queue, or worker packages.
- Do not put executor switch logic inside the worker pool.
- Do not let event publishing block worker execution.
- Do not make the repository interface database-heavy before persistence exists.
- Do not make Apifox a substitute for automated tests.
- Do not add Phase 2 RPCs until Phase 1 tests pass and the design is reviewed.
