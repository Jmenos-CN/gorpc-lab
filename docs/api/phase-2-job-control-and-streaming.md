# Phase 2 Job Control And Streaming API Design

## 1. Phase Goal

Phase 2 extends the Phase 1 Job Runner with task control and streaming observation.

Phase 2 must add:

- Cancel pending jobs.
- Cancel running jobs.
- Timeout running jobs.
- Stream logs for one job.
- Watch job status events.
- Release stream subscriptions when clients disconnect.

Phase 2 must not add:

- Redis
- MySQL or PostgreSQL
- Prometheus
- grpc-gateway
- CLI client
- auth interceptors
- distributed workers

## 2. API Surface

Phase 2 extends the existing `JobService`.

```proto
service JobService {
  rpc SubmitJob(SubmitJobRequest) returns (SubmitJobResponse);
  rpc GetJob(GetJobRequest) returns (GetJobResponse);
  rpc ListJobs(ListJobsRequest) returns (ListJobsResponse);

  rpc CancelJob(CancelJobRequest) returns (CancelJobResponse);
  rpc StreamJobLogs(StreamJobLogsRequest) returns (stream JobLogEvent);
  rpc WatchJobs(WatchJobsRequest) returns (stream JobEvent);
}
```

Phase 2 does not add client streaming or bidirectional streaming. Those remain later-stage features.

## 3. Proto Changes

Target file:

```text
api/proto/gorpc/v1/job.proto
```

### 3.1 `SubmitJobRequest`

Phase 2 adds timeout support to submitted jobs:

```proto
message SubmitJobRequest {
  JobType type = 1;
  string payload = 2;
  int32 timeout_seconds = 3;
}
```

Validation:

- `timeout_seconds == 0` means no explicit job timeout.
- `timeout_seconds < 0` returns `InvalidArgument`.
- `timeout_seconds > 3600` returns `InvalidArgument`.

The one-hour cap is intentional for the in-memory runner. It prevents tests and manual calls from creating extremely long-running jobs.

### 3.2 `Job`

Phase 2 adds timeout metadata:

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
  int32 timeout_seconds = 11;
}
```

Existing field numbers must not change.

### 3.3 `CancelJob`

```proto
message CancelJobRequest {
  string id = 1;
  string reason = 2;
}

message CancelJobResponse {
  Job job = 1;
}
```

Behavior:

- Canceling a `PENDING` job changes status to `JOB_STATUS_CANCELED`.
- Canceling a `RUNNING` job cancels the job context and changes status to `JOB_STATUS_CANCELED`.
- Canceling a terminal job returns `FailedPrecondition`.
- Canceling an unknown job returns `NotFound`.
- Empty `reason` is allowed.
- The cancellation reason is stored in `Job.error` as a human-readable message.

### 3.4 `StreamJobLogs`

```proto
message StreamJobLogsRequest {
  string id = 1;
  bool include_history = 2;
}

message JobLogEvent {
  string job_id = 1;
  string line = 2;
  int64 sequence = 3;
  int64 emitted_at_unix_ms = 4;
}
```

Behavior:

- Streams log events for one job.
- If `include_history` is true, the server sends buffered log lines first.
- After history is sent, new log events are streamed until the job reaches a terminal state or the client disconnects.
- Unknown job ID returns `NotFound`.
- Empty job ID returns `InvalidArgument`.

Log history policy:

- Phase 2 keeps log history in memory only.
- Each job keeps at most 200 log events.
- If more than 200 log events are produced, the oldest events are dropped.
- Log sequence numbers remain monotonic even when old history is dropped.

### 3.5 `WatchJobs`

```proto
message WatchJobsRequest {
  string job_id = 1;
  bool include_existing = 2;
}

message JobEvent {
  string job_id = 1;
  JobStatus status = 2;
  Job job = 3;
  int64 sequence = 4;
  int64 emitted_at_unix_ms = 5;
}
```

Behavior:

- If `job_id` is empty, the stream watches all job status events.
- If `job_id` is set, the stream watches only that job.
- If `include_existing` is true and `job_id` is set, the current job snapshot is emitted first.
- If `include_existing` is true and `job_id` is empty, current job snapshots are emitted first in repository list order.
- The stream exits when the client context is canceled.

Unknown job behavior:

- If `job_id` is set and the job does not exist, return `NotFound`.

## 4. Job Status Semantics

Phase 2 uses these statuses:

```text
PENDING
RUNNING
SUCCEEDED
FAILED
CANCELED
TIMEOUT
```

Valid transitions:

```text
PENDING -> RUNNING
PENDING -> CANCELED
RUNNING -> SUCCEEDED
RUNNING -> FAILED
RUNNING -> CANCELED
RUNNING -> TIMEOUT
```

Invalid transitions:

```text
SUCCEEDED -> any status
FAILED -> any status
CANCELED -> any status
TIMEOUT -> any status
PENDING -> SUCCEEDED
PENDING -> FAILED
PENDING -> TIMEOUT
```

Terminal statuses:

```text
SUCCEEDED
FAILED
CANCELED
TIMEOUT
```

## 5. Error Mapping

| Case | gRPC Code |
| --- | --- |
| Empty job ID | `InvalidArgument` |
| Unknown job ID | `NotFound` |
| Cancel terminal job | `FailedPrecondition` |
| Negative timeout | `InvalidArgument` |
| Timeout greater than 3600 seconds | `InvalidArgument` |
| Stream unknown job logs | `NotFound` |
| Watch unknown job | `NotFound` |
| Event subscriber buffer full and cannot recover | `ResourceExhausted` |
| Server is shutting down | `Unavailable` |
| Internal repository failure | `Internal` |

Client stream cancellation is not a server error. The server should exit the handler when `stream.Context().Done()` is closed.

## 6. Core Type Changes

## 6.1 `internal/domain.Job`

Add:

```go
Timeout time.Duration
```

Responsibility:

- Preserve timeout requested at submission.
- Let worker create a per-job execution context.

## 6.2 `internal/domain` Errors

Add:

```go
var (
    ErrJobAlreadyTerminal = errors.New("job is already terminal")
    ErrInvalidTimeout     = errors.New("invalid job timeout")
)
```

Error mapping:

- `ErrJobAlreadyTerminal` maps to `FailedPrecondition`.
- `ErrInvalidTimeout` maps to `InvalidArgument`.

## 6.3 `internal/worker.JobController`

New file:

```text
internal/worker/controller.go
```

Responsibility:

- Track cancel functions for running jobs.
- Allow service layer to cancel a running job without knowing worker internals.

Interface:

```go
type JobController interface {
    Register(jobID string, cancel context.CancelFunc)
    Cancel(jobID string) bool
    Unregister(jobID string)
}
```

Behavior:

- `Register` stores the cancel function for a running job.
- `Cancel` calls the cancel function and returns true if a running job was found.
- `Unregister` removes the job after execution finishes.
- All methods are concurrency-safe.

## 6.4 `internal/worker.Pool`

Changes:

- Create a per-job context before executing a job.
- If `job.Timeout > 0`, wrap the job context with `context.WithTimeout`.
- Register running jobs with `JobController`.
- Unregister jobs after execution finishes.
- If execution returns `context.Canceled`, mark job as `CANCELED`.
- If execution returns `context.DeadlineExceeded`, mark job as `TIMEOUT`.
- Publish status events after each state change.
- Publish log events for executor-level log lines.

Important rule:

- `Stop(ctx)` still waits for running jobs when the shutdown context has time.
- A normal graceful stop should not mark jobs as canceled.

## 6.5 `internal/worker.EventPublisher`

Current Phase 1 interface:

```go
type EventPublisher interface {
    PublishJobUpdated(ctx context.Context, job domain.Job)
    PublishJobLog(ctx context.Context, jobID string, line string)
}
```

Phase 2 keeps this interface but replaces `NoopEventPublisher` with an in-memory event bus implementation.

## 6.6 `internal/events.EventBus`

New package:

```text
internal/events
```

Types:

```go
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
```

Interface:

```go
type EventBus interface {
    worker.EventPublisher
    SubscribeJobs(ctx context.Context, filter JobEventFilter) (<-chan JobEvent, func())
    SubscribeJobLogs(ctx context.Context, jobID string, includeHistory bool) (<-chan JobLogEvent, func(), error)
}
```

Filter:

```go
type JobEventFilter struct {
    JobID           string
    IncludeExisting bool
}
```

Behavior:

- Publish methods must never block workers indefinitely.
- Each subscriber gets a buffered channel of size 64.
- If a subscriber channel is full, Phase 2 drops the event for that subscriber and keeps the worker moving.
- `unsubscribe` must be safe to call multiple times.
- Subscriber channels close when the context is canceled or unsubscribe is called.

## 6.7 Log History Store

The event bus owns in-memory log history.

Behavior:

- Keep max 200 log events per job.
- Assign sequence numbers per job.
- Return history in ascending sequence order.
- Do not persist logs across server restart.

## 6.8 `internal/service.JobService`

Add dependencies:

```go
type JobService struct {
    repo       repository.JobRepository
    queue      queue.JobQueue
    controller worker.JobController
    events     events.EventBus
    idgen      IDGenerator
    clock      Clock
}
```

New responsibilities:

- Validate timeout on submit.
- Store timeout on created jobs.
- Implement `CancelJob`.
- Implement `StreamJobLogs`.
- Implement `WatchJobs`.
- Map new domain errors to gRPC status codes.

## 7. RPC Behavior Details

## 7.1 `SubmitJob`

Additional Phase 2 validation:

- Reject `timeout_seconds < 0`.
- Reject `timeout_seconds > 3600`.
- Store timeout as `time.Duration`.

Expected status:

- New jobs still start as `PENDING`.

## 7.2 `CancelJob`

Algorithm:

```text
1. Validate job ID.
2. Load job from repository.
3. If job is terminal, return FailedPrecondition.
4. If job is PENDING:
   - transition to CANCELED
   - set error message from reason or default message
   - update repository
   - publish job event
   - return job
5. If job is RUNNING:
   - call JobController.Cancel(jobID)
   - if running cancel function exists, worker will mark final status
   - if running cancel function does not exist, reload job and decide based on current status
   - return latest known job
```

Race handling:

- A running job may finish between `Get` and `Cancel`.
- If the job becomes terminal during cancel, return the terminal job if it is already stored.
- Do not overwrite `SUCCEEDED` with `CANCELED`.

## 7.3 `StreamJobLogs`

Algorithm:

```text
1. Validate job ID.
2. Confirm job exists.
3. Subscribe to log events for the job.
4. Send history if requested.
5. Send new log events until:
   - client context is canceled
   - subscription closes
   - job reaches terminal state and no buffered log events remain
```

Expected executor logs:

- `ECHO`: one log line before success.
- `SLEEP`: one log line before sleep and one log line after sleep.
- `FAIL`: one log line before failure.

## 7.4 `WatchJobs`

Algorithm:

```text
1. If job_id is set, confirm job exists.
2. Subscribe to job events with optional job filter.
3. If include_existing is true, emit current snapshot first.
4. Send future events until client context is canceled.
```

Event ordering:

- Events from one job must be ordered by sequence.
- Events across different jobs do not require global ordering.

## 8. Required Tests

## 8.1 Domain Tests

- `PENDING -> CANCELED` is valid.
- `RUNNING -> CANCELED` is valid.
- `RUNNING -> TIMEOUT` is valid.
- `SUCCEEDED -> CANCELED` is invalid.
- `FAILED -> TIMEOUT` is invalid.

## 8.2 Job Controller Tests

- Register then cancel returns true.
- Cancel unknown job returns false.
- Unregister removes cancel function.
- Concurrent register/cancel/unregister does not race.

## 8.3 Event Bus Tests

- Subscriber receives published job event.
- Job filter only receives matching job ID.
- Log subscriber receives history when requested.
- Log history is capped at 200 events.
- Unsubscribe closes subscriber channel.
- Canceled context removes subscriber.
- Full subscriber buffer does not block publisher.

## 8.4 Worker Tests

- Pending job canceled before execution becomes `CANCELED`.
- Running sleep job canceled during execution becomes `CANCELED`.
- Sleep job exceeding timeout becomes `TIMEOUT`.
- Successful job publishes `RUNNING` then `SUCCEEDED` events.
- Failed job publishes `RUNNING` then `FAILED` events.
- Graceful stop still allows running sleep job to finish when shutdown context has enough time.

## 8.5 gRPC Integration Tests

- `CancelJob` cancels pending job.
- `CancelJob` cancels running sleep job.
- `CancelJob` for unknown ID returns `NotFound`.
- `CancelJob` for succeeded job returns `FailedPrecondition`.
- `SubmitJob` with negative timeout returns `InvalidArgument`.
- `SubmitJob` with timeout greater than 3600 returns `InvalidArgument`.
- `StreamJobLogs` receives log events for `ECHO`.
- `StreamJobLogs` unknown job returns `NotFound`.
- `WatchJobs` receives `RUNNING` then terminal status.
- Canceling a stream client context releases the server handler.

## 8.6 Race And Leak Checks

Run after Phase 2 implementation:

```powershell
go test ./...
go test -race ./...
```

Streaming tests must use context deadlines so a broken implementation fails quickly instead of hanging.

## 9. Apifox Test Design

Phase 2 Apifox checks after automated tests pass:

### Case 1: Cancel Pending Job

```text
1. Stop or pause workers by running a test server with worker_count = 0 is not allowed in production config.
2. Use a full queue or controlled test mode only if exposed by test binary.
3. Prefer automated integration test for pending cancellation.
```

Manual Apifox focus should be running cancellation instead of pending cancellation.

### Case 2: Cancel Running Sleep Job

```text
1. SubmitJob: type = JOB_TYPE_SLEEP, payload = "10s"
2. Copy returned job.id
3. Call CancelJob with the copied id
4. Call GetJob until status is JOB_STATUS_CANCELED
```

### Case 3: Timeout

```text
1. SubmitJob: type = JOB_TYPE_SLEEP, payload = "5s", timeout_seconds = 1
2. Call GetJob until status is JOB_STATUS_TIMEOUT
```

### Case 4: Stream Logs

```text
1. SubmitJob: type = JOB_TYPE_SLEEP, payload = "3s"
2. Call StreamJobLogs with id and include_history = true
3. Verify log lines arrive before stream closes
```

### Case 5: Watch Jobs

```text
1. Start WatchJobs with include_existing = true
2. SubmitJob from another Apifox tab
3. Verify status events arrive
```

## 10. Review Risks

Review these before implementing Phase 2:

- Pending cancellation is hard with the current queue because queued job IDs cannot be removed from the channel. The worker must skip jobs already marked `CANCELED`.
- Running cancellation must not overwrite a job that already finished successfully.
- Stream handlers must exit on client disconnect.
- Event publishing must not block worker execution.
- Log history must have a clear memory cap.
- Timeout should be owned by the worker execution context, not by the service layer.
- Graceful shutdown must remain distinct from job cancellation.
- The event bus should be internal and replaceable; do not expose it through domain types.

## 11. Self-Review

Coverage:

- `CancelJob`, `StreamJobLogs`, and `WatchJobs` are specified.
- Timeout behavior is specified through `SubmitJobRequest.timeout_seconds`.
- Domain, worker, service, event bus, and controller changes are specified.
- Correct, error, boundary, race, Apifox, and review checks are specified.

Placeholder scan:

- No unresolved placeholder markers are present.

Type consistency:

- RPC names match the planned Phase 2 API.
- Status names match Phase 1 enum names plus reserved Phase 2 statuses.
- Error mappings use standard gRPC status codes.
