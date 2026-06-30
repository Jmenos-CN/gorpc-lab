package service

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"gorpc-lab/internal/domain"
	"gorpc-lab/internal/events"
	gorpcv1 "gorpc-lab/internal/gen/gorpc/v1"
	"gorpc-lab/internal/queue"
	"gorpc-lab/internal/repository"
	"gorpc-lab/internal/worker"
)

type IDGenerator interface {
	NewID() string
}

type UUIDGenerator struct{}

func NewUUIDGenerator() UUIDGenerator {
	return UUIDGenerator{}
}

func (UUIDGenerator) NewID() string {
	return uuid.NewString()
}

type Clock interface {
	Now() time.Time
}

type SystemClock struct{}

func (SystemClock) Now() time.Time {
	return time.Now()
}

type JobService struct {
	gorpcv1.UnimplementedJobServiceServer

	repo       repository.JobRepository
	queue      queue.JobQueue
	controller worker.JobController
	events     *events.EventBus
	idgen      IDGenerator
	clock      Clock
}

func NewJobService(repo repository.JobRepository, queue queue.JobQueue, controller worker.JobController, eventBus *events.EventBus, idgen IDGenerator, clock Clock) *JobService {
	return &JobService{
		repo:       repo,
		queue:      queue,
		controller: controller,
		events:     eventBus,
		idgen:      idgen,
		clock:      clock,
	}
}

func (s *JobService) SubmitJob(ctx context.Context, req *gorpcv1.SubmitJobRequest) (*gorpcv1.SubmitJobResponse, error) {
	jobType, err := protoJobTypeToDomain(req.GetType())
	if err != nil {
		return nil, toStatusError(err)
	}
	if err := validatePayload(jobType, req.GetPayload()); err != nil {
		return nil, toStatusError(err)
	}
	timeout, err := validateTimeout(req.GetTimeoutSeconds())
	if err != nil {
		return nil, toStatusError(err)
	}

	job := domain.Job{
		ID:        s.idgen.NewID(),
		Type:      jobType,
		Status:    domain.JobStatusPending,
		Payload:   req.GetPayload(),
		Timeout:   timeout,
		CreatedAt: s.clock.Now(),
	}

	if err := s.repo.Create(ctx, job); err != nil {
		return nil, toStatusError(err)
	}
	if err := s.queue.Enqueue(ctx, job.ID); err != nil {
		job.Status = domain.JobStatusRunning
		_ = job.TransitionTo(domain.JobStatusFailed, s.clock.Now())
		job.Error = "enqueue failed: " + err.Error()
		_ = s.repo.Update(ctx, job)
		return nil, toStatusError(err)
	}

	return &gorpcv1.SubmitJobResponse{Job: domainJobToProto(job)}, nil
}

func (s *JobService) GetJob(ctx context.Context, req *gorpcv1.GetJobRequest) (*gorpcv1.GetJobResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}

	job, err := s.repo.Get(ctx, req.GetId())
	if err != nil {
		return nil, toStatusError(err)
	}
	return &gorpcv1.GetJobResponse{Job: domainJobToProto(job)}, nil
}

func (s *JobService) ListJobs(ctx context.Context, req *gorpcv1.ListJobsRequest) (*gorpcv1.ListJobsResponse, error) {
	result, err := s.repo.List(ctx, repository.ListJobsQuery{
		PageSize:  int(req.GetPageSize()),
		PageToken: req.GetPageToken(),
	})
	if err != nil {
		return nil, toStatusError(err)
	}

	jobs := make([]*gorpcv1.Job, 0, len(result.Jobs))
	for _, job := range result.Jobs {
		jobs = append(jobs, domainJobToProto(job))
	}
	return &gorpcv1.ListJobsResponse{
		Jobs:          jobs,
		NextPageToken: result.NextPageToken,
	}, nil
}

func (s *JobService) CancelJob(ctx context.Context, req *gorpcv1.CancelJobRequest) (*gorpcv1.CancelJobResponse, error) {
	if req.GetId() == "" {
		return nil, status.Error(codes.InvalidArgument, "job id is required")
	}

	job, err := s.repo.Get(ctx, req.GetId())
	if err != nil {
		return nil, toStatusError(err)
	}
	if job.IsTerminal() {
		return nil, toStatusError(domain.ErrJobAlreadyTerminal)
	}

	reason := req.GetReason()
	if reason == "" {
		reason = "job canceled"
	}

	switch job.Status {
	case domain.JobStatusPending:
		if err := job.TransitionTo(domain.JobStatusCanceled, s.clock.Now()); err != nil {
			return nil, toStatusError(err)
		}
		job.Error = reason
		if err := s.repo.Update(ctx, job); err != nil {
			return nil, toStatusError(err)
		}
		s.events.PublishJobUpdated(ctx, job)
		return &gorpcv1.CancelJobResponse{Job: domainJobToProto(job)}, nil
	case domain.JobStatusRunning:
		s.controller.Cancel(job.ID)
		latest, err := s.repo.Get(ctx, job.ID)
		if err != nil {
			return nil, toStatusError(err)
		}
		return &gorpcv1.CancelJobResponse{Job: domainJobToProto(latest)}, nil
	default:
		return nil, toStatusError(domain.ErrInvalidTransition)
	}
}

func (s *JobService) StreamJobLogs(req *gorpcv1.StreamJobLogsRequest, stream gorpcv1.JobService_StreamJobLogsServer) error {
	if req.GetId() == "" {
		return status.Error(codes.InvalidArgument, "job id is required")
	}
	if _, err := s.repo.Get(stream.Context(), req.GetId()); err != nil {
		return toStatusError(err)
	}

	ch, unsubscribe, err := s.events.SubscribeJobLogs(stream.Context(), req.GetId(), req.GetIncludeHistory())
	if err != nil {
		return toStatusError(err)
	}
	defer unsubscribe()

	for {
		select {
		case event, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(&gorpcv1.JobLogEvent{
				JobId:           event.JobID,
				Line:            event.Line,
				Sequence:        event.Sequence,
				EmittedAtUnixMs: event.EmittedAt.UnixMilli(),
			}); err != nil {
				return err
			}
			if s.jobIsTerminal(stream.Context(), req.GetId()) && len(ch) == 0 {
				return nil
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (s *JobService) jobIsTerminal(ctx context.Context, jobID string) bool {
	job, err := s.repo.Get(ctx, jobID)
	if err != nil {
		return false
	}
	return job.IsTerminal()
}

func (s *JobService) WatchJobs(req *gorpcv1.WatchJobsRequest, stream gorpcv1.JobService_WatchJobsServer) error {
	if req.GetJobId() != "" {
		if _, err := s.repo.Get(stream.Context(), req.GetJobId()); err != nil {
			return toStatusError(err)
		}
	}

	if req.GetIncludeExisting() {
		if err := s.sendExistingJobEvents(req, stream); err != nil {
			return err
		}
	}

	ch, unsubscribe := s.events.SubscribeJobs(stream.Context(), events.JobEventFilter{JobID: req.GetJobId()})
	defer unsubscribe()

	for {
		select {
		case event, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(jobEventToProto(event)); err != nil {
				return err
			}
		case <-stream.Context().Done():
			return nil
		}
	}
}

func (s *JobService) sendExistingJobEvents(req *gorpcv1.WatchJobsRequest, stream gorpcv1.JobService_WatchJobsServer) error {
	if req.GetJobId() != "" {
		job, err := s.repo.Get(stream.Context(), req.GetJobId())
		if err != nil {
			return toStatusError(err)
		}
		return stream.Send(&gorpcv1.JobEvent{
			JobId:           job.ID,
			Status:          domainJobStatusToProto(job.Status),
			Job:             domainJobToProto(job),
			EmittedAtUnixMs: s.clock.Now().UnixMilli(),
		})
	}

	result, err := s.repo.List(stream.Context(), repository.ListJobsQuery{PageSize: 100})
	if err != nil {
		return toStatusError(err)
	}
	for _, job := range result.Jobs {
		if err := stream.Send(&gorpcv1.JobEvent{
			JobId:           job.ID,
			Status:          domainJobStatusToProto(job.Status),
			Job:             domainJobToProto(job),
			EmittedAtUnixMs: s.clock.Now().UnixMilli(),
		}); err != nil {
			return err
		}
	}
	return nil
}

func validatePayload(jobType domain.JobType, payload string) error {
	switch jobType {
	case domain.JobTypeEcho:
		if payload == "" {
			return domain.ErrInvalidJobPayload
		}
	case domain.JobTypeSleep:
		if _, err := time.ParseDuration(payload); err != nil {
			return domain.ErrInvalidJobPayload
		}
	case domain.JobTypeFail:
		return nil
	default:
		return domain.ErrInvalidJobType
	}
	return nil
}

func validateTimeout(timeoutSeconds int32) (time.Duration, error) {
	if timeoutSeconds < 0 || timeoutSeconds > 3600 {
		return 0, domain.ErrInvalidTimeout
	}
	if timeoutSeconds == 0 {
		return 0, nil
	}
	return time.Duration(timeoutSeconds) * time.Second, nil
}

func protoJobTypeToDomain(jobType gorpcv1.JobType) (domain.JobType, error) {
	switch jobType {
	case gorpcv1.JobType_JOB_TYPE_ECHO:
		return domain.JobTypeEcho, nil
	case gorpcv1.JobType_JOB_TYPE_SLEEP:
		return domain.JobTypeSleep, nil
	case gorpcv1.JobType_JOB_TYPE_FAIL:
		return domain.JobTypeFail, nil
	default:
		return "", domain.ErrInvalidJobType
	}
}

func domainJobTypeToProto(jobType domain.JobType) gorpcv1.JobType {
	switch jobType {
	case domain.JobTypeEcho:
		return gorpcv1.JobType_JOB_TYPE_ECHO
	case domain.JobTypeSleep:
		return gorpcv1.JobType_JOB_TYPE_SLEEP
	case domain.JobTypeFail:
		return gorpcv1.JobType_JOB_TYPE_FAIL
	default:
		return gorpcv1.JobType_JOB_TYPE_UNSPECIFIED
	}
}

func domainJobStatusToProto(status domain.JobStatus) gorpcv1.JobStatus {
	switch status {
	case domain.JobStatusPending:
		return gorpcv1.JobStatus_JOB_STATUS_PENDING
	case domain.JobStatusRunning:
		return gorpcv1.JobStatus_JOB_STATUS_RUNNING
	case domain.JobStatusSucceeded:
		return gorpcv1.JobStatus_JOB_STATUS_SUCCEEDED
	case domain.JobStatusFailed:
		return gorpcv1.JobStatus_JOB_STATUS_FAILED
	case domain.JobStatusCanceled:
		return gorpcv1.JobStatus_JOB_STATUS_CANCELED
	case domain.JobStatusTimeout:
		return gorpcv1.JobStatus_JOB_STATUS_TIMEOUT
	default:
		return gorpcv1.JobStatus_JOB_STATUS_UNSPECIFIED
	}
}

func domainJobToProto(job domain.Job) *gorpcv1.Job {
	return &gorpcv1.Job{
		Id:               job.ID,
		Type:             domainJobTypeToProto(job.Type),
		Status:           domainJobStatusToProto(job.Status),
		Payload:          job.Payload,
		Result:           job.Result,
		Error:            job.Error,
		Attempt:          int32(job.Attempt),
		CreatedAtUnixMs:  unixMilli(job.CreatedAt),
		StartedAtUnixMs:  unixMilli(job.StartedAt),
		FinishedAtUnixMs: unixMilli(job.FinishedAt),
		TimeoutSeconds:   int32(job.Timeout / time.Second),
	}
}

func jobEventToProto(event events.JobEvent) *gorpcv1.JobEvent {
	return &gorpcv1.JobEvent{
		JobId:           event.JobID,
		Status:          domainJobStatusToProto(event.Status),
		Job:             domainJobToProto(event.Job),
		Sequence:        event.Sequence,
		EmittedAtUnixMs: event.EmittedAt.UnixMilli(),
	}
}

func unixMilli(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func toStatusError(err error) error {
	switch {
	case errors.Is(err, domain.ErrInvalidJobType), errors.Is(err, domain.ErrInvalidJobPayload):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrInvalidTimeout):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrJobNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrJobAlreadyTerminal):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, domain.ErrQueueFull):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, domain.ErrWorkerPoolStopped):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
