package service

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"gorpc-lab/internal/events"
	gorpcv1 "gorpc-lab/internal/gen/gorpc/v1"
	"gorpc-lab/internal/queue"
	"gorpc-lab/internal/repository"
	"gorpc-lab/internal/worker"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestJobServiceSubmitGetAndListEchoJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fixture := newServiceFixture(t, 10, true)
	defer fixture.close()

	submitResp, err := fixture.client.SubmitJob(ctx, &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_ECHO,
		Payload: "hello",
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	if submitResp.GetJob().GetId() == "" {
		t.Fatal("expected generated job id")
	}

	job := waitForProtoStatus(t, fixture.client, submitResp.GetJob().GetId(), gorpcv1.JobStatus_JOB_STATUS_SUCCEEDED)
	if job.GetResult() != "hello" {
		t.Fatalf("expected result hello, got %q", job.GetResult())
	}

	listResp, err := fixture.client.ListJobs(ctx, &gorpcv1.ListJobsRequest{PageSize: 10})
	if err != nil {
		t.Fatalf("list failed: %v", err)
	}
	if len(listResp.GetJobs()) != 1 || listResp.GetJobs()[0].GetId() != submitResp.GetJob().GetId() {
		t.Fatalf("unexpected list response: %+v", listResp.GetJobs())
	}
}

func TestJobServiceGetUnknownJobReturnsNotFound(t *testing.T) {
	fixture := newServiceFixture(t, 10, false)
	defer fixture.close()

	_, err := fixture.client.GetJob(context.Background(), &gorpcv1.GetJobRequest{Id: "missing"})

	assertCode(t, err, codes.NotFound)
}

func TestJobServiceRejectsInvalidSubmitRequests(t *testing.T) {
	fixture := newServiceFixture(t, 10, false)
	defer fixture.close()

	tests := []struct {
		name string
		req  *gorpcv1.SubmitJobRequest
	}{
		{name: "unspecified type", req: &gorpcv1.SubmitJobRequest{Type: gorpcv1.JobType_JOB_TYPE_UNSPECIFIED, Payload: "hello"}},
		{name: "empty echo payload", req: &gorpcv1.SubmitJobRequest{Type: gorpcv1.JobType_JOB_TYPE_ECHO}},
		{name: "invalid sleep payload", req: &gorpcv1.SubmitJobRequest{Type: gorpcv1.JobType_JOB_TYPE_SLEEP, Payload: "bad"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := fixture.client.SubmitJob(context.Background(), tt.req)
			assertCode(t, err, codes.InvalidArgument)
		})
	}
}

func TestJobServiceReturnsResourceExhaustedWhenQueueIsFull(t *testing.T) {
	fixture := newServiceFixture(t, 1, false)
	defer fixture.close()

	_, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_ECHO,
		Payload: "first",
	})
	if err != nil {
		t.Fatalf("first submit failed: %v", err)
	}

	_, err = fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_ECHO,
		Payload: "second",
	})

	assertCode(t, err, codes.ResourceExhausted)
}

func TestJobServiceCancelPendingJob(t *testing.T) {
	fixture := newServiceFixture(t, 10, false)
	defer fixture.close()

	submitResp, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_ECHO,
		Payload: "hello",
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	cancelResp, err := fixture.client.CancelJob(context.Background(), &gorpcv1.CancelJobRequest{
		Id:     submitResp.GetJob().GetId(),
		Reason: "not needed",
	})
	if err != nil {
		t.Fatalf("cancel failed: %v", err)
	}
	if cancelResp.GetJob().GetStatus() != gorpcv1.JobStatus_JOB_STATUS_CANCELED {
		t.Fatalf("expected canceled, got %s", cancelResp.GetJob().GetStatus())
	}
}

func TestJobServiceCancelRunningJob(t *testing.T) {
	fixture := newServiceFixture(t, 10, true)
	defer fixture.close()

	submitResp, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_SLEEP,
		Payload: "5s",
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	jobID := submitResp.GetJob().GetId()
	waitForProtoStatus(t, fixture.client, jobID, gorpcv1.JobStatus_JOB_STATUS_RUNNING)

	_, err = fixture.client.CancelJob(context.Background(), &gorpcv1.CancelJobRequest{Id: jobID})
	if err != nil {
		t.Fatalf("cancel failed: %v", err)
	}

	job := waitForProtoStatus(t, fixture.client, jobID, gorpcv1.JobStatus_JOB_STATUS_CANCELED)
	if job.GetError() == "" {
		t.Fatal("expected canceled job error")
	}
}

func TestJobServiceCancelTerminalJobReturnsFailedPrecondition(t *testing.T) {
	fixture := newServiceFixture(t, 10, true)
	defer fixture.close()

	submitResp, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_ECHO,
		Payload: "hello",
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	jobID := submitResp.GetJob().GetId()
	waitForProtoStatus(t, fixture.client, jobID, gorpcv1.JobStatus_JOB_STATUS_SUCCEEDED)

	_, err = fixture.client.CancelJob(context.Background(), &gorpcv1.CancelJobRequest{Id: jobID})

	assertCode(t, err, codes.FailedPrecondition)
}

func TestJobServiceRejectsInvalidTimeout(t *testing.T) {
	fixture := newServiceFixture(t, 10, false)
	defer fixture.close()

	tests := []struct {
		name    string
		timeout int32
	}{
		{name: "negative timeout", timeout: -1},
		{name: "too large timeout", timeout: 3601},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
				Type:           gorpcv1.JobType_JOB_TYPE_SLEEP,
				Payload:        "1s",
				TimeoutSeconds: tt.timeout,
			})
			assertCode(t, err, codes.InvalidArgument)
		})
	}
}

func TestJobServiceTimeoutJob(t *testing.T) {
	fixture := newServiceFixture(t, 10, true)
	defer fixture.close()

	submitResp, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:           gorpcv1.JobType_JOB_TYPE_SLEEP,
		Payload:        "2s",
		TimeoutSeconds: 1,
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}

	job := waitForProtoStatus(t, fixture.client, submitResp.GetJob().GetId(), gorpcv1.JobStatus_JOB_STATUS_TIMEOUT)
	if job.GetError() == "" {
		t.Fatal("expected timeout job error")
	}
}

func TestJobServiceStreamJobLogsReturnsHistory(t *testing.T) {
	fixture := newServiceFixture(t, 10, true)
	defer fixture.close()

	submitResp, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_ECHO,
		Payload: "hello",
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	jobID := submitResp.GetJob().GetId()
	waitForProtoStatus(t, fixture.client, jobID, gorpcv1.JobStatus_JOB_STATUS_SUCCEEDED)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	stream, err := fixture.client.StreamJobLogs(ctx, &gorpcv1.StreamJobLogsRequest{Id: jobID, IncludeHistory: true})
	if err != nil {
		t.Fatalf("stream logs failed: %v", err)
	}
	event, err := stream.Recv()
	if err != nil {
		t.Fatalf("receive log failed: %v", err)
	}
	if event.GetJobId() != jobID || event.GetLine() == "" {
		t.Fatalf("unexpected log event: %+v", event)
	}
}

func TestJobServiceStreamJobLogsClosesAfterTerminalHistory(t *testing.T) {
	fixture := newServiceFixture(t, 10, true)
	defer fixture.close()

	submitResp, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_ECHO,
		Payload: "hello",
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	jobID := submitResp.GetJob().GetId()
	waitForProtoStatus(t, fixture.client, jobID, gorpcv1.JobStatus_JOB_STATUS_SUCCEEDED)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	stream, err := fixture.client.StreamJobLogs(ctx, &gorpcv1.StreamJobLogsRequest{Id: jobID, IncludeHistory: true})
	if err != nil {
		t.Fatalf("stream logs failed: %v", err)
	}

	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return
		}
		if err != nil {
			t.Fatalf("expected EOF after terminal history, got %v", err)
		}
	}
}

func TestJobServiceStreamUnknownJobLogsReturnsNotFound(t *testing.T) {
	fixture := newServiceFixture(t, 10, false)
	defer fixture.close()

	stream, err := fixture.client.StreamJobLogs(context.Background(), &gorpcv1.StreamJobLogsRequest{Id: "missing"})
	if err != nil {
		t.Fatalf("stream creation failed: %v", err)
	}
	_, err = stream.Recv()

	assertCode(t, err, codes.NotFound)
}

func TestJobServiceWatchJobsReceivesStatusEvents(t *testing.T) {
	fixture := newServiceFixture(t, 10, true)
	defer fixture.close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	stream, err := fixture.client.WatchJobs(ctx, &gorpcv1.WatchJobsRequest{})
	if err != nil {
		t.Fatalf("watch jobs failed: %v", err)
	}
	time.Sleep(20 * time.Millisecond)

	submitResp, err := fixture.client.SubmitJob(context.Background(), &gorpcv1.SubmitJobRequest{
		Type:    gorpcv1.JobType_JOB_TYPE_ECHO,
		Payload: "hello",
	})
	if err != nil {
		t.Fatalf("submit failed: %v", err)
	}
	jobID := submitResp.GetJob().GetId()

	first, err := stream.Recv()
	if err != nil {
		t.Fatalf("receive first event failed: %v", err)
	}
	second, err := stream.Recv()
	if err != nil {
		t.Fatalf("receive second event failed: %v", err)
	}
	if first.GetJobId() != jobID || second.GetJobId() != jobID {
		t.Fatalf("expected events for %s, got %s and %s", jobID, first.GetJobId(), second.GetJobId())
	}
	if first.GetStatus() != gorpcv1.JobStatus_JOB_STATUS_RUNNING || second.GetStatus() != gorpcv1.JobStatus_JOB_STATUS_SUCCEEDED {
		t.Fatalf("expected running then succeeded, got %s then %s", first.GetStatus(), second.GetStatus())
	}
}

type serviceFixture struct {
	client gorpcv1.JobServiceClient
	conn   *grpc.ClientConn
	server *grpc.Server
	pool   worker.WorkerPool
}

func newServiceFixture(t *testing.T, queueSize int, startWorkers bool) *serviceFixture {
	t.Helper()

	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(queueSize)
	controller := worker.NewJobController()
	bus := events.NewEventBus()
	svc := NewJobService(repo, q, controller, bus, NewUUIDGenerator(), SystemClock{})
	grpcServer := grpc.NewServer()
	gorpcv1.RegisterJobServiceServer(grpcServer, svc)

	listener := bufconn.Listen(1024 * 1024)
	go func() {
		if err := grpcServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("serve failed: %v", err)
		}
	}()

	conn, err := grpc.NewClient(
		"passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return listener.Dial()
		}),
		grpc.WithInsecure(),
	)
	if err != nil {
		t.Fatalf("dial bufconn failed: %v", err)
	}

	pool := worker.NewPoolWithController(1, repo, q, worker.NewExecutorRegistry(), bus, controller)
	if startWorkers {
		if err := pool.Start(context.Background()); err != nil {
			t.Fatalf("start pool failed: %v", err)
		}
	}

	return &serviceFixture{
		client: gorpcv1.NewJobServiceClient(conn),
		conn:   conn,
		server: grpcServer,
		pool:   pool,
	}
}

func (f *serviceFixture) close() {
	_ = f.pool.Stop(context.Background())
	_ = f.conn.Close()
	f.server.Stop()
}

func waitForProtoStatus(t *testing.T, client gorpcv1.JobServiceClient, jobID string, status gorpcv1.JobStatus) *gorpcv1.Job {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.GetJob(context.Background(), &gorpcv1.GetJobRequest{Id: jobID})
		if err != nil {
			t.Fatalf("get job failed: %v", err)
		}
		if resp.GetJob().GetStatus() == status {
			return resp.GetJob()
		}
		time.Sleep(10 * time.Millisecond)
	}
	resp, err := client.GetJob(context.Background(), &gorpcv1.GetJobRequest{Id: jobID})
	if err != nil {
		t.Fatalf("get job after deadline failed: %v", err)
	}
	if resp.GetJob().GetStatus() == status {
		return resp.GetJob()
	}
	t.Fatalf("expected status %s, got %s", status, resp.GetJob().GetStatus())
	return nil
}

func assertCode(t *testing.T, err error, code codes.Code) {
	t.Helper()
	if status.Code(err) != code {
		t.Fatalf("expected code %s, got %s, err=%v", code, status.Code(err), err)
	}
}
