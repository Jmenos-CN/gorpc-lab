package app

import (
	"context"
	"net"

	"google.golang.org/grpc"

	"gorpc-lab/internal/config"
	"gorpc-lab/internal/events"
	gorpcv1 "gorpc-lab/internal/gen/gorpc/v1"
	"gorpc-lab/internal/queue"
	"gorpc-lab/internal/repository"
	"gorpc-lab/internal/service"
	"gorpc-lab/internal/worker"
)

type Server struct {
	cfg       config.Config
	grpc      *grpc.Server
	listener  net.Listener
	worker    worker.WorkerPool
	serveDone chan error
}

func NewServer(cfg config.Config) *Server {
	return &Server{cfg: cfg}
}

func (s *Server) Start(ctx context.Context) error {
	if err := s.cfg.Validate(); err != nil {
		return err
	}

	listener, err := net.Listen("tcp", s.cfg.GRPCAddr)
	if err != nil {
		return err
	}

	repo := repository.NewMemoryJobRepository()
	q := queue.NewMemoryJobQueue(s.cfg.QueueSize)
	controller := worker.NewJobController()
	eventBus := events.NewEventBus()
	pool := worker.NewPoolWithController(s.cfg.WorkerCount, repo, q, worker.NewExecutorRegistry(), eventBus, controller)
	if err := pool.Start(ctx); err != nil {
		_ = listener.Close()
		return err
	}

	grpcServer := grpc.NewServer()
	gorpcv1.RegisterJobServiceServer(grpcServer, service.NewJobService(repo, q, controller, eventBus, service.NewUUIDGenerator(), service.SystemClock{}))

	s.listener = listener
	s.worker = pool
	s.grpc = grpcServer
	s.serveDone = make(chan error, 1)
	go func() {
		err := grpcServer.Serve(listener)
		if err == grpc.ErrServerStopped {
			err = nil
		}
		s.serveDone <- err
	}()

	return nil
}

func (s *Server) Stop(ctx context.Context) error {
	if s.grpc != nil {
		s.grpc.GracefulStop()
	}
	if s.worker != nil {
		if err := s.worker.Stop(ctx); err != nil {
			return err
		}
	}
	if s.serveDone == nil {
		return nil
	}

	select {
	case err := <-s.serveDone:
		return err
	case <-ctx.Done():
		if s.grpc != nil {
			s.grpc.Stop()
		}
		return ctx.Err()
	}
}
