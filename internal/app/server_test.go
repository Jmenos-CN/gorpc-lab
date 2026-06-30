package app

import (
	"context"
	"testing"
	"time"

	"gorpc-lab/internal/config"
)

func TestServerStartRejectsInvalidListenAddress(t *testing.T) {
	server := NewServer(config.Config{
		GRPCAddr:    "bad-address",
		WorkerCount: 1,
		QueueSize:   1,
	})

	err := server.Start(context.Background())

	if err == nil {
		t.Fatal("expected start to fail")
	}
}

func TestServerStartsAndStops(t *testing.T) {
	server := NewServer(config.Config{
		GRPCAddr:    "127.0.0.1:0",
		WorkerCount: 1,
		QueueSize:   1,
	})

	if err := server.Start(context.Background()); err != nil {
		t.Fatalf("start failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := server.Stop(ctx); err != nil {
		t.Fatalf("stop failed: %v", err)
	}
}
