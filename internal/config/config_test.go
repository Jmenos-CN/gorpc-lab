package config

import "testing"

func TestDefaultConfigIsValid(t *testing.T) {
	cfg := Default()

	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config should be valid: %v", err)
	}
	if cfg.GRPCAddr == "" {
		t.Fatal("expected default grpc address")
	}
	if cfg.WorkerCount <= 0 {
		t.Fatalf("expected positive worker count, got %d", cfg.WorkerCount)
	}
	if cfg.QueueSize <= 0 {
		t.Fatalf("expected positive queue size, got %d", cfg.QueueSize)
	}
}

func TestConfigValidateRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
	}{
		{name: "empty grpc addr", cfg: Config{WorkerCount: 1, QueueSize: 1}},
		{name: "zero worker count", cfg: Config{GRPCAddr: "127.0.0.1:9090", QueueSize: 1}},
		{name: "zero queue size", cfg: Config{GRPCAddr: "127.0.0.1:9090", WorkerCount: 1}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.cfg.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}
