package config

import "errors"

type Config struct {
	GRPCAddr    string
	WorkerCount int
	QueueSize   int
}

func Default() Config {
	return Config{
		GRPCAddr:    "127.0.0.1:9090",
		WorkerCount: 4,
		QueueSize:   100,
	}
}

func (c Config) Validate() error {
	if c.GRPCAddr == "" {
		return errors.New("grpc address is required")
	}
	if c.WorkerCount <= 0 {
		return errors.New("worker count must be greater than zero")
	}
	if c.QueueSize <= 0 {
		return errors.New("queue size must be greater than zero")
	}
	return nil
}
