package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"gorpc-lab/internal/app"
	"gorpc-lab/internal/config"
)

func main() {
	cfg := config.Default()
	server := app.NewServer(cfg)

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	if err := server.Start(ctx); err != nil {
		log.Fatalf("start server: %v", err)
	}
	log.Printf("gorpc server listening on %s", cfg.GRPCAddr)

	<-ctx.Done()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Stop(shutdownCtx); err != nil {
		log.Fatalf("stop server: %v", err)
	}
}
