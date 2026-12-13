package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	queuemanager "github.com/AhmedAshraf780/jober/queue_manager"
	httpServer "github.com/AhmedAshraf780/jober/servers/http"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	qm := queuemanager.New(ctx)
	hs := httpServer.NewHttpServer(qm, 3000, "localhost")
	err := hs.Start(ctx)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if shutdownErr := qm.Shutdown(shutdownCtx); shutdownErr != nil {
		log.Printf("queue manager shutdown: %v", shutdownErr)
	}

	if err != nil {
		log.Printf("http server: %v", err)
	}
}
