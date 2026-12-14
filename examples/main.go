package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/AhmedAshraf780/jober/handlers"
	queuemanager "github.com/AhmedAshraf780/jober/queue_manager"
	"github.com/AhmedAshraf780/jober/servers/grpc"
	httpServer "github.com/AhmedAshraf780/jober/servers/http"
	workermanager "github.com/AhmedAshraf780/jober/worker_manager"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	qm := queuemanager.New(ctx)
	wm := workermanager.New(ctx)
	hb := handlers.NewHeartBeatHandler(wm)

	hs := httpServer.NewHttpServer(qm, 3000, "localhost")
	gs := grpc.NewGrpcServer(wm, qm, hb, ":8000")

	var wg sync.WaitGroup
	wg.Add(4)

	// Both servers report a fatal startup error here so main can exit instead of
	// sitting on <-ctx.Done() while nothing is actually listening.
	errCh := make(chan error, 2)

	go func() {
		defer wg.Done()
		log.Println("HTTP server listening on :3000")
		if err := hs.Start(ctx); err != nil {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	}()

	go func() {
		defer wg.Done()
		log.Println("gRPC server listening on :8000")
		if err := gs.Start(ctx); err != nil {
			errCh <- fmt.Errorf("grpc server: %w", err)
		}
	}()

	// create job dispatcher
	jd := handlers.NewJobDispatcher(qm, wm)
	go jd.DispatchJobs(ctx, &wg)
	go hb.Beating(ctx, &wg)

	select {
	case <-ctx.Done():
		log.Println("signal received, shutting down")
	case err := <-errCh:
		log.Printf("fatal: %v", err)
		// Cancel the signal context so the other server and the dispatcher stop.
		stop()
	}

	wg.Wait()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := qm.Shutdown(shutdownCtx); err != nil {
		log.Printf("queue manager shutdown: %v", err)
	}
}
