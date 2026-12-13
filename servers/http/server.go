package http

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	queuemanager "github.com/AhmedAshraf780/jober/queue_manager"
)

type HttpServer struct {
	PORT    int
	ADDR    string
	handler *http.ServeMux
	srv     *http.Server
	qm      *queuemanager.Manager
}

func NewHttpServer(qm *queuemanager.Manager, port int, addr string) *HttpServer {
	hs := &HttpServer{
		PORT:    port,
		ADDR:    addr,
		handler: http.NewServeMux(),
		qm:      qm,
	}
	hs.srv = &http.Server{Addr: fmt.Sprintf("%s:%d", hs.ADDR, hs.PORT), Handler: hs.handler}
	hs.RegisterRoutes()
	return hs
}

func (hs *HttpServer) Start(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		log.Println("Server is running...")

		if err := hs.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()
	select {
	case <-ctx.Done():
		return hs.ShutDown(ctx)
	case err := <-errCh:
		return fmt.Errorf("Server Error %w", err)
	}
}

func (hs *HttpServer) ShutDown(ctx context.Context) error {
	shutdownctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	log.Printf("Shutdowning HTTP SERVER...")
	if err := hs.srv.Shutdown(shutdownctx); err != nil {
		return fmt.Errorf("Shutdown the server failed")
	}
	return nil
}

func (hs *HttpServer) RegisterRoutes() {
	hs.handler.HandleFunc("POST /jobs/", hs.publishJob)
	hs.handler.HandleFunc("GET /jobs/{$}", hs.getAllJobs)
	hs.handler.HandleFunc("GET /jobs/{job_id}", hs.getJobById)
	hs.handler.HandleFunc("DELETE /jobs/{job_id}", hs.cancelJobById)
}
