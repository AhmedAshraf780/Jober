package grpc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"

	"google.golang.org/grpc"

	"github.com/AhmedAshraf780/jober/handlers"
	"github.com/AhmedAshraf780/jober/proto"
	queuemanager "github.com/AhmedAshraf780/jober/queue_manager"
	"github.com/AhmedAshraf780/jober/types"
	workermanager "github.com/AhmedAshraf780/jober/worker_manager"
)

const (
	leaseTTLSeconds          = 30
	heartbeatIntervalSeconds = 10
)

type GrpcServer struct {
	proto.UnimplementedJoberServer
	server *grpc.Server
	Addr   string
	wm     *workermanager.Manager
	qm     *queuemanager.Manager
	hb     *handlers.HeartBeatHandler
}

func NewGrpcServer(wm *workermanager.Manager, qm *queuemanager.Manager, hb *handlers.HeartBeatHandler, addr string) *GrpcServer {
	s := &GrpcServer{
		server: grpc.NewServer(),
		Addr:   addr,
		wm:     wm,
		qm:     qm,
		hb:     hb,
	}
	proto.RegisterJoberServer(s.server, s)
	return s
}

func (s *GrpcServer) Start(ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		l, err := net.Listen("tcp", s.Addr)
		if err != nil {
			errCh <- err
			return
		}
		if err := s.server.Serve(l); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- err
		}
	}()
	select {
	case <-ctx.Done():
		s.Stop()
		return nil
	case err := <-errCh:
		return fmt.Errorf("gRPC server error %w", err)
	}
}

func (s *GrpcServer) Stop() {
	s.server.GracefulStop()
}

func (s *GrpcServer) Connect(stream grpc.BidiStreamingServer[proto.WorkerMessage, proto.ServerMessage]) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	reg := first.GetRegister()
	if reg == nil {
		return fmt.Errorf("first worker message must be Register")
	}

	w := types.NewWorker(reg.WorkerId, reg.Queues, int(reg.Concurrency))

	// The writer is the only goroutine allowed to call stream.Send.
	go writeLoop(stream, w)

	// Queue Registered before AddWorker so it is necessarily the first message.
	if err := w.SendRegistered(&proto.Registered{
		WorkerId:                 w.Worker_Id,
		AcceptedQueues:           w.Queues,
		Concurrency:              uint32(w.Concurrency),
		LeaseTtlSeconds:          leaseTTLSeconds,
		HeartbeatIntervalSeconds: heartbeatIntervalSeconds,
	}); err != nil {
		w.Close()
		return err
	}

	if err := s.wm.AddWorker(w); err != nil {
		w.Close()
		return fmt.Errorf("register worker %q: %w", reg.WorkerId, err)
	}

	defer func() {
		w.Close()
		_ = s.wm.RemoveWorker(w.Worker_Id)
	}()

	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}

		switch m := msg.Message.(type) {
		case *proto.WorkerMessage_Ack:
			if err := s.qm.Ack(m.Ack.JobId, m.Ack.LeaseId, 0); err != nil {
				log.Printf("ack %s: %v", m.Ack.JobId, err)
			}

		case *proto.WorkerMessage_Complete:
			if err := s.qm.Complete(m.Complete.JobId, m.Complete.LeaseId); err != nil {
				log.Printf("complete %s: %v", m.Complete.JobId, err)
				continue
			}
			s.wm.Release(w.Worker_Id)

		case *proto.WorkerMessage_Fail:
			if err := s.qm.Fail(m.Fail.JobId, m.Fail.LeaseId, m.Fail.Retryable); err != nil {
				log.Printf("fail %s: %v", m.Fail.JobId, err)
				continue
			}
			s.wm.Release(w.Worker_Id)

		case *proto.WorkerMessage_Reject:
			if err := s.qm.Fail(m.Reject.JobId, m.Reject.LeaseId, true); err != nil {
				log.Printf("reject %s: %v", m.Reject.JobId, err)
				continue
			}
			s.wm.Release(w.Worker_Id)

		case *proto.WorkerMessage_Heartbeat:
			if err := s.hb.ReceiveHeartBeat(w.Worker_Id); err != nil {
				log.Printf("HeartBeat error %v", err)
				continue
			}
		}
	}
}

// writeLoop owns the send side of the stream.
func writeLoop(stream grpc.BidiStreamingServer[proto.WorkerMessage, proto.ServerMessage], w *types.Worker) {
	for {
		select {
		case <-stream.Context().Done():
			return
		case <-w.Done():
			return
		case msg := <-w.Outbox:
			if err := stream.Send(msg); err != nil {
				log.Printf("send to worker %s: %v", w.Worker_Id, err)
				w.Close()
				return
			}
		}
	}
}
