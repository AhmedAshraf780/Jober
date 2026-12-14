package tests_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/AhmedAshraf780/jober/handlers"
	"github.com/AhmedAshraf780/jober/proto"
	queuemanager "github.com/AhmedAshraf780/jober/queue_manager"
	grpcserver "github.com/AhmedAshraf780/jober/servers/grpc"
	"github.com/AhmedAshraf780/jober/types"
	workermanager "github.com/AhmedAshraf780/jober/worker_manager"
)

func freeTCPAddr(t *testing.T) string {
	t.Helper()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("close temp listener: %v", err)
	}
	return addr
}

func waitForTCP(t *testing.T, addr string) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("server at %s did not become ready: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestGrpcWorkerConnectDispatchAndComplete(t *testing.T) {
	// Real TCP connection over a real gRPC server, like an external worker would.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	addr := freeTCPAddr(t)

	qm := queuemanager.New(ctx)
	wm := workermanager.New(ctx)

	var dispatcherWG sync.WaitGroup
	jd := handlers.NewJobDispatcher(qm, wm)
	dispatcherWG.Add(1)
	go jd.DispatchJobs(ctx, &dispatcherWG)

	hb := handlers.NewHeartBeatHandler(wm)

	svc := grpcserver.NewGrpcServer(wm, qm, hb, addr)

	serverErr := make(chan error, 1)
	go func() {
		serverErr <- svc.Start(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		svc.Stop()
		dispatcherWG.Wait()
		select {
		case err := <-serverErr:
			// Start returns nil on graceful context-driven shutdown.
			if err != nil {
				t.Logf("grpc server: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Logf("grpc server did not exit")
		}
	})

	waitForTCP(t, addr)

	conn, err := grpc.NewClient(
		addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := proto.NewJoberClient(conn)
	stream, err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}

	// 1) Register as a worker.
	if err := stream.Send(&proto.WorkerMessage{
		Message: &proto.WorkerMessage_Register{
			Register: &proto.Register{
				WorkerId:    "worker-1",
				Queues:      []string{"emails"},
				Concurrency: 2,
			},
		},
	}); err != nil {
		t.Fatalf("send register: %v", err)
	}

	// 2) Server must answer with Registered.
	msg, err := stream.Recv()
	if err != nil {
		t.Fatalf("recv registered: %v", err)
	}
	registered := msg.GetRegistered()
	if registered == nil {
		t.Fatalf("first server message = %T, want *ServerMessage_Registered", msg.Message)
	}
	if registered.WorkerId != "worker-1" {
		t.Fatalf("worker_id = %q, want worker-1", registered.WorkerId)
	}
	if registered.Concurrency != 2 {
		t.Fatalf("concurrency = %d, want 2", registered.Concurrency)
	}
	if len(registered.AcceptedQueues) != 1 || registered.AcceptedQueues[0] != "emails" {
		t.Fatalf("accepted_queues = %v, want [emails]", registered.AcceptedQueues)
	}
	if registered.LeaseTtlSeconds == 0 || registered.HeartbeatIntervalSeconds == 0 {
		t.Fatalf("expected non-zero lease/heartbeat intervals, got lease=%d heartbeat=%d",
			registered.LeaseTtlSeconds, registered.HeartbeatIntervalSeconds)
	}

	// Give the server a moment to finish AddWorker (Registered is queued before
	// the worker is registered). Then add a job; AddJob wakes the dispatcher.
	time.Sleep(50 * time.Millisecond)

	if err := qm.AddJob(types.Job{
		Job_Id:  "job-1",
		Type:    "send_email",
		Queue:   "emails",
		Payload: []byte(`{"to":"a@example.com"}`),
		Status:  types.JobStatusPending,
	}); err != nil {
		t.Fatalf("AddJob: %v", err)
	}

	// 3) Worker receives the dispatched job.
	msg, err = stream.Recv()
	if err != nil {
		t.Fatalf("recv job: %v", err)
	}
	job := msg.GetJob()
	if job == nil {
		t.Fatalf("expected job message, got %T", msg.Message)
	}
	if job.JobId != "job-1" {
		t.Fatalf("job_id = %q, want job-1", job.JobId)
	}
	if job.Queue != "emails" {
		t.Fatalf("queue = %q, want emails", job.Queue)
	}
	if job.Type != "send_email" {
		t.Fatalf("type = %q, want send_email", job.Type)
	}
	if string(job.Payload) != `{"to":"a@example.com"}` {
		t.Fatalf("payload = %q", string(job.Payload))
	}
	if job.LeaseId == "" {
		t.Fatal("expected non-empty lease_id")
	}
	if job.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", job.Attempts)
	}

	// 4) Ack the lease (extends it) then complete the job.
	if err := stream.Send(&proto.WorkerMessage{
		Message: &proto.WorkerMessage_Ack{
			Ack: &proto.Ack{JobId: job.JobId, LeaseId: job.LeaseId},
		},
	}); err != nil {
		t.Fatalf("send ack: %v", err)
	}

	if err := stream.Send(&proto.WorkerMessage{
		Message: &proto.WorkerMessage_Complete{
			Complete: &proto.Complete{JobId: job.JobId, LeaseId: job.LeaseId},
		},
	}); err != nil {
		t.Fatalf("send complete: %v", err)
	}

	// 5) The queue manager should observe the completion.
	deadline := time.Now().Add(2 * time.Second)
	for {
		got := qm.GetJobById("job-1")
		if got != nil && got.Status == types.JobStatusCompleted {
			break
		}
		if time.Now().After(deadline) {
			if got == nil {
				t.Fatal("job-1 not found in queue manager after completion")
			}
			t.Fatalf("job status = %q, want %q", got.Status, types.JobStatusCompleted)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// A stale/duplicate completion is idempotent (Complete returns nil for an
	// already-completed job). The server should not crash or close the stream.
	if err := stream.Send(&proto.WorkerMessage{
		Message: &proto.WorkerMessage_Complete{
			Complete: &proto.Complete{JobId: job.JobId, LeaseId: job.LeaseId},
		},
	}); err != nil {
		t.Fatalf("send duplicate complete: %v", err)
	}

	// Send a heartbeat too, to exercise that message path.
	if err := stream.Send(&proto.WorkerMessage{
		Message: &proto.WorkerMessage_Heartbeat{
			Heartbeat: &proto.Heartbeat{WorkerId: "worker-1", FreeSlots: 2},
		},
	}); err != nil {
		t.Fatalf("send heartbeat: %v", err)
	}

	// Close the client side cleanly.
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("close send: %v", err)
	}
}
