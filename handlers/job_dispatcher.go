package handlers

import (
	"context"
	"sync"
	"time"

	queuemanager "github.com/AhmedAshraf780/jober/queue_manager"
	workermanager "github.com/AhmedAshraf780/jober/worker_manager"
)

// idleWait bounds how long the dispatcher sleeps when nothing is scheduled.
// Any new job or worker signals the wake channels, so this is only a fallback.
const idleWait = time.Hour

type JobDispatcher struct {
	qm *queuemanager.Manager
	wm *workermanager.Manager

	LeaseTTL time.Duration
}

func NewJobDispatcher(qm *queuemanager.Manager, wm *workermanager.Manager) *JobDispatcher {
	return &JobDispatcher{
		qm:       qm,
		wm:       wm,
		LeaseTTL: 30 * time.Second,
	}
}

// DispatchJobs is the single dispatch loop. It runs a pass, then sleeps until
// one of: a job/worker became available, a lease or retry deadline fires, or
// shutdown.
func (jd *JobDispatcher) DispatchJobs(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		// Reclaim jobs whose worker stopped heartbeating before looking for
		// work; otherwise a crashed worker's job stays running forever.
		jd.qm.ExpireLeases(time.Now())
		jd.runOnce()

		timer := time.NewTimer(jd.nextDelay())
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-jd.qm.Done():
			timer.Stop()
			return
		case <-jd.qm.Wake():
			timer.Stop()
		case <-jd.wm.Wake():
			timer.Stop()
		case <-timer.C:
		}
	}
}

// runOnce keeps dispatching while there is both ready work and free capacity.
func (jd *JobDispatcher) runOnce() {
	for {
		queues := jd.qm.ReadyQueues(time.Now())
		if len(queues) == 0 {
			return
		}

		dispatched := false
		for _, queue := range queues {
			if jd.dispatchOne(queue) {
				dispatched = true
			}
		}
		if !dispatched {
			return
		}
	}
}

// dispatchOne claims a free worker slot and hands it one job from queue. It
// reports whether a job was actually dispatched.
func (jd *JobDispatcher) dispatchOne(queue string) bool {
	w, err := jd.wm.AcquireFor(queue)
	if err != nil {
		return false
	}

	job, lease, err := jd.qm.GetNextEntryForWorker(w.Worker_Id, []string{queue}, jd.LeaseTTL)
	if err != nil {
		jd.wm.Release(w.Worker_Id)
		return false
	}

	if err := w.SendJob(*job, lease.ID); err != nil {
		jd.wm.Release(w.Worker_Id)
		return false
	}
	return true
}

// nextDelay converts the next scheduled deadline into a timer duration.
func (jd *JobDispatcher) nextDelay() time.Duration {
	next := jd.qm.NextWake()
	if next.IsZero() {
		return idleWait
	}
	if d := time.Until(next); d > 0 {
		return d
	}
	return 0
}
