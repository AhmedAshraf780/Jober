package handlers

import (
	"context"
	"sync"
	"time"

	workermanager "github.com/AhmedAshraf780/jober/worker_manager"
)

type HeartBeatHandler struct {
	HeartBeatInterval time.Duration
	HeartBeatTimeout  time.Duration
	wm                *workermanager.Manager
}

func NewHeartBeatHandler(wm *workermanager.Manager) *HeartBeatHandler {
	return &HeartBeatHandler{
		HeartBeatInterval: 10 * time.Second,
		HeartBeatTimeout:  50 * time.Second,
		wm:                wm,
	}
}

func (hb *HeartBeatHandler) ReceiveHeartBeat(worker_id string) error {
	return hb.wm.MarkHeartBeat(worker_id)
}

func (hb *HeartBeatHandler) Beating(ctx context.Context, wg *sync.WaitGroup) {
	defer wg.Done()
	ticker := time.NewTicker(hb.HeartBeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			hb.wm.MarkTimedoutWorkers(time.Now(), hb.HeartBeatTimeout)
		}
	}
}
