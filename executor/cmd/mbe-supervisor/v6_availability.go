package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"metaverse-chainlab/executor/v6/management"
)

const managementProbeInterval = 20 * time.Millisecond
const managementProbeDeadline = 50 * time.Millisecond

type availabilitySample struct {
	StartedAtNS   int64                  `json:"started_at_unix_nano"`
	CompletedAtNS int64                  `json:"completed_at_unix_nano"`
	IntervalMS    int64                  `json:"configured_interval_ms"`
	DeadlineMS    int64                  `json:"configured_deadline_ms"`
	Result        management.ProbeResult `json:"result"`
}

type availabilityObserver struct {
	head atomic.Pointer[management.ProbeHead]
	stop context.CancelFunc
	done chan error
}

func (r *managementRun) observeAvailability(publisher *management.Client) (*availabilityObserver, error) {
	file, err := os.OpenFile(filepath.Join(r.directory, "availability.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(r.ctx)
	observer := &availabilityObserver{stop: stop, done: make(chan error, 1)}
	observer.update(publisher)
	go func() {
		defer file.Close()
		client := management.NewClient(r.genesis, r.addresses)
		defer client.Close()
		ticker := time.NewTicker(managementProbeInterval)
		defer ticker.Stop()
		log := json.NewEncoder(file)
		sample := func(parent context.Context) error {
			start := time.Now()
			probeCtx, cancel := context.WithTimeout(parent, managementProbeDeadline)
			defer cancel()
			proof, err := client.Probe(probeCtx, *observer.head.Load())
			if err != nil || parent.Err() != nil {
				return err
			}
			return log.Encode(availabilitySample{
				start.UnixNano(), time.Now().UnixNano(), managementProbeInterval.Milliseconds(),
				managementProbeDeadline.Milliseconds(), proof,
			})
		}
		for {
			if err := sample(ctx); err != nil {
				observer.done <- err
				return
			}
			select {
			case <-ctx.Done():
				if r.ctx.Err() == nil {
					if err := sample(r.ctx); err != nil {
						observer.done <- err
						return
					}
				}
				observer.done <- file.Sync()
				return
			case <-ticker.C:
			}
		}
	}()
	return observer, nil
}

func (o *availabilityObserver) update(client *management.Client) {
	head := client.ProbeHead()
	o.head.Store(&head)
}

func (o *availabilityObserver) close() error {
	o.stop()
	return <-o.done
}
