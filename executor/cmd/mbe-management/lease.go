package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"
)

const (
	supervisorLeaseTTL  = 45 * time.Second
	supervisorLeasePoll = 5 * time.Second
)

func checkLease(path string, ttl time.Duration) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("management supervisor lease unavailable: %w", err)
	}
	if !info.Mode().IsRegular() {
		return errors.New("management supervisor lease must be a regular file")
	}
	age := time.Since(info.ModTime())
	if age > ttl {
		return errors.New("management supervisor lease expired")
	}
	if age < -ttl {
		return errors.New("management supervisor lease timestamp is in the future")
	}
	return nil
}

// A killed supervisor cannot cancel its children directly. A stale heartbeat
// closes the candidate's listener and journal independently of its parent.
func watchLease(parent context.Context, path string, ttl, interval time.Duration) (context.Context, context.CancelCauseFunc, error) {
	if ttl <= 0 || interval <= 0 {
		return nil, nil, errors.New("invalid management supervisor lease timing")
	}
	if err := checkLease(path, ttl); err != nil {
		return nil, nil, err
	}
	ctx, cancel := context.WithCancelCause(parent)
	go func() {
		timer := time.NewTicker(interval)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				if err := checkLease(path, ttl); err != nil {
					cancel(err)
					return
				}
			}
		}
	}()
	return ctx, cancel, nil
}
