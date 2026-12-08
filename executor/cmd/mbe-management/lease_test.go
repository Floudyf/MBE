package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLeaseRejectsInvalidStartupFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "heartbeat")
	if err := checkLease(path, time.Second); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected missing lease error: %v", err)
	}
	if err := checkLease(dir, time.Second); err == nil {
		t.Fatal("accepted a directory as a heartbeat")
	}
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "symlink")
	if err := os.Symlink(path, link); err == nil {
		if err := checkLease(link, time.Second); err == nil {
			t.Fatal("accepted a heartbeat symlink")
		}
	}
	older := time.Now().Add(-time.Minute)
	if err := os.Chtimes(path, older, older); err != nil {
		t.Fatal(err)
	}
	if _, _, err := watchLease(context.Background(), path, time.Second, time.Millisecond); err == nil {
		t.Fatal("started with an expired heartbeat")
	}
}

func TestLeaseCancellationOnRemovalAndExpiry(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(string) error
	}{
		{"removed", os.Remove},
		{"expired", func(path string) error {
			older := time.Now().Add(-time.Minute)
			return os.Chtimes(path, older, older)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "heartbeat")
			if err := os.WriteFile(path, nil, 0600); err != nil {
				t.Fatal(err)
			}
			ctx, cancel, err := watchLease(context.Background(), path, 5*time.Second, 5*time.Millisecond)
			if err != nil {
				t.Fatal(err)
			}
			defer cancel(nil)
			if err := test.change(path); err != nil {
				t.Fatal(err)
			}
			select {
			case <-ctx.Done():
				if cause := context.Cause(ctx); cause == nil || errors.Is(cause, context.Canceled) {
					t.Fatalf("missing lease failure detail: %v", cause)
				}
			case <-time.After(time.Second):
				t.Fatal("candidate stayed live after losing the heartbeat")
			}
		})
	}
}
