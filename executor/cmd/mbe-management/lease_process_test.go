package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"metaverse-chainlab/executor/v6/management"
)

const leaseProcessTest = "MBE_RUN_LEASE_PROCESS_TEST"

func TestCandidateExitsWhenSupervisorIsKilled(t *testing.T) {
	if os.Getenv(leaseProcessTest) != "1" {
		t.Skip("set MBE_RUN_LEASE_PROCESS_TEST=1 for the full real-time process expiry check")
	}
	dir := t.TempDir()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	config := management.NodeConfig{
		Genesis: management.Genesis{Domain: "lease-regression", Candidates: map[string][]byte{"m01": pub}, Members: []string{"m01"}},
		NodeID:  "m01", DataDir: filepath.Join(dir, "node"),
	}
	content, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "candidate.json"), content, 0600); err != nil {
		t.Fatal(err)
	}
	env := append(os.Environ(), "MBE_MANAGEMENT_PRIVATE_KEY="+base64.StdEncoding.EncodeToString(priv))
	helper := exec.Command(os.Args[0], "-test.run=^TestManagementLeaseProcessHelper$")
	helper.Env = append(env, "MBE_LEASE_TEST_ROLE=supervisor", "MBE_LEASE_TEST_DIR="+dir)
	if err := helper.Start(); err != nil {
		t.Fatal(err)
	}
	supervisorReaped := false
	defer func() {
		if !supervisorReaped {
			_ = helper.Process.Kill()
			_ = helper.Wait()
		}
		pidRaw, err := os.ReadFile(filepath.Join(dir, "candidate.pid"))
		if _, done := os.Stat(filepath.Join(dir, "stopped")); err != nil || done == nil {
			return
		}
		if pid, err := strconv.Atoi(strings.TrimSpace(string(pidRaw))); err == nil {
			if process, err := os.FindProcess(pid); err == nil {
				_ = process.Kill()
				_ = process.Release()
			}
		}
	}()

	ready := filepath.Join(dir, "ready")
	address := strings.TrimSpace(waitFile(t, ready, 10*time.Second))
	client := &http.Client{Timeout: 2 * time.Second}
	defer client.CloseIdleConnections()
	url := "http://" + address + "/v1/snapshot"
	assertCandidateAlive(t, client, url)
	if err := helper.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := helper.Wait(); err == nil {
		t.Fatal("expected abnormal supervisor exit")
	}
	supervisorReaped = true

	// The candidate survives its parent. It must stop independently when the
	// last durable heartbeat ages out, with no signal sent to its PID.
	assertCandidateAlive(t, client, url)
	exitReason := waitFile(t, filepath.Join(dir, "stopped"), supervisorLeaseTTL+supervisorLeasePoll+10*time.Second)
	if !strings.Contains(exitReason, "management supervisor lease expired") {
		t.Fatalf("candidate reported unexpected exit: %s", exitReason)
	}
	if _, err := os.Lstat(ready); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("candidate left stale readiness: %v", err)
	}
	connection, err := net.DialTimeout("tcp", address, time.Second)
	if err == nil {
		_ = connection.Close()
		t.Fatal("candidate listener stayed open after heartbeat expiry")
	}

	// Reopen the same candidate journal in a new process. This also checks
	// that shutdown released the journal lock.
	restart := exec.Command(os.Args[0], "-test.run=^TestManagementLeaseProcessHelper$")
	restart.Env = append(env, "MBE_LEASE_TEST_ROLE=restarted", "MBE_LEASE_TEST_DIR="+dir)
	if err := restart.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = restart.Process.Kill()
		_ = restart.Wait()
	}()
	address = strings.TrimSpace(waitFile(t, ready, 10*time.Second))
	assertCandidateAlive(t, client, "http://"+address+"/v1/snapshot")
}

func TestManagementLeaseProcessHelper(t *testing.T) {
	dir := os.Getenv("MBE_LEASE_TEST_DIR")
	lease := filepath.Join(dir, "lease")
	switch os.Getenv("MBE_LEASE_TEST_ROLE") {
	case "supervisor":
		if err := os.WriteFile(lease, []byte("test heartbeat\n"), 0600); err != nil {
			t.Fatal(err)
		}
		child := exec.Command(os.Args[0], "-test.run=^TestManagementLeaseProcessHelper$")
		child.Env = append(os.Environ(), "MBE_LEASE_TEST_ROLE=candidate")
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "candidate.pid"), []byte(strconv.Itoa(child.Process.Pid)), 0600); err != nil {
			_ = child.Process.Kill()
			t.Fatal(err)
		}
		for {
			time.Sleep(time.Second)
			now := time.Now()
			if err := os.Chtimes(lease, now, now); err != nil {
				t.Fatal(err)
			}
		}
	case "candidate":
		err := runNode(filepath.Join(dir, "candidate.json"), "127.0.0.1:0", filepath.Join(dir, "ready"), lease)
		if markerErr := os.WriteFile(filepath.Join(dir, "stopped"), []byte(fmt.Sprint(err)+"\n"), 0600); markerErr != nil {
			t.Fatal(markerErr)
		}
	case "restarted":
		if err := runNode(filepath.Join(dir, "candidate.json"), "127.0.0.1:0", filepath.Join(dir, "ready"), ""); err != nil {
			t.Fatal(err)
		}
	}
}

func waitFile(t *testing.T, path string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		message, err := os.ReadFile(path)
		if err == nil && strings.HasSuffix(string(message), "\n") {
			return string(message)
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("no complete message written to %s within %s", filepath.Base(path), timeout)
	return ""
}

func assertCandidateAlive(t *testing.T, client *http.Client, url string) {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("candidate reports unavailable: %s", resp.Status)
	}
}
