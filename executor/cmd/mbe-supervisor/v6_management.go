package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"metaverse-chainlab/executor/v5"
	"metaverse-chainlab/executor/v6/management"
)

type managementRun struct {
	plan            v5.ManagementPlan
	business        []v5.NodePlan
	seed            int64
	directory       string
	binary          string
	genesis         management.Genesis
	addresses       map[string]string
	commands        []*exec.Cmd
	processes       []v5NodeProcess
	cancel          context.CancelFunc
	ctx             context.Context
	done            chan error
	finished        chan struct{}
	sceneSummary    map[string]any
	researchSummary *managementResearchSummary
	policyObserver  ed25519.PrivateKey
}

func startManagementRun(plan v5.ManagementPlan, business []v5.NodePlan, seed int, directory, binary, domain, leasePath string) (*managementRun, error) {
	if err := os.Mkdir(directory, 0o700); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	run := &managementRun{
		plan: plan, business: business, seed: int64(seed), directory: directory, binary: binary,
		genesis:   management.Genesis{Domain: domain, Candidates: make(map[string][]byte)},
		addresses: make(map[string]string), ctx: ctx, cancel: cancel, done: make(chan error, 1),
	}
	started := false
	defer func() {
		if !started {
			run.close()
		}
	}()
	privateKeys := make(map[string]ed25519.PrivateKey, plan.CandidateCount)
	ids := make([]string, 0, plan.CandidateCount)
	for i := 0; i < plan.CandidateCount; i++ {
		id := fmt.Sprintf("m%02d", i)
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		run.genesis.Candidates[id] = public
		privateKeys[id] = private
		ids = append(ids, id)
	}
	run.genesis.Members = ids[:plan.CommitteeSize]
	run.genesis.Research = plan.Research != nil
	if plan.Method != nil {
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return nil, err
		}
		run.policyObserver = private
		run.genesis.Policy = &management.PolicyBinding{Method: *plan.Method, ObserverKey: public, Seed: int64(seed)}
	}
	if err := v5.SaveJSON(filepath.Join(directory, "genesis.json"), run.genesis); err != nil {
		return nil, err
	}
	for _, id := range ids {
		nodeDir := filepath.Join(directory, id)
		if err := os.MkdirAll(nodeDir, 0o700); err != nil {
			return nil, err
		}
		configFile := filepath.Join(nodeDir, "config.json")
		config := management.NodeConfig{Genesis: run.genesis, NodeID: id, DataDir: nodeDir}
		if plan.Research != nil {
			for _, fault := range plan.Research.Faults {
				if fault.NodeID == id {
					config.ResearchFaults = append(config.ResearchFaults, fault)
				}
			}
		}
		if err := v5.SaveJSON(configFile, config); err != nil {
			return nil, err
		}
		logPath := filepath.Join(nodeDir, "process.log")
		log, err := os.Create(logPath)
		if err != nil {
			return nil, err
		}
		cmd := exec.CommandContext(ctx, binary, "--mode", "node", "--config", configFile,
			"--listen", "127.0.0.1:0", "--ready", filepath.Join(nodeDir, "ready"), "--lease", leasePath)
		cmd.Env = managementNodeEnv(privateKeys[id])
		cmd.Stdout, cmd.Stderr = log, log
		err = cmd.Start()
		_ = log.Close()
		if err != nil {
			return nil, err
		}
		run.commands = append(run.commands, cmd)
		run.processes = append(run.processes, v5NodeProcess{
			NodeID: id, ShardID: domain, PID: cmd.Process.Pid, DataDir: nodeDir, LogPath: logPath,
		})
	}
	deadline := time.Now().Add(10 * time.Second)
	for i := range run.processes {
		process := &run.processes[i]
		for process.ListenAddr == "" {
			raw, err := os.ReadFile(filepath.Join(process.DataDir, "ready"))
			if err == nil {
				process.ListenAddr = strings.TrimSpace(string(raw))
			}
			if process.ListenAddr != "" {
				break
			}
			if time.Now().After(deadline) {
				return nil, fmt.Errorf("management node %s did not become ready", process.NodeID)
			}
			time.Sleep(20 * time.Millisecond)
		}
		run.addresses[process.NodeID] = process.ListenAddr
	}
	if err := v5.SaveJSON(filepath.Join(directory, "processes.json"), redactV5Processes(run.processes, directory)); err != nil {
		return nil, err
	}
	started = true
	return run, nil
}

func managementNodeEnv(private ed25519.PrivateKey) []string {
	const name = "MBE_MANAGEMENT_PRIVATE_KEY"
	return append(withoutEnvironment(os.Environ(), name), name+"="+base64.StdEncoding.EncodeToString(private))
}

func withoutEnvironment(env []string, name string) []string {
	out := env[:0]
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		if !strings.EqualFold(key, name) {
			out = append(out, entry)
		}
	}
	return out
}

func submitWithManagement(client *exec.Cmd, run *managementRun, started time.Time) error {
	if run == nil {
		return client.Run()
	}
	if err := client.Start(); err != nil {
		return err
	}
	run.start(started)
	return client.Wait()
}

func (r *managementRun) close() {
	r.cancel()
	if r.finished != nil {
		<-r.finished
	}
	for _, command := range r.commands {
		_ = command.Wait()
	}
}

type managementLifecycleEvent struct {
	ID         string               `json:"id"`
	Type       string               `json:"type"`
	Status     string               `json:"status"`
	Timestamp  int64                `json:"timestamp_ms"`
	Trigger    int                  `json:"after_management_operations"`
	Condition  v5.ManagementTrigger `json:"trigger"`
	Failure    string               `json:"failure,omitempty"`
	Epoch      uint64               `json:"epoch,omitempty"`
	Before     []string             `json:"before_members,omitempty"`
	Members    []string             `json:"members,omitempty"`
	Started    int64                `json:"started_at_unix_nano,omitempty"`
	Authorized int64                `json:"authorized_at_unix_nano,omitempty"`
	Ready      int64                `json:"ready_at_unix_nano,omitempty"`
	Completed  int64                `json:"completed_at_unix_nano,omitempty"`
}

func (r *managementRun) start(started time.Time) {
	r.finished = make(chan struct{})
	go func() {
		defer close(r.finished)
		r.done <- r.execute(started)
	}()
}

func (r *managementRun) execute(started time.Time) (result error) {
	sampler := startResourceSampler(r.processes, 500*time.Millisecond, r.directory)
	defer sampler.StopAndWrite(r.directory)
	log, err := os.OpenFile(filepath.Join(r.directory, "events.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer log.Close()
	for _, event := range r.plan.Events {
		if err := writeManagementEvent(log, event, "scheduled", ""); err != nil {
			return err
		}
	}
	if r.plan.Research != nil {
		return r.executeResearch(started, log)
	}
	client := management.NewClient(r.genesis, r.addresses)
	defer client.Close()
	scene, err := r.newSceneProber()
	if err != nil {
		return err
	}
	defer scene.http.CloseIdleConnections()
	defer func() {
		if err := v5.SaveJSON(filepath.Join(r.directory, "scene_probes.json"), scene.report); result == nil {
			result = err
		}
		r.sceneSummary = scene.summary()
	}()
	observer, err := r.observeAvailability(client)
	if err != nil {
		return err
	}
	defer func() {
		if err := observer.close(); result == nil {
			result = err
		}
	}()
	evidencePath := filepath.Join(r.directory, "evidence.json")
	defer func() {
		if result != nil {
			_ = v5.SaveJSON(evidencePath, client.Evidence())
		}
	}()
	published, nextEvent, lastHandoffPublished := 0, 0, 0
	nextPublish := started.Add(100 * time.Millisecond)
	eligibleSince := started
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for published < r.plan.Operations {
		now := time.Now()
		if nextEvent < len(r.plan.Events) {
			event := r.plan.Events[nextEvent]
			timeout := event.TimeoutMS
			if timeout == 0 {
				timeout = 10000
			}
			deadline := eligibleSince.Add(time.Duration(timeout) * time.Millisecond)
			if !now.Before(deadline) {
				_ = writeManagementEvent(log, event, "timed_out", "trigger was not reached")
				return fmt.Errorf("management rotation %s trigger timed out", event.ID)
			}
			if published > lastHandoffPublished && managementTriggerReached(event.Trigger, now.Sub(started), published, nextEvent, r.businessHeight) {
				if err := writeManagementEvent(log, event, "triggered", ""); err != nil {
					return err
				}
				opCtx, cancel := context.WithDeadline(r.ctx, deadline)
				receipt, err := client.RotateWithPolicy(opCtx, "rotation-"+event.ID, r.plan.ReplaceCount,
					r.seed+int64(nextEvent), r.plan.MemberSelectionPolicy)
				cancel()
				if err != nil {
					_ = writeManagementEvent(log, event, "failed", err.Error())
					return fmt.Errorf("management rotation %s: %w", event.ID, err)
				}
				observer.update(client)
				if err := scene.apply(client.Evidence(), receipt, false); err != nil {
					_ = writeManagementEvent(log, event, "failed", err.Error())
					return err
				}
				if err := writeManagementEvent(log, event, "completed", "", receipt); err != nil {
					return err
				}
				nextEvent++
				lastHandoffPublished = published
				eligibleSince = time.Now()
				continue
			}
		}
		if now.Before(nextPublish) || (published == r.plan.Operations-1 && nextEvent < len(r.plan.Events)) {
			select {
			case <-r.ctx.Done():
				return r.ctx.Err()
			case <-ticker.C:
				continue
			}
		}
		operation := published + 1
		policy := "public"
		if operation%2 == 0 {
			policy = "invite_only"
		}
		application, err := json.Marshal(v5.ManagementApplicationConfig{
			Generation: operation, AccessPolicy: policy, InviteAuthority: scene.authority.Public().(ed25519.PublicKey),
		})
		if err != nil {
			return err
		}
		opCtx, cancel := context.WithTimeout(r.ctx, 10*time.Second)
		receipt, err := client.Publish(opCtx, fmt.Sprintf("publish-%d", operation), v5.ManagementApplicationKey, string(application))
		cancel()
		if err != nil {
			return fmt.Errorf("management publish %d: %w", operation, err)
		}
		observer.update(client)
		if err := scene.apply(client.Evidence(), receipt, true); err != nil {
			return err
		}
		published = operation
		nextPublish = time.Now().Add(100 * time.Millisecond)
	}
	if err := v5.SaveJSON(evidencePath, client.Evidence()); err != nil {
		return err
	}
	report, err := r.verifyManagementEvidence(evidencePath)
	if err != nil {
		return err
	}
	expected := r.plan.Operations + len(r.plan.Events)
	if !report.Complete || report.Certificates != expected || report.VerifiedReceipts != expected {
		return fmt.Errorf("management consumer verified %d/%d expected receipts", report.VerifiedReceipts, expected)
	}
	applied, err := v5.ParseManagementApplication(report.Snapshot.Configuration[v5.ManagementApplicationKey])
	if err != nil || applied.Generation != r.plan.Operations || report.Snapshot.Epoch != uint64(len(r.plan.Events)) {
		return fmt.Errorf("verified management configuration differs from the experiment plan")
	}
	return nil
}

func (r *managementRun) verifyManagementEvidence(evidencePath string) (report management.Verification, err error) {
	consumer := exec.CommandContext(r.ctx, r.binary, "--mode", "verify", "--evidence", evidencePath,
		"--genesis", filepath.Join(r.directory, "genesis.json"), "--out", filepath.Join(r.directory, "consumer.json"))
	if output, err := consumer.CombinedOutput(); err != nil {
		return report, fmt.Errorf("management consumer: %w: %s", err, output)
	}
	raw, err := os.ReadFile(filepath.Join(r.directory, "consumer.json"))
	if err != nil {
		return report, err
	}
	err = json.Unmarshal(raw, &report)
	return report, err
}

func managementTriggerReached(trigger v5.ManagementTrigger, elapsed time.Duration, operations, epoch int, businessHeight func(string) int) bool {
	switch trigger.Kind {
	case "management_operations":
		return operations >= trigger.Value
	case "elapsed_ms":
		return elapsed.Milliseconds() >= int64(trigger.Value)
	case "management_epoch":
		return epoch >= trigger.Value
	case "business_height":
		return businessHeight(trigger.Domain) >= trigger.Value
	default:
		return false
	}
}

// Only a durable-height observation from a quorum in the selected domain
// advances the clock. A lagging, unreadable, or other-domain replica cannot.
func (r *managementRun) businessHeight(domain string) int {
	var heights []int
	for _, node := range r.business {
		if node.ConsensusDomainID != domain && (node.ConsensusDomainID != "" || node.ShardID != domain) {
			continue
		}
		data, _ := os.ReadFile(filepath.Join(node.DataDir, v5.ScenarioHeightFile))
		height, _ := strconv.Atoi(string(data))
		heights = append(heights, height)
	}
	quorum := 2*len(heights)/3 + 1
	if len(heights) < quorum {
		return 0
	}
	slices.Sort(heights)
	return heights[len(heights)-quorum]
}

func (r *managementRun) waitForBusinessConsumer(nodeID string) error {
	report, err := os.ReadFile(filepath.Join(r.directory, "consumer.json"))
	if err != nil {
		return err
	}
	var verified management.Verification
	if err := json.Unmarshal(report, &verified); err != nil {
		return err
	}
	expectedGeneration := r.plan.Operations
	if r.plan.Research != nil {
		// Accounting for request and rotation stalls is independent from
		// certificate integrity. There may be no final receipt to apply.
		if r.researchSummary == nil || !r.researchSummary.ServiceComplete {
			return nil
		}
		expectedGeneration = r.researchSummary.Applied
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		raw, err := os.ReadFile(filepath.Join(r.directory, "business_consumer.json"))
		var accepted v5.ManagementConsumption
		if err == nil && json.Unmarshal(raw, &accepted) == nil {
			if accepted.NodeID != nodeID || accepted.Head != verified.Snapshot.Head ||
				accepted.Epoch != verified.Snapshot.Epoch || accepted.Generation != expectedGeneration ||
				accepted.VerifiedReceipts != verified.VerifiedReceipts {
				return fmt.Errorf("business node consumed a different management configuration")
			}
			config, err := v5.ParseManagementApplication(verified.Snapshot.Configuration[v5.ManagementApplicationKey])
			if err != nil || config.AccessPolicy != accepted.AccessPolicy {
				return fmt.Errorf("business node did not apply the verified scene access policy")
			}
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	return fmt.Errorf("business node %s did not consume the verified management configuration", nodeID)
}

func writeManagementEvent(file *os.File, event v5.ManagementEvent, status, failure string, receipts ...management.Receipt) error {
	entry := managementLifecycleEvent{
		ID: event.ID, Type: event.Type, Status: status, Timestamp: time.Now().UnixMilli(),
		Condition: event.Trigger, Failure: failure,
	}
	if event.Trigger.Kind == "management_operations" {
		entry.Trigger = event.Trigger.Value
	}
	if len(receipts) != 0 {
		receipt := receipts[0]
		entry.Epoch, entry.Before, entry.Members = receipt.Epoch, receipt.BeforeMembers, receipt.Members
		entry.Started, entry.Authorized = receipt.StartedAtUnixNano, receipt.AuthorizedAtUnixNano
		entry.Ready, entry.Completed = receipt.ReadyAtUnixNano, receipt.CompletedAtUnixNano
	}
	if err := json.NewEncoder(file).Encode(entry); err != nil {
		return err
	}
	return file.Sync()
}
