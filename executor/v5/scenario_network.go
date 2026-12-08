package v5

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"metaverse-chainlab/executor/realism/faults"
)

const ScenarioClockFile = "v6_scenario_clock.json"
const ScenarioHeightFile = "v6_committed_height"
const ScenarioNetworkEventsFile = "v6_network_events.jsonl"

type ScenarioClock struct {
	StartedAtMS int64 `json:"started_at_ms"`
}

type NetworkDelayEvent struct {
	ID         string            `json:"id"`
	Type       string            `json:"type"`
	Trigger    ManagementTrigger `json:"trigger"`
	DelayMS    int               `json:"delay_ms"`
	DurationMS int               `json:"duration_ms"`
}

type NetworkDelayRecord struct {
	EventID     string `json:"event_id"`
	NodeID      string `json:"node_id"`
	Status      string `json:"status"`
	TimestampMS int64  `json:"timestamp_ms"`
	DelayMS     int    `json:"delay_ms"`
}

func NetworkDelayEvents(faultPlan map[string]any) ([]NetworkDelayEvent, error) {
	raw, exists := faultPlan["v6_delay_events"]
	if !exists {
		return nil, nil
	}
	if mode := faultPlan["mode"]; mode != nil && mode != "disabled" {
		return nil, fmt.Errorf("V6 network delays require the legacy fault policy to be disabled")
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var events []NetworkDelayEvent
	if err := decoder.Decode(&events); err != nil {
		return nil, fmt.Errorf("network delay scenarios: %w", err)
	}
	if len(events) == 0 || len(events) > 32 {
		return nil, fmt.Errorf("network delay scenarios require 1 to 32 events")
	}
	end := 0
	ids := make(map[string]bool, len(events))
	for _, event := range events {
		if !managementEventID.MatchString(event.ID) || ids[event.ID] || event.Type != "business_network_delay" ||
			event.Trigger.Kind != "elapsed_ms" || event.Trigger.Domain != "" || event.Trigger.Value < 1 ||
			event.Trigger.Value > 120000 || event.Trigger.Value < end ||
			event.DelayMS < 1 || event.DelayMS > 250 || event.DurationMS < 25 || event.DurationMS > 30000 {
			return nil, fmt.Errorf("invalid or overlapping network delay event %q", event.ID)
		}
		ids[event.ID] = true
		end = event.Trigger.Value + event.DurationMS
	}
	return events, nil
}

func (r *NodeRuntime) runNetworkScenario(ctx context.Context, events []NetworkDelayEvent) error {
	log, err := os.OpenFile(filepath.Join(r.node.DataDir, ScenarioNetworkEventsFile), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer log.Close()
	base := r.plugins.Fault.Policy(r.plan.FaultPlan)
	defer r.transport.SetFaultPolicy(base)
	path := filepath.Join(filepath.Dir(filepath.Dir(r.node.DataDir)), ScenarioClockFile)
	clock, err := waitForScenarioClock(ctx, path)
	if err != nil {
		return err
	}
	start := time.UnixMilli(clock.StartedAtMS)
	write := func(event NetworkDelayEvent, status string, delay int) error {
		record := NetworkDelayRecord{event.ID, r.node.NodeID, status, time.Now().UnixMilli(), delay}
		if err := json.NewEncoder(log).Encode(record); err != nil {
			return err
		}
		return log.Sync()
	}
	for _, event := range events {
		activate := start.Add(time.Duration(event.Trigger.Value) * time.Millisecond)
		restore := activate.Add(time.Duration(event.DurationMS) * time.Millisecond)
		if err := waitForScenarioTime(ctx, activate); err != nil {
			return err
		}
		if !time.Now().Before(restore) {
			_ = write(event, "timed_out", 0)
			return fmt.Errorf("network event %s window expired before activation", event.ID)
		}
		r.transport.SetFaultPolicy(faults.Policy{Enabled: true, DelayMS: event.DelayMS})
		if err := write(event, "applied", event.DelayMS); err != nil {
			return err
		}
		if err := waitForScenarioTime(ctx, restore); err != nil {
			_ = write(event, "cancelled", 0)
			return err
		}
		r.transport.SetFaultPolicy(base)
		if err := write(event, "restored", 0); err != nil {
			return err
		}
	}
	return nil
}

func waitForScenarioClock(ctx context.Context, path string) (ScenarioClock, error) {
	var clock ScenarioClock
	for {
		raw, err := os.ReadFile(path)
		if err == nil && json.Unmarshal(raw, &clock) == nil && clock.StartedAtMS > 0 {
			return clock, nil
		}
		if err := waitForScenarioTime(ctx, time.Now().Add(5*time.Millisecond)); err != nil {
			return clock, err
		}
	}
}

func waitForScenarioTime(ctx context.Context, target time.Time) error {
	timer := time.NewTimer(time.Until(target))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func (r *NodeRuntime) writeScenarioHeight(last uint64) uint64 {
	r.mu.Lock()
	height := r.committedHeight
	r.mu.Unlock()
	if height != last {
		path := filepath.Join(r.node.DataDir, ScenarioHeightFile)
		if err := os.WriteFile(path, strconv.AppendUint(nil, height, 10), 0o600); err == nil {
			return height
		}
	}
	return last
}
