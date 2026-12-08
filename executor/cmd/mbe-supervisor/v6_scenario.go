package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"metaverse-chainlab/executor/v5"
)

func observeNetworkScenario(plan v5.Plan, events []v5.NetworkDelayEvent, started time.Time) ([]v5.NetworkDelayRecord, error) {
	last := events[len(events)-1]
	deadline := started.Add(time.Duration(last.Trigger.Value+last.DurationMS)*time.Millisecond + 3*time.Second)
	if minimum := time.Now().Add(500 * time.Millisecond); minimum.After(deadline) {
		deadline = minimum
	}
	for {
		records, err := collectNetworkScenario(plan, events, started.UnixMilli())
		if err == nil || !time.Now().Before(deadline) {
			return records, err
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func collectNetworkScenario(plan v5.Plan, events []v5.NetworkDelayEvent, startedAtMS int64) ([]v5.NetworkDelayRecord, error) {
	all := make([]v5.NetworkDelayRecord, 0, len(plan.NodeConfigs)*len(events)*2)
	for _, node := range plan.NodeConfigs {
		records, err := readNetworkScenario(filepath.Join(node.DataDir, v5.ScenarioNetworkEventsFile))
		if err != nil || len(records) != 2*len(events) {
			return all, fmt.Errorf("node %s did not record every network activation and restoration", node.NodeID)
		}
		for index, event := range events {
			applied, restored := records[2*index], records[2*index+1]
			if applied.EventID != event.ID || applied.NodeID != node.NodeID ||
				restored.EventID != event.ID || restored.NodeID != node.NodeID ||
				applied.Status != "applied" || applied.DelayMS != event.DelayMS ||
				restored.Status != "restored" || restored.DelayMS != 0 ||
				applied.TimestampMS < startedAtMS+int64(event.Trigger.Value) ||
				restored.TimestampMS < startedAtMS+int64(event.Trigger.Value+event.DurationMS) ||
				restored.TimestampMS < applied.TimestampMS {
				return all, fmt.Errorf("node %s reported an invalid network observation for %s", node.NodeID, event.ID)
			}
		}
		all = append(all, records...)
	}
	return all, nil
}

func readNetworkScenario(path string) ([]v5.NetworkDelayRecord, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	var records []v5.NetworkDelayRecord
	for scanner.Scan() {
		var record v5.NetworkDelayRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	return records, scanner.Err()
}
