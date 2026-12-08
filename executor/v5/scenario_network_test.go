package v5

import "testing"

func TestNetworkScenarioRejectsUnknownAndOverlappingEvents(t *testing.T) {
	event := func(id string, start int) map[string]any {
		return map[string]any{
			"id": id, "type": "business_network_delay",
			"trigger":  map[string]any{"kind": "elapsed_ms", "value": start},
			"delay_ms": 10, "duration_ms": 100,
		}
	}
	plan := map[string]any{"mode": "disabled", "v6_delay_events": []any{event("one", 25), event("two", 125)}}
	if events, err := NetworkDelayEvents(plan); err != nil || len(events) != 2 {
		t.Fatalf("valid consecutive windows: %v, %v", events, err)
	}
	plan["v6_delay_events"] = []any{event("one", 25), event("two", 124)}
	if _, err := NetworkDelayEvents(plan); err == nil {
		t.Fatal("overlapping windows admitted")
	}
	unknown := event("one", 25)
	unknown["unexpected"] = true
	plan["v6_delay_events"] = []any{unknown}
	if _, err := NetworkDelayEvents(plan); err == nil {
		t.Fatal("unknown parameter admitted")
	}
}

func TestManagementPlanRequiresReachableTriggersAndPublicationBudget(t *testing.T) {
	nodes := []NodePlan{{NodeID: "n0", ShardID: "s0"}}
	plan := ManagementPlan{CandidateCount: 8, CommitteeSize: 4, ReplaceCount: 4, Operations: 3}
	plan.Events = []ManagementEvent{
		{ID: "height", Type: "management_rotation", Trigger: ManagementTrigger{Kind: "business_height", Domain: "s0", Value: 2}},
		{ID: "epoch", Type: "management_rotation", Trigger: ManagementTrigger{Kind: "management_epoch", Value: 1}},
	}
	if err := plan.Validate(nodes); err != nil {
		t.Fatal(err)
	}
	plan.Operations = 2
	if err := plan.Validate(nodes); err == nil {
		t.Fatal("no room for publication after every handoff")
	}
	plan.Operations = 3
	plan.Events[0].Trigger.Domain = "other"
	if err := plan.Validate(nodes); err == nil {
		t.Fatal("unknown consensus domain admitted")
	}
	plan.Events[0].Trigger = ManagementTrigger{Kind: "elapsed_ms", Value: 10000}
	if err := plan.Validate(nodes); err == nil {
		t.Fatal("first event could never fire before its timeout")
	}
}
