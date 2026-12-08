package zhang2024

import (
	"encoding/json"
	"math"
	"os"
	"reflect"
	"testing"

	sim "metaverse-chainlab/executor/v6/management/committee_sim"
	"metaverse-chainlab/executor/v6/management/rapidchain"
)

type first struct{}

func (first) IntN(int) int { return 0 }

func TestArithmeticFixture(t *testing.T) {
	state := State{Shards: Layout{{{ID: 1, C: 3, Delta: 2, Score: 5}, {ID: 2, C: 2, Delta: 1, Score: 5}, {ID: 3, C: 1, Delta: -1, Score: 5}}, {}}, Roles: []Roles{{Leader: 1}, {}}, Supervisor: 1}
	observations := []Observation{{1, 1, 3, true}, {1, 2, 3, false}, {2, 2, 3, true}}
	out, degenerate, err := UpdateReputation(state, observations, .6, 2, 2)
	if err != nil || degenerate {
		t.Fatal(out, degenerate, err)
	}
	delta := [3]float64{2, 17.0 / 15, -.6}
	scores := [3]float64{10, 20.0 / 3, 0}
	for i, n := range out[0] {
		if math.Abs(n.Delta-delta[i]) > 1e-12 || math.Abs(n.Score-scores[i]) > 1e-12 {
			t.Fatalf("node %d: %+v", i, n)
		}
	}
	state.Supervisor = 0
	state.Shards[0] = []Node{{ID: 1, C: 3, Delta: 1, Score: 4}, {ID: 2, C: 2, Delta: 1, Score: 6}}
	out, degenerate, err = UpdateReputation(state, nil, .6, 2, 2)
	if err != nil || !degenerate || out[0][0].Score != 4 || out[0][1].Score != 6 || out[0][0].Delta != .6 {
		t.Fatal(out, degenerate, err)
	}
	out, _, err = UpdateReputation(state, []Observation{{1, 1, 2, true}}, .6, 2, 2)
	if err != nil || math.Abs(out[0][0].Delta-3) > 1e-12 {
		t.Fatal("leader/supervisor weights stacked", out, err)
	}
	if n := Admit(13, 2, 3.2); n.Score != 5.2 || n.Delta != 0 {
		t.Fatal(n)
	}
}

func TestReorganizationFixtureAndRoles(t *testing.T) {
	layout := Layout{{{1, 1, 0, 9}, {2, 1, 0, 8}, {3, 1, 0, 7}}, {{4, 1, 0, 6}, {5, 1, 0, 5}, {6, 1, 0, 4}}, {{7, 1, 0, 3}, {8, 1, 0, 2}, {9, 1, 0, 1}}, {{10, 1, 0, 3}, {11, 1, 0, 2}, {12, 1, 0, 1}}}
	roles := []Roles{{Leader: 2}, {Leader: 5}, {Leader: 7}, {Leader: 10}}
	result, supervisor, audit, err := Reorganize(layout, roles, []Node{Admit(13, 2, 3.2)}, .2, first{})
	if err != nil || supervisor != 0 || !reflect.DeepEqual(audit.Extracted, []int{2, 5}) || !reflect.DeepEqual(audit.Moves, []Movement{{2, 0, 2}}) {
		t.Fatal(result, supervisor, audit, err)
	}
	got := make([][]int, len(result))
	for i, shard := range result {
		for _, node := range shard {
			got[i] = append(got[i], node.ID)
		}
	}
	want := [][]int{{1, 3}, {4, 6, 5}, {7, 8, 9, 2}, {10, 11, 12, 13}}
	if !reflect.DeepEqual(got, want) || layout[0][1].ID != 2 {
		t.Fatal(got)
	}
	if _, err := Elect(result, roles, first{}); err == nil {
		t.Fatal("shard 0 cannot elect from one candidate")
	}
	eligible := Layout{{{1, 1, 0, 9}, {2, 1, 0, 8}, {3, 1, 0, 7}, {4, 1, 0, 6}, {5, 1, 0, 5}, {6, 1, 0, 4}}}
	chosen, err := Elect(eligible, []Roles{{Leader: 2}}, first{})
	if err != nil || chosen[0] != (Roles{Leader: 1, Alternate: 3}) {
		t.Fatal(chosen, err)
	}
	if _, changed := ReplaceLeader(chosen[0], true, false); changed {
		t.Fatal("unapproved timeout")
	}
	if r, changed := ReplaceLeader(chosen[0], true, true); !changed || r.Leader != 3 {
		t.Fatal(r, changed)
	}
}

func TestVotesAndRiskThresholds(t *testing.T) {
	layout := Layout{{{1, 1, 0, 3.9}, {2, 1, 0, 4}, {3, 1, 0, 3.9}, {4, 1, 0, 5}}}
	out, votes, err := Expel(layout, []int{1, 2, 3, 4}, map[int][]Vote{1: {{1, true}, {2, true}}, 3: {{1, true}, {2, true}, {4, true}}}, 4)
	if err != nil || len(out[0]) != 3 || votes[0].Removed || !votes[1].Removed || out[0][1].ID != 2 {
		t.Fatal(out, votes, err)
	}
	if skipped, err := depart(out, []int{3, 4}); err != nil || !reflect.DeepEqual(skipped, []int{3}) || len(out[0]) != 2 {
		t.Fatal(skipped, err)
	}
	if reputationUnsafe(1, 3) || !reputationUnsafe(2, 3) || !collusionUnsafe(51, 100) || collusionUnsafe(50, 100) || reputationUnsafe(0, 0) || !pbftUnsafe(1, 3) || pbftUnsafe(0, 0) {
		t.Fatal("risk boundary")
	}
}

func TestEnginePairingAndTrace(t *testing.T) {
	seeds := []string{"11", "12", "13"}
	p := Parameters{Nodes: 128, Shards: 4, Epochs: 10, Alpha: .1, Joins: 1, Leaves: 1, Observations: 1, Rho: .6, Threshold: 3.2, Fraction: .2, LeaderWeight: 2, SupervisorWeight: 2, InitialScore: 5, Profile: "v1", InitialLayoutMode: "shared"}
	a, err := Run(Request{Parameters: p, Seeds: seeds})
	if err != nil {
		t.Fatal(err)
	}
	b, err := rapidchain.Run(rapidchain.Request{Parameters: rapidchain.Parameters{Nodes: 128, Shards: 4, Epochs: 10, Alpha: .1, Joins: 1, Leaves: 1, Draw: 1}, Seeds: seeds})
	if err != nil {
		t.Fatal(err)
	}
	for i, sample := range a.Replicates {
		if sample.InputDigest != b.Replicates[i].InputDigest || sample.LayoutDigest != b.Replicates[i].LayoutDigest {
			t.Fatalf("unpaired seed %s", seeds[i])
		}
	}
	if len(a.Replicates) != 3 {
		t.Fatal("missing replicates")
	}
	p.Nodes, p.Epochs, p.Alpha, p.Threshold = 64, 4, .2, 0
	result, err := Run(Request{Parameters: p, Seeds: seeds[:1], Trace: true})
	if err != nil {
		t.Fatal(err)
	}
	sample := result.Replicates[0]
	if sample.Status != "completed" || len(sample.Trace) != 4 {
		t.Fatal(sample.Termination)
	}
	for _, e := range sample.Trace {
		before, err := roster(e.Before.Shards)
		if err != nil {
			t.Fatal(err)
		}
		after, err := roster(e.After.Shards)
		if err != nil {
			t.Fatal(err)
		}
		if len(after) != len(before)+len(e.External.Join)-len(e.External.Leave) {
			t.Fatal("non-conserved trace")
		}
		for shard, roles := range e.After.Roles {
			if roles.Leader == roles.Alternate || after[roles.Leader] != shard || after[roles.Alternate] != shard {
				t.Fatal(roles)
			}
		}
	}
}

func TestFig4DefinedProfileTrace(t *testing.T) {
	state := State{Shards: Layout{{{1, 3, 0, 5}, {2, 1, 0, 5}, {3, 1, 0, 5}, {4, 2, 0, 5}, {5, 2, 0, 5}, {6, 3, 0, 5}}, {}}, Roles: []Roles{{Leader: 6}, {}}, Supervisor: 1}
	var trace []Layout
	for epoch := 1; epoch <= 10; epoch++ {
		if epoch == 5 {
			state.Roles[0].Leader = 5
		} else {
			state.Roles[0].Leader = 6
		}
		order := []int{1, 6, 4, 5, 2, 3}
		var observations []Observation
		for i, id := range order {
			observations = append(observations, Observation{id, i + 1, 6, id > 2 && !(id == 5 && epoch == 5)})
		}
		out, _, err := UpdateReputation(state, observations, .6, 2, 2)
		if err != nil {
			t.Fatal(err)
		}
		if out[0][0].Score != 0 && out[0][1].Score != 0 {
			t.Fatal("minimum score must normalize to zero")
		}
		trace = append(trace, out)
		state.Shards = out
	}
	if path := os.Getenv("MBE_ZHANG_FIG4_OUTPUT"); path != "" {
		data, err := json.MarshalIndent(trace, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, data, 0644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSkippedDepartureAndFailedEpochRemainEvidence(t *testing.T) {
	p := Parameters{Observations: 1, Rho: .6, Threshold: 4, Fraction: .2, LeaderWeight: 2, SupervisorWeight: 2}
	state := State{Shards: Layout{{{1, 1, 0, 5}, {2, 1, 0, 5}}, {{3, 1, 0, 5}, {4, 1, 0, 5}}}, Roles: []Roles{{Leader: 1}, {Leader: 3}}, Supervisor: 0}
	e, err := decide(p, state, []Observation{{1, 1, 2, false}, {2, 2, 2, true}, {3, 1, 2, true}, {4, 2, 2, true}}, sim.Churn{Leave: []int{1}}, []int{0, 1, 1, 1, 1}, first{})
	if err == nil || e.RoleValid || !reflect.DeepEqual(e.Skipped, []int{1}) || e.After.Shards == nil {
		t.Fatal(e, err)
	}
	s := Sample{SizeHistogram: make(map[int]int)}
	s.record(&e, make([]bool, 5))
	if s.Expelled < 1 || s.HonestExpelled != s.Expelled || s.CompletedEpochs != 0 || s.PBFT.DefinedEpochs != 0 {
		t.Fatal(s)
	}
}
