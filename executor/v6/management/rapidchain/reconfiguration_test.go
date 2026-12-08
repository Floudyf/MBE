package rapidchain

import (
	"encoding/csv"
	"math"
	"os"
	"reflect"
	"strconv"
	"testing"

	sim "metaverse-chainlab/executor/v6/management/committee_sim"
)

type chooseFirst struct{}

func (chooseFirst) IntN(int) int { return 0 }

func TestHandCalculation(t *testing.T) {
	prior := sim.Layout{{{ID: 1}, {ID: 2}, {ID: 3}}, {{ID: 4}, {ID: 5}}, {{ID: 6}, {ID: 7}}, {{ID: 8}, {ID: 9}}}
	result, audit, err := Reconfigure(prior, sim.Churn{Join: []int{10}, Leave: []int{9}}, 1, 1, chooseFirst{})
	if err != nil {
		t.Fatal(err)
	}
	want := sim.Layout{{{ID: 2}, {ID: 3}, {ID: 10, JoinedEpoch: 1}}, {{ID: 5}}, {{ID: 1}, {ID: 4}, {ID: 7}, {ID: 8}}, {{ID: 6}}}
	if !reflect.DeepEqual(result, want) || !reflect.DeepEqual(audit.Active, []int{0, 1}) ||
		!reflect.DeepEqual(audit.Inactive, []int{2, 3}) || audit.Moves != 4 || audit.NetMoved != 4 || prior[0][0].ID != 1 {
		t.Fatalf("layout=%+v audit=%+v", result, audit)
	}
	if len(audit.Joined) != 1 || len(audit.Joined[0].Moves) != 4 || audit.Matrix[3][2] != 1 || audit.Matrix[2][3] != 1 {
		t.Fatalf("unexpected audit %+v", audit)
	}
}

func TestBoundaries(t *testing.T) {
	full := sim.Layout{{{ID: 1}}, {{ID: 2}}, {{ID: 3}}, {{ID: 4}}}
	empty := sim.Layout{{{ID: 1}}, {{ID: 2}}, {{ID: 3}}, nil}
	for _, tc := range []struct {
		name   string
		layout sim.Layout
		churn  sim.Churn
		draw   int
	}{
		{"duplicate", sim.Layout{{{ID: 1}}, {{ID: 1}}}, sim.Churn{}, 1},
		{"overlap", full, sim.Churn{Join: []int{1}, Leave: []int{1}}, 1},
		{"unknown departure", full, sim.Churn{Leave: []int{8}}, 1},
		{"duplicate new", full, sim.Churn{Join: []int{5, 5}}, 1},
		{"insufficient draw", full, sim.Churn{Join: []int{5}}, 2},
		{"empty source", empty, sim.Churn{Join: []int{5}}, 1},
		{"no other inactive", full[:2], sim.Churn{Join: []int{5}}, 1},
		{"odd shard count", full[:3], sim.Churn{}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if result, _, err := Reconfigure(tc.layout, tc.churn, 1, tc.draw, chooseFirst{}); err == nil || result != nil {
				t.Fatal("expected failure with no partial layout")
			}
		})
	}
	result, audit, err := Reconfigure(full, sim.Churn{Leave: []int{1}}, 1, 1, chooseFirst{})
	if err != nil || len(result[0]) != 0 || audit.Moves != 0 || audit.NetMoved != 0 {
		t.Fatalf("zero joins: %v %+v", err, audit)
	}
}

func TestRiskNeverChangesDecision(t *testing.T) {
	p := Parameters{Nodes: 64, Shards: 4, Epochs: 4, Joins: 1, Leaves: 1, Draw: 1, Alpha: 0}
	a, err := Run(Request{Parameters: p, Seeds: []string{"11"}, Trace: true})
	if err != nil {
		t.Fatal(err)
	}
	p.Alpha = 1
	b, err := Run(Request{Parameters: p, Seeds: []string{"11"}, Trace: true})
	if err != nil {
		t.Fatal(err)
	}
	first, last := a.Replicates[0], b.Replicates[0]
	if first.Native.UnsafeShards != 0 || last.Native.UnsafeShards != 16 || first.LayoutDigest != last.LayoutDigest || first.InputDigest == last.InputDigest {
		t.Fatal("incorrect separation")
	}
	for i, epoch := range first.Epochs {
		if !reflect.DeepEqual(epoch.After, last.Epochs[i].After) {
			t.Fatalf("risk changed layout at epoch %d", i)
		}
	}
}

func TestHypergeometricAgainstIndependentReference(t *testing.T) {
	path := os.Getenv("MBE_RAPIDCHAIN_REFERENCE_CSV")
	if path == "" {
		path = "testdata/probability_reference.csv"
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	rows, err := csv.NewReader(file).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows[1:] {
		var args [4]int
		for col := range args {
			args[col], err = strconv.Atoi(row[col])
			if err != nil {
				t.Fatal(err)
			}
		}
		want, err := strconv.ParseFloat(row[4], 64)
		if err != nil {
			t.Fatal(err)
		}
		result, err := HypergeometricTail(args[0], args[1], args[2], args[3])
		if err != nil {
			t.Fatal(err)
		}
		actual, _ := result.Float64()
		if math.Abs(actual-want) > want*6e-12 {
			t.Fatalf("row %v: actual %.14g", row, actual)
		}
	}
	t.Logf("cross-checked %d exact tails against the independent integer reference CSV", len(rows)-1)
	if a, b := riskThresholds(7); a != 4 || b != 3 {
		t.Fatalf("7 members: native=%d, PBFT=%d", a, b)
	}
}
