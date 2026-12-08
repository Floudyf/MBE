package recon

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func closeEnough(a, b float64) bool { return math.Abs(a-b) < 1e-12 }

func TestPaperEquationsAndOfficialEqualityBoundaries(t *testing.T) {
	if !closeEnough(Reward(0.4, 0.7, 10), 0.418) || !closeEnough(Penalty(0.4, 0.7, 10), 0.372) {
		t.Fatal("paper equations (1) and (2) differ from the worked vector")
	}
	for _, test := range []struct {
		mode string
		h, m int
		want Outcome
	}{
		{AuthorCode, 2, 7, ForgedOutcome}, {AuthorCode, 3, 7, Failure}, {AuthorCode, 5, 7, NormalSuccess},
		{AuthorCode, 2, 6, Failure}, {AuthorCode, 4, 6, Failure}, {AuthorCode, 3, 4, NormalSuccess},
		{Paper, 2, 6, ForgedOutcome}, {Paper, 4, 6, Failure}, {Paper, 5, 6, NormalSuccess},
	} {
		got, err := SimulatedOutcome(test.mode, test.h, test.m)
		if err != nil || got != test.want {
			t.Fatalf("%+v: got %q (%v)", test, got, err)
		}
	}
}

func TestRepeatedRanksUseDifferentRules(t *testing.T) {
	stream := []int{2, 2, 9, 0}
	for _, test := range []struct {
		mode     string
		want     []int
		consumed int
	}{{Paper, []int{2, 1}, 2}, {AuthorCode, []int{2, 0}, 4}} {
		used := 0
		got, err := selectRanks(test.mode, 4, 2, func() int {
			value := stream[used]
			used++
			return value
		}, nil)
		if err != nil || !slices.Equal(test.want, got) || used != test.consumed {
			t.Fatalf("%s got %v after %d draws: %v", test.mode, got, used, err)
		}
	}
	got, err := selectRanks(Paper, 3, 3, func() int { return 0 }, nil)
	if err != nil || !slices.Equal(got, []int{0, 1, 2}) {
		t.Fatalf("paper should search down when no higher rank remains: %v %v", got, err)
	}
}

func TestLockedBootstrapParameters(t *testing.T) {
	exponential := OfflineConfig(AuthorCode, Exponential, Zero)
	if RankScale(exponential, 5000, 100) != 5000 || RankScale(exponential, 5000, 101) != 4500 ||
		!closeEnough(RankScale(exponential, 5000, 900), -5000/math.Log(0.05)) {
		t.Fatal("author exponential annealing boundary")
	}
	triangular := OfflineConfig(AuthorCode, Triangular, Zero)
	if RankScale(triangular, 5000, 100) != 10000 || RankScale(triangular, 5000, 101) != 9000 ||
		RankScale(triangular, 5000, 501) != 6000 {
		t.Fatal("author triangular annealing or floor")
	}
	triangular.Initial = Normal
	if RankScale(triangular, 17, 0) != 18 {
		t.Fatal("author external triangle uses Python 2 integer division")
	}
	paper := OfflineConfig(Paper, Triangular, Zero)
	if RankScale(paper, 5000, 0) != 50000 || RankScale(paper, 5000, 100) != 45000 ||
		RankScale(paper, 5000, 1000) != 6000 {
		t.Fatal("paper table 5 annealing")
	}
}

func TestWindowUsesPreviousOutcomesAndOnlyRevisesMembers(t *testing.T) {
	cfg := OfflineConfig(AuthorCode, Exponential, Zero)
	policy, err := New(cfg, []Candidate{{"alice", 0.4}, {"bob", 0.2}})
	if err != nil {
		t.Fatal(err)
	}
	for round := 1; round <= 102; round++ {
		outcome := NormalSuccess
		if round == 101 {
			outcome = ForgedOutcome
		}
		if round == 102 {
			outcome = Failure
		}
		feedback, err := policy.Observe(Observation{round, []string{"alice"}, outcome})
		if err != nil {
			t.Fatal(err)
		}
		if round == 1 && (feedback.PriorSuccessRate != 0 || feedback.SuccessesAfter != 1 ||
			!closeEnough(feedback.Changes[0].After, 0.46)) {
			t.Fatalf("warmup should use denominator 100: %+v", feedback)
		}
		if round == 101 && (feedback.PriorSuccessRate != 1 || feedback.SuccessesAfter != 99) {
			t.Fatalf("forgery must be rewarded while excluded from success count: %+v", feedback)
		}
		if round == 102 && (feedback.PriorSuccessRate != .99 || feedback.SuccessesAfter != 98 ||
			feedback.Changes[0].After >= feedback.Changes[0].Before) {
			t.Fatalf("failure should penalize with the previous rolling success rate: %+v", feedback)
		}
	}
	for _, candidate := range policy.Ranking() {
		if candidate.ID == "bob" && candidate.Reputation != 0.2 {
			t.Fatal("unselected candidate changed")
		}
	}
}

func TestCandidateLifecycleAndReplay(t *testing.T) {
	for _, mode := range []string{Paper, AuthorCode} {
		run := func() []string {
			t.Helper()
			cfg := OfflineConfig(mode, Triangular, Zero)
			policy, err := New(cfg, []Candidate{{"z", 0}, {"b", 0}, {"a", 0}})
			if err != nil {
				t.Fatal(err)
			}
			first := policy.Ranking()[0].ID
			if (mode == AuthorCode && first != "z") || (mode == Paper && first != "a") {
				t.Fatalf("incorrect tie break for %s: %s", mode, first)
			}
			if err := policy.Add(Candidate{"x", 0}); err != nil || !policy.Remove("b") {
				t.Fatalf("candidate changes: %v", err)
			}
			random := rand.New(rand.NewPCG(1, 2))
			eligible := func(id string) bool { return id != "z" }
			selected, err := policy.Select(2, eligible, random.Float64, nil)
			if err != nil || len(selected.Members) != 2 || slices.Contains(selected.Members, "b") ||
				slices.Contains(selected.Members, "z") || selected.Members[0] == selected.Members[1] {
				t.Fatalf("eligible unique selection: %+v %v", selected, err)
			}
			if _, err := policy.Select(3, eligible, random.Float64, nil); err == nil {
				t.Fatal("candidate shortage accepted")
			}
			if _, err := policy.Observe(Observation{2, selected.Members, NormalSuccess}); err == nil {
				t.Fatal("future observation accepted")
			}
			return selected.Members
		}
		if left, right := run(), run(); !slices.Equal(left, right) {
			t.Fatalf("%s did not replay: %v != %v", mode, left, right)
		}
	}
}
