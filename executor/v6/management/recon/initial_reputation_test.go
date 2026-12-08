package recon

import (
	"math"
	"testing"
)

func TestInitialReputationUsesLockedTruncation(t *testing.T) {
	for _, scenario := range []struct {
		mode string
		want float64
	}{{Paper, 0.575}, {AuthorCode, 0.75}} {
		config := OfflineConfig(scenario.mode, Exponential, Normal)
		draws := 0
		got := InitialScore(config, nil, func() float64 {
			draws++
			if draws == 1 {
				return 4
			}
			return .5
		})
		if !closeEnough(got, scenario.want) || draws != 2 {
			t.Fatalf("%s used an incorrect truncated-normal retry: %g (%d draws)", scenario.mode, got, draws)
		}
	}
	config := OfflineConfig(AuthorCode, Exponential, Exponential)
	exponential := []float64{1 - math.Exp(-2/.3), 1 - math.Exp(-.2/.3)}
	used := 0
	got := InitialScore(config, func() float64 {
		result := exponential[used]
		used++
		return result
	}, nil)
	if !closeEnough(got, .2) || used != 2 {
		t.Fatalf("incorrect truncated-exponential retry: %g (%d draws)", got, used)
	}
	config.Initial = Zero
	if got := InitialScore(config, nil, nil); got != 0 {
		t.Fatalf("candidate without external reputation started at %g", got)
	}
}
