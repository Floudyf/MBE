package recon

import (
	"errors"
	"math"
)

type Draw struct {
	SampledRank int  `json:"sampled_rank"`
	Selected    *int `json:"selected_rank,omitempty"`
}

// RankScale is the scale of the untruncated law. Sampling discards ranks
// outside [0, population), including draws in the tail of that law.
func RankScale(config Config, population, completedRounds int) float64 {
	n := float64(population)
	terminal := -n / math.Log(0.05)
	if config.Distribution == Triangular {
		terminal = 1.2 * n
	}
	if config.Schedule == AuthorOriginal {
		if config.Initial != Zero {
			if config.Distribution == Triangular {
				return float64(population + population/10)
			}
			return terminal
		}
		steps := max(0, (completedRounds-1)/100)
		if config.Distribution == Triangular {
			length := 2*n - 1000*float64(steps)
			if length <= n {
				return float64(population + population/5)
			}
			return length
		}
		return max(terminal, n-500*float64(steps))
	}
	if config.Schedule == PaperExperiment && config.Initial == Zero {
		steps := completedRounds / 100
		if config.Distribution == Triangular {
			return max(terminal, (10-float64(steps))*n)
		}
		// Section 4.1 stops once at least 90% of the law lies below N.
		stepsToLimit := math.Ceil((n + n/math.Log(0.1)) / 500)
		return max(terminal, n-500*min(float64(steps), stepsToLimit))
	}
	if config.Schedule == MBEInterpolated {
		start := n
		if config.Distribution == Triangular {
			start = 2 * n
		}
		progress := min(1, float64(completedRounds)/float64(config.WarmupRounds))
		return start + (terminal-start)*progress
	}
	return terminal
}

func sampleRank(config Config, scale, uniform float64) int {
	if config.Distribution == Triangular {
		return int(math.Floor(scale * -math.Expm1(0.5*math.Log1p(-uniform))))
	}
	return int(math.Floor(-scale * math.Log1p(-uniform)))
}

func selectRanks(mode string, population, size int, sample func() int, trace func(Draw)) ([]int, error) {
	if size < 1 || population < size {
		return nil, errors.New("insufficient eligible candidates")
	}
	selected := make([]int, 0, size)
	occupied := make([]bool, population)
	for attempts := 0; len(selected) < size && attempts < 1_000_000; attempts++ {
		sampled := sample()
		rank := sampled
		if rank >= 0 && rank < population && occupied[rank] && mode == Paper {
			for rank >= 0 && occupied[rank] {
				rank--
			}
			if rank < 0 {
				rank = sampled + 1
				for rank < population && occupied[rank] {
					rank++
				}
			}
		}
		if rank < 0 || rank >= population || occupied[rank] {
			if trace != nil {
				trace(Draw{SampledRank: sampled})
			}
			continue
		}
		occupied[rank] = true
		selected = append(selected, rank)
		if trace != nil {
			trace(Draw{SampledRank: sampled, Selected: &rank})
		}
	}
	if len(selected) != size {
		return nil, errors.New("ReCon draw limit reached without a full committee")
	}
	return selected, nil
}
