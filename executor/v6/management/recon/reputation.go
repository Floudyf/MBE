package recon

import (
	"fmt"
	"math"
)

type Outcome string

const (
	NormalSuccess Outcome = "normal_success"
	Failure       Outcome = "failure"
	ForgedOutcome Outcome = "forged_outcome"
)

type ReputationChange struct {
	NodeID string  `json:"node_id"`
	Before float64 `json:"before"`
	After  float64 `json:"after"`
}

type Feedback struct {
	Round            int                `json:"round"`
	Outcome          Outcome            `json:"outcome"`
	PriorSuccessRate float64            `json:"prior_success_rate"`
	SuccessesBefore  int                `json:"successes_before"`
	SuccessesAfter   int                `json:"successes_after"`
	WindowSize       int                `json:"window_size"`
	Changes          []ReputationChange `json:"changes"`
}

func Reward(reputation, success, divisor float64) float64 {
	return reputation + (1-success)*(1-reputation)/divisor
}

func Penalty(reputation, success, divisor float64) float64 {
	return reputation - success*reputation/divisor
}

// SimulatedOutcome is for evaluation of offline scenarios. The online
// policy must derive feedback from authenticated observations.
func SimulatedOutcome(mode string, honest, committeeSize int) (Outcome, error) {
	if (mode != AuthorCode && mode != Paper) || committeeSize < 1 || honest < 0 || honest > committeeSize {
		return "", fmt.Errorf("invalid simulated committee: %s %d/%d honest", mode, honest, committeeSize)
	}
	if 3*honest > 2*committeeSize {
		return NormalSuccess, nil
	}
	if 3*honest < committeeSize || (mode == Paper && 3*honest == committeeSize) {
		return ForgedOutcome, nil
	}
	return Failure, nil
}

type successWindow struct {
	entries  []bool
	position int
	count    int
}

func (w *successWindow) record(success bool) {
	if w.entries[w.position] {
		w.count--
	}
	w.entries[w.position] = success
	if success {
		w.count++
	}
	w.position = (w.position + 1) % len(w.entries)
}

// InitialScore uses a stream dedicated to external reputations. Fault
// truth and the committee selection stream are supplied elsewhere.
func InitialScore(config Config, uniform, normal func() float64) float64 {
	switch config.Initial {
	case Normal:
		score := 0.5 + 0.15*normal()
		deviation := 0.15
		if config.Mode == AuthorCode {
			deviation = 0.5
		}
		for score < 0 || score > 1 {
			score = 0.5 + deviation*normal()
		}
		return score
	case Exponential:
		for {
			score := -0.3 * math.Log1p(-uniform())
			if score <= 1 {
				return score
			}
		}
	default:
		return 0
	}
}
