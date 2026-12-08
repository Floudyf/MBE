package recon

import (
	"cmp"
	"fmt"
	"math"
	"slices"
)

type Candidate struct {
	ID         string  `json:"id"`
	Reputation float64 `json:"reputation"`
}

type Observation struct {
	Round   int      `json:"round"`
	Members []string `json:"members"`
	Outcome Outcome  `json:"outcome"`
}

type Selection struct {
	Scale   float64  `json:"scale"`
	Members []string `json:"members"`
}

// Policy has no access to fault schedules, clock time, or protocol I/O.
type Policy struct {
	config     Config
	scores     map[string]float64
	order      []string
	successes  successWindow
	lastRound  int
	orderDirty bool
}

func New(config Config, candidates []Candidate) (*Policy, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	p := &Policy{
		config:    config,
		scores:    make(map[string]float64, len(candidates)),
		order:     make([]string, 0, len(candidates)),
		successes: successWindow{entries: make([]bool, config.FeedbackWindow)},
	}
	for _, candidate := range candidates {
		if err := p.Add(candidate); err != nil {
			return nil, err
		}
	}
	return p, nil
}

func (p *Policy) Add(candidate Candidate) error {
	_, exists := p.scores[candidate.ID]
	if exists || candidate.ID == "" || math.IsNaN(candidate.Reputation) || candidate.Reputation < 0 || candidate.Reputation > 1 {
		return fmt.Errorf("invalid or duplicate ReCon candidate %q", candidate.ID)
	}
	p.scores[candidate.ID] = candidate.Reputation
	p.order = append(p.order, candidate.ID)
	p.orderDirty = true
	return nil
}

func (p *Policy) Remove(id string) bool {
	if _, exists := p.scores[id]; !exists {
		return false
	}
	delete(p.scores, id)
	p.order = slices.DeleteFunc(p.order, func(candidate string) bool { return id == candidate })
	return true
}

func (p *Policy) rank() {
	if !p.orderDirty {
		return
	}
	compare := func(a, b string) int { return cmp.Compare(p.scores[b], p.scores[a]) }
	if p.config.Mode == AuthorCode {
		slices.SortStableFunc(p.order, compare)
	} else {
		slices.SortFunc(p.order, func(a, b string) int {
			if score := compare(a, b); score != 0 {
				return score
			}
			return cmp.Compare(a, b)
		})
	}
	p.orderDirty = false
}

func (p *Policy) Ranking() []Candidate {
	p.rank()
	ranked := make([]Candidate, len(p.order))
	for index, id := range p.order {
		ranked[index] = Candidate{id, p.scores[id]}
	}
	return ranked
}

func (p *Policy) Observe(observation Observation) (Feedback, error) {
	if observation.Round != p.lastRound+1 || len(observation.Members) == 0 {
		return Feedback{}, fmt.Errorf("invalid ReCon observation round %d after %d", observation.Round, p.lastRound)
	}
	switch observation.Outcome {
	case NormalSuccess, Failure, ForgedOutcome:
	default:
		return Feedback{}, fmt.Errorf("unknown ReCon observation outcome %q", observation.Outcome)
	}
	seen := make(map[string]bool, len(observation.Members))
	for _, id := range observation.Members {
		if _, exists := p.scores[id]; !exists || seen[id] {
			return Feedback{}, fmt.Errorf("invalid or duplicate ReCon member %q", id)
		}
		seen[id] = true
	}
	// The reference's stable sort breaks ties using the ranking that
	// preceded this observation, even if no caller requested it.
	p.rank()
	successRate := float64(p.successes.count) / float64(len(p.successes.entries))
	feedback := Feedback{
		Round: observation.Round, Outcome: observation.Outcome, PriorSuccessRate: successRate,
		SuccessesBefore: p.successes.count, WindowSize: len(p.successes.entries),
		Changes: make([]ReputationChange, 0, len(observation.Members)),
	}
	for _, id := range observation.Members {
		before := p.scores[id]
		after := Reward(before, successRate, p.config.Divisor)
		if observation.Outcome == Failure {
			after = Penalty(before, successRate, p.config.Divisor)
		}
		p.scores[id] = after
		p.orderDirty = p.orderDirty || before != after
		feedback.Changes = append(feedback.Changes, ReputationChange{id, before, after})
	}
	p.successes.record(observation.Outcome == NormalSuccess)
	p.lastRound = observation.Round
	feedback.SuccessesAfter = p.successes.count
	return feedback, nil
}

// Select consumes a versioned caller-owned random stream of values in [0,1).
// A nil eligibility function means all candidates are eligible.
func (p *Policy) Select(size int, eligible func(string) bool, uniform func() float64, trace func(Draw)) (Selection, error) {
	p.rank()
	ordered := p.order
	if eligible != nil {
		ordered = make([]string, 0, len(p.order))
		for _, id := range p.order {
			if eligible(id) {
				ordered = append(ordered, id)
			}
		}
	}
	if uniform == nil {
		return Selection{}, fmt.Errorf("ReCon requires an explicit random stream")
	}
	scale := RankScale(p.config, len(ordered), p.lastRound)
	invalid := false
	ranks, err := selectRanks(p.config.Mode, len(ordered), size, func() int {
		sample := uniform()
		if !(sample >= 0 && sample < 1) {
			invalid = true
			return len(ordered)
		}
		return sampleRank(p.config, scale, sample)
	}, trace)
	if invalid {
		return Selection{}, fmt.Errorf("ReCon random sample outside [0,1)")
	}
	if err != nil {
		return Selection{}, err
	}
	members := make([]string, len(ranks))
	for index, rank := range ranks {
		members[index] = ordered[rank]
	}
	return Selection{Scale: scale, Members: members}, nil
}
