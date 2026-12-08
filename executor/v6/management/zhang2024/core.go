// Package zhang2024 implements the paper mechanism with assumption_profile_v1.
package zhang2024

import (
	"fmt"
	"math"
	"slices"
	"sort"
)

type Node struct {
	ID    int     `json:"id"`
	C     int     `json:"capacity"`
	Delta float64 `json:"delta"`
	Score float64 `json:"score"`
}

type Layout [][]Node
type Roles struct {
	Leader    int `json:"leader"`
	Alternate int `json:"alternate"`
}
type State struct {
	Shards     Layout  `json:"shards"`
	Roles      []Roles `json:"roles"`
	Supervisor int     `json:"supervisor"`
}

type Observation struct {
	ID      int  `json:"id"`
	Rank    int  `json:"rank"`
	Count   int  `json:"count"`
	Correct bool `json:"correct"`
}

type Vote struct {
	Voter   int  `json:"voter"`
	Approve bool `json:"approve"`
}

type Expulsion struct {
	ID         int     `json:"id"`
	Score      float64 `json:"score"`
	Approvals  int     `json:"approvals"`
	Electorate int     `json:"electorate"`
	Removed    bool    `json:"removed"`
}

type Movement struct {
	ID   int `json:"id"`
	From int `json:"from"`
	To   int `json:"to"`
}

type Allocation struct {
	Trusted        []int      `json:"trusted"`
	Extracted      []int      `json:"extracted"`
	MissingLeaders []int      `json:"missing_leaders"`
	Moves          []Movement `json:"moves"`
}

type Random interface{ IntN(int) int }

func copyLayout(input Layout) Layout {
	result := make(Layout, len(input))
	for i := range input {
		result[i] = slices.Clone(input[i])
		if result[i] == nil {
			result[i] = []Node{}
		}
	}
	return result
}

func roster(layout Layout) (map[int]int, error) {
	byID := make(map[int]int)
	for shard, nodes := range layout {
		for _, node := range nodes {
			_, duplicate := byID[node.ID]
			if duplicate || node.ID < 1 || node.C < 1 || node.C > 3 || math.IsNaN(node.Delta) || math.IsInf(node.Delta, 0) || !(node.Score >= 0 && node.Score <= 10) {
				return nil, fmt.Errorf("invalid or duplicate node %d", node.ID)
			}
			byID[node.ID] = shard
		}
	}
	return byID, nil
}

// UpdateReputation applies one historical decay even if many observations arrived.
func UpdateReputation(state State, observed []Observation, rho, leaderWeight, supervisorWeight float64) (Layout, bool, error) {
	byID, err := roster(state.Shards)
	if err != nil {
		return nil, false, err
	}
	if len(state.Roles) != len(state.Shards) || state.Supervisor < 0 || state.Supervisor >= len(state.Shards) || !(rho > 0 && rho < 1) || !(leaderWeight > 1 && supervisorWeight > 1) {
		return nil, false, fmt.Errorf("invalid reputation state or profile")
	}
	scores := make(map[int]float64)
	for _, event := range observed {
		shard, ok := byID[event.ID]
		if !ok || event.Rank < 1 || event.Rank > event.Count || event.Count > len(state.Shards[shard]) {
			return nil, false, fmt.Errorf("invalid observation for %d", event.ID)
		}
		weight := 1.0
		if state.Roles[shard].Leader == event.ID {
			weight = leaderWeight
		}
		if shard == state.Supervisor {
			weight = max(weight, supervisorWeight)
		}
		contribution := (1 - float64(event.Rank-1)/float64(event.Count)) * weight
		if !event.Correct {
			contribution = -contribution
		}
		scores[event.ID] += contribution
	}
	out := copyLayout(state.Shards)
	low, high := math.Inf(1), math.Inf(-1)
	for i := range out {
		for j := range out[i] {
			node := &out[i][j]
			node.Delta = rho*node.Delta + (1-rho)*scores[node.ID]*float64(node.C)
			low, high = min(low, node.Delta), max(high, node.Delta)
		}
	}
	if high <= low {
		return out, true, nil
	}
	for i := range out {
		for j := range out[i] {
			out[i][j].Score = 10 * ((out[i][j].Delta - low) / (high - low))
		}
	}
	return out, false, nil
}

// Expel uses the epoch-start electorate including absent voters.
func Expel(layout Layout, electorate []int, votes map[int][]Vote, threshold float64) (Layout, []Expulsion, error) {
	eligible := make(map[int]bool, len(electorate))
	for _, id := range electorate {
		if id <= 0 || eligible[id] {
			return nil, nil, fmt.Errorf("invalid electorate")
		}
		eligible[id] = true
	}
	if len(eligible) == 0 {
		return nil, nil, fmt.Errorf("empty supervisory electorate")
	}
	if _, err := roster(layout); err != nil {
		return nil, nil, err
	}
	out := make(Layout, len(layout))
	var decisions []Expulsion
	for i, nodes := range layout {
		out[i] = []Node{}
		for _, node := range nodes {
			if node.Score >= threshold {
				out[i] = append(out[i], node)
				continue
			}
			decision := Expulsion{ID: node.ID, Score: node.Score, Electorate: len(electorate)}
			seen := make(map[int]bool)
			for _, vote := range votes[node.ID] {
				if !eligible[vote.Voter] || seen[vote.Voter] {
					return nil, nil, fmt.Errorf("invalid vote for %d", node.ID)
				}
				seen[vote.Voter] = true
				if vote.Approve {
					decision.Approvals++
				}
			}
			decision.Removed = decision.Approvals > decision.Electorate/2
			decisions = append(decisions, decision)
			if !decision.Removed {
				out[i] = append(out[i], node)
			}
		}
	}
	return out, decisions, nil
}

func Admit(id, capacity int, threshold float64) Node {
	return Node{ID: id, C: capacity, Score: threshold + float64(capacity)}
}

func shardTotals(layout Layout) []float64 {
	totals := make([]float64, len(layout))
	for i, nodes := range layout {
		for _, node := range nodes {
			totals[i] += node.Score
		}
	}
	return totals
}

func topShard(totals []float64) int {
	best := 0
	for i, value := range totals {
		if value > totals[best] {
			best = i
		}
	}
	return best
}

func byScore(nodes []Node) {
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].Score == nodes[j].Score {
			return nodes[i].ID < nodes[j].ID
		}
		return nodes[i].Score > nodes[j].Score
	})
}

func Reorganize(layout Layout, roles []Roles, joins []Node, fraction float64, rng Random) (Layout, int, Allocation, error) {
	if len(layout) < 2 || len(layout)%2 != 0 || len(roles) != len(layout) || !(fraction > 0 && fraction <= 1) || rng == nil {
		return nil, 0, Allocation{}, fmt.Errorf("invalid reorganization inputs")
	}
	origin, err := roster(layout)
	if err != nil {
		return nil, 0, Allocation{}, err
	}
	seen := make(map[int]bool)
	if _, err := roster(Layout{joins}); err != nil {
		return nil, 0, Allocation{}, err
	}
	for _, member := range joins {
		if _, ok := origin[member.ID]; ok || seen[member.ID] {
			return nil, 0, Allocation{}, fmt.Errorf("join already active: %d", member.ID)
		}
		seen[member.ID] = true
	}
	result := copyLayout(layout)
	totals := shardTotals(result)
	order := make([]int, len(layout))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return totals[order[i]] > totals[order[j]] })
	audit := Allocation{Trusted: order[:len(order)/2], Extracted: []int{}, Moves: []Movement{}}
	pool := slices.Clone(joins)
	for _, shard := range audit.Trusted {
		nodes := result[shard]
		if len(nodes) == 0 {
			audit.MissingLeaders = append(audit.MissingLeaders, shard)
			continue
		}
		sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
		n := max(1, int(fraction*float64(len(nodes))))
		for i := 0; i < n; i++ {
			pick := -1
			if i == 0 {
				pick = slices.IndexFunc(nodes, func(node Node) bool { return node.ID == roles[shard].Leader })
				if pick < 0 {
					audit.MissingLeaders = append(audit.MissingLeaders, shard)
				}
			}
			if pick < 0 {
				pick = rng.IntN(len(nodes))
			}
			member := nodes[pick]
			nodes = slices.Delete(nodes, pick, pick+1)
			audit.Extracted = append(audit.Extracted, member.ID)
			pool = append(pool, member)
		}
		result[shard] = nodes
	}
	totals = shardTotals(result)
	byScore(pool)
	for _, node := range pool {
		to := 0
		for shard, total := range totals {
			if total < totals[to] {
				to = shard
			}
		}
		if from, old := origin[node.ID]; old && from != to {
			audit.Moves = append(audit.Moves, Movement{ID: node.ID, From: from, To: to})
		}
		result[to] = append(result[to], node)
		totals[to] += node.Score
	}
	return result, topShard(totals), audit, nil
}

func Elect(layout Layout, previous []Roles, rng Random) ([]Roles, error) {
	excluded := make(map[int]bool)
	for _, role := range previous {
		excluded[role.Leader] = true
	}
	roles := make([]Roles, len(layout))
	for i, members := range layout {
		ordered := slices.Clone(members)
		byScore(ordered)
		candidates := slices.DeleteFunc(ordered[:(len(ordered)+1)/2], func(node Node) bool { return excluded[node.ID] })
		if len(candidates) < 2 {
			return nil, fmt.Errorf("shard %d: fewer than two eligible leader candidates", i)
		}
		index := rng.IntN(len(candidates))
		leader := candidates[index].ID
		candidates = slices.Delete(candidates, index, index+1)
		roles[i] = Roles{Leader: leader, Alternate: candidates[rng.IntN(len(candidates))].ID}
	}
	return roles, nil
}

func ReplaceLeader(roles Roles, timeout, approved bool) (Roles, bool) {
	if !timeout || !approved || roles.Alternate == 0 || roles.Alternate == roles.Leader {
		return roles, false
	}
	return Roles{Leader: roles.Alternate}, true
}
