// Package rapidchain implements the committee-level reading of ePrint 2018/460 §4.6.3.
package rapidchain

import (
	"fmt"
	"slices"
	"sort"

	sim "metaverse-chainlab/executor/v6/management/committee_sim"
)

type Random interface{ IntN(int) int }

type JoinDecision struct {
	ID    int        `json:"id"`
	Shard int        `json:"shard"`
	Moves []sim.Move `json:"moves"`
}

type Audit struct {
	Active   []int          `json:"active_receivers"`
	Inactive []int          `json:"inactive_receivers"`
	Joined   []JoinDecision `json:"joined"`
	Left     []int          `json:"left"`
	Matrix   [][]int        `json:"migration_matrix"`
	Moves    int            `json:"cross_shard_moves"`
	NetMoved int            `json:"net_moved_members"`
}

// Reconfigure takes previously admitted identities only. Risk labels are not part of its input.
func Reconfigure(prior sim.Layout, churn sim.Churn, epoch, draw int, rng Random) (sim.Layout, Audit, error) {
	if epoch < 1 || draw < 1 || rng == nil {
		return nil, Audit{}, fmt.Errorf("positive epoch, draw and random stream required")
	}
	origin, err := sim.Placements(prior, epoch)
	if err != nil {
		return nil, Audit{}, err
	}
	events := make(map[int]bool)
	for _, id := range churn.Leave {
		if _, found := origin[id]; !found || events[id] {
			return nil, Audit{}, fmt.Errorf("invalid or duplicate departure %d", id)
		}
		events[id] = true
	}
	leave := slices.Clone(churn.Leave)
	slices.Sort(leave)
	state := make(sim.Layout, len(prior))
	old := make(sim.Layout, len(prior))
	order := make([]int, len(prior))
	for shard, members := range prior {
		order[shard] = shard
		for _, member := range members {
			if !events[member.ID] {
				old[shard] = append(old[shard], member)
			}
		}
		sort.Slice(old[shard], func(i, j int) bool { return old[shard][i].ID < old[shard][j].ID })
	}
	joins := slices.Clone(churn.Join)
	slices.Sort(joins)
	for _, id := range joins {
		if _, exists := origin[id]; id <= 0 || exists || events[id] {
			return nil, Audit{}, fmt.Errorf("invalid or duplicate join %d", id)
		}
		events[id] = true
	}
	if len(joins) > 0 && len(prior) < 4 {
		return nil, Audit{}, fmt.Errorf("joining requires two inactive destinations for I-to-I moves")
	}
	sort.SliceStable(order, func(i, j int) bool { return len(old[order[i]]) > len(old[order[j]]) })
	half := len(order) / 2
	audit := Audit{Active: order[:half], Inactive: order[half:], Left: leave,
		Matrix: make([][]int, len(order)), Joined: make([]JoinDecision, 0, len(joins))}
	for shard := range audit.Matrix {
		audit.Matrix[shard] = make([]int, len(order))
	}
	for _, id := range joins {
		step := JoinDecision{ID: id, Shard: audit.Active[rng.IntN(half)], Moves: make([]sim.Move, 0, draw*len(old))}
		state[step.Shard] = append(state[step.Shard], sim.Member{ID: id, JoinedEpoch: epoch})
		relocated := make(sim.Layout, len(old))
		for from := range old {
			if len(old[from]) < draw {
				return nil, Audit{}, fmt.Errorf("join %d: shard %d has %d eligible old members, draw %d", id, from, len(old[from]), draw)
			}
			for i := 0; i < draw; i++ {
				last := len(old[from]) - 1
				index := rng.IntN(last + 1)
				member := old[from][index]
				old[from][index] = old[from][last]
				old[from] = old[from][:last]
				excluded := slices.Index(audit.Inactive, from)
				choices := half
				if excluded >= 0 {
					choices--
				}
				destination := rng.IntN(choices)
				if excluded >= 0 && destination >= excluded {
					destination++
				}
				to := audit.Inactive[destination]
				relocated[to] = append(relocated[to], member)
				step.Moves = append(step.Moves, sim.Move{ID: member.ID, From: from, To: to})
				audit.Matrix[from][to]++
				audit.Moves++
			}
		}
		for shard := range old {
			old[shard] = append(old[shard], relocated[shard]...)
		}
		audit.Joined = append(audit.Joined, step)
	}
	for shard, members := range old {
		for _, member := range members {
			if origin[member.ID] != shard {
				audit.NetMoved++
			}
		}
		state[shard] = append(state[shard], members...)
		if state[shard] == nil {
			state[shard] = []sim.Member{}
		}
		sort.Slice(state[shard], func(i, j int) bool { return state[shard][i].ID < state[shard][j].ID })
	}
	return state, audit, nil
}
