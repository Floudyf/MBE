package zhang2024

import (
	"fmt"
	"math/rand/v2"
	"sort"
	"strconv"
	"time"

	sim "metaverse-chainlab/executor/v6/management/committee_sim"
)

const ModelID = "zhang2024_reorganization_assumed_v1"
const EngineSchema = "mbe_zhang2024_offline_v1"

type Parameters struct {
	Nodes             int     `json:"nodes"`
	Shards            int     `json:"shards"`
	Epochs            int     `json:"epochs"`
	Alpha             float64 `json:"alpha0"`
	Joins             int     `json:"joins_per_epoch"`
	Leaves            int     `json:"leaves_per_epoch"`
	Observations      int     `json:"observations_per_epoch"`
	Rho               float64 `json:"rho"`
	Threshold         float64 `json:"expulsion_threshold"`
	Fraction          float64 `json:"extraction_fraction"`
	LeaderWeight      float64 `json:"leader_weight"`
	SupervisorWeight  float64 `json:"supervisor_weight"`
	InitialScore      float64 `json:"initial_score"`
	Profile           string  `json:"assumption_profile"`
	InitialLayoutMode string  `json:"initial_layout_mode"`
}

type Request struct {
	Parameters Parameters `json:"parameters"`
	Seeds      []string   `json:"seeds"`
	Trace      bool       `json:"trace"`
}

func (r Request) Validate() error {
	p := r.Parameters
	if p.Nodes < 4 || p.Nodes > 4000 || p.Shards < 2 || p.Shards > 16 || p.Shards%2 != 0 || p.Nodes%p.Shards != 0 || p.Epochs < 1 || p.Epochs > 10000 ||
		!(p.Alpha >= 0 && p.Alpha <= 1) || p.Joins < 0 || p.Joins > 10 || p.Leaves < 0 || p.Leaves > 10 || p.Observations < 1 || p.Observations > 20 ||
		!(p.Rho > 0 && p.Rho < 1) || !(p.Threshold >= 0 && p.Threshold <= 7) || !(p.Fraction > 0 && p.Fraction <= 1) ||
		!(p.LeaderWeight > 1 && p.LeaderWeight <= 10) || !(p.SupervisorWeight > 1 && p.SupervisorWeight <= 10) || !(p.InitialScore >= 0 && p.InitialScore <= 10) ||
		p.Profile != "v1" || (p.InitialLayoutMode != "shared" && p.InitialLayoutMode != "native_seniority") || len(r.Seeds) < 1 || len(r.Seeds) > 100 {
		return fmt.Errorf("invalid topology, profile, parameters or seed count")
	}
	count := p.Nodes + p.Joins*p.Epochs
	work := int64(count) * int64(p.Epochs) * int64(p.Observations)
	end := p.Nodes + (p.Joins-p.Leaves)*p.Epochs
	if count > 15000 || end < 0 || min(p.Nodes, end+p.Leaves-p.Joins) < p.Leaves || work*int64(len(r.Seeds)) > 100000000 || p.Shards*p.Epochs*len(r.Seeds) > 1000000 || r.Trace && (len(r.Seeds) != 1 || work > 20000) {
		return fmt.Errorf("churn or work budget exceeded")
	}
	seen := make(map[string]bool)
	for _, text := range r.Seeds {
		seed, err := strconv.ParseInt(text, 10, 64)
		if err != nil || strconv.FormatInt(seed, 10) != text || seen[text] {
			return fmt.Errorf("invalid or duplicate seed %q", text)
		}
		seen[text] = true
	}
	return nil
}

type Counts struct {
	UnsafeShards  int `json:"unsafe_shard_epochs"`
	DefinedShards int `json:"defined_shard_epochs"`
	UnsafeEpochs  int `json:"unsafe_epochs"`
	DefinedEpochs int `json:"defined_epochs"`
}
type ShardRisk struct {
	Size        int     `json:"size"`
	Risky       int     `json:"risky"`
	Weight      float64 `json:"weight"`
	RiskyWeight float64 `json:"risky_weight"`
}
type Epoch struct {
	Index        int           `json:"epoch"`
	Before       State         `json:"before"`
	After        State         `json:"after"`
	Observations []Observation `json:"observations"`
	Updated      Layout        `json:"updated"`
	Degenerate   bool          `json:"degenerate_normalization"`
	Expulsions   []Expulsion   `json:"expulsions"`
	External     sim.Churn     `json:"external"`
	Skipped      []int         `json:"skipped_departures"`
	Allocation   Allocation    `json:"allocation"`
	Risk         []ShardRisk   `json:"risk"`
	RoleValid    bool          `json:"role_valid"`
	DecisionNS   int64         `json:"decision_ns"`
}

type Sample struct {
	Seed              string      `json:"seed"`
	Status            string      `json:"status"`
	Termination       string      `json:"termination,omitempty"`
	InputDigest       string      `json:"exogenous_input_digest"`
	LayoutDigest      string      `json:"initial_layout_digest"`
	ObservationDigest string      `json:"observation_model_digest"`
	Native            Counts      `json:"reputation"`
	Collusion         Counts      `json:"collusion"`
	PBFT              Counts      `json:"pbft"`
	MaxRisk           *float64    `json:"max_risky_fraction"`
	ScoreSum          float64     `json:"reputation_sum"`
	Joined            int         `json:"joined"`
	Left              int         `json:"left"`
	Expelled          int         `json:"expelled"`
	HonestExpelled    int         `json:"honest_expelled"`
	Skipped           int         `json:"skipped_departure"`
	Extracted         int         `json:"selected_for_extraction"`
	Moves             int         `json:"cross_shard_moves"`
	NetMoved          int         `json:"net_moved_members"`
	RoleChanges       int         `json:"role_changes"`
	RoleUnavailable   int         `json:"role_unavailable_epochs"`
	ObservedEpochs    int         `json:"observed_epochs"`
	CompletedEpochs   int         `json:"completed_epochs"`
	Active            int         `json:"active_nodes"`
	EmptyShards       int         `json:"empty_shard_epochs"`
	SizeHistogram     map[int]int `json:"size_histogram"`
	DecisionNS        int64       `json:"decision_ns"`
	FailureRisk       []ShardRisk `json:"failure_layout_risk,omitempty"`
	Trace             []Epoch     `json:"epochs,omitempty"`
	RiskIDs           []int       `json:"risk_truth_ids,omitempty"`
	Capacity          []int       `json:"capacity_by_id,omitempty"`
}
type Result struct {
	Schema     string   `json:"schema_version"`
	Model      string   `json:"model"`
	Consumed   Request  `json:"consumed"`
	Replicates []Sample `json:"replicates"`
}

type environment struct {
	Layout sim.Layout
	Churn  []sim.Churn
	Risk   []bool
}

// Retain the frozen RapidChain generator order in shared mode without changing its engine.
func external(p Parameters, seed int64) environment {
	layoutRng := sim.Stream(seed, "multishard_layout_v1")
	churnRng := sim.Stream(seed, "multishard_churn_v1")
	riskRng := sim.Stream(seed, "multishard_risk_v1")
	n := p.Nodes + p.Joins*p.Epochs
	env := environment{Layout: make(sim.Layout, p.Shards), Churn: make([]sim.Churn, p.Epochs), Risk: make([]bool, n+1)}
	active := make([]int, p.Nodes)
	for i := range active {
		active[i] = i + 1
	}
	for _, index := range riskRng.Perm(p.Nodes)[:int(float64(p.Nodes)*p.Alpha)] {
		env.Risk[index+1] = true
	}
	for id := p.Nodes + 1; id <= n; id++ {
		env.Risk[id] = riskRng.Float64() < p.Alpha
	}
	if p.InitialLayoutMode == "shared" {
		for i, index := range layoutRng.Perm(p.Nodes) {
			shard := i % p.Shards
			env.Layout[shard] = append(env.Layout[shard], sim.Member{ID: index + 1})
		}
	} else {
		senior := p.Nodes / p.Shards
		for i := 0; i < senior; i++ {
			env.Layout[0] = append(env.Layout[0], sim.Member{ID: i + 1})
		}
		for i, index := range layoutRng.Perm(p.Nodes - senior) {
			shard := i%(p.Shards-1) + 1
			env.Layout[shard] = append(env.Layout[shard], sim.Member{ID: senior + index + 1})
		}
	}
	next := p.Nodes + 1
	for i := range env.Churn {
		for j := 0; j < p.Leaves; j++ {
			index := churnRng.IntN(len(active))
			last := len(active) - 1
			env.Churn[i].Leave = append(env.Churn[i].Leave, active[index])
			active[index] = active[last]
			active = active[:last]
		}
		for j := 0; j < p.Joins; j++ {
			env.Churn[i].Join = append(env.Churn[i].Join, next)
			active = append(active, next)
			next++
		}
	}
	return env
}

func observe(layout Layout, risky []bool, count int, rng *rand.Rand) []Observation {
	var output []Observation
	for range count {
		for _, members := range layout {
			ordered := make([]Node, len(members))
			for rank, index := range rng.Perm(len(members)) {
				ordered[rank] = members[index]
			}
			// Efficiency is monotone by C: levels 1, 2, 3 correspond to 1/3, 1/2 and 1.
			sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].C > ordered[j].C })
			for rank, node := range ordered {
				output = append(output, Observation{ID: node.ID, Rank: rank + 1, Count: len(ordered), Correct: !risky[node.ID]})
			}
		}
	}
	return output
}

func decide(p Parameters, state State, observations []Observation, churn sim.Churn, capacity []int, rng Random) (Epoch, error) {
	e := Epoch{Before: state, Observations: observations, External: churn}
	updated, degenerate, err := UpdateReputation(state, observations, p.Rho, p.LeaderWeight, p.SupervisorWeight)
	if err != nil {
		return e, err
	}
	e.Updated, e.Degenerate = updated, degenerate
	electorate := make([]int, 0, len(state.Shards[state.Supervisor]))
	var unanimous []Vote
	for _, node := range state.Shards[state.Supervisor] {
		electorate = append(electorate, node.ID)
		unanimous = append(unanimous, Vote{Voter: node.ID, Approve: true})
	}
	votes := make(map[int][]Vote)
	for _, nodes := range updated {
		for _, node := range nodes {
			if node.Score < p.Threshold {
				votes[node.ID] = unanimous
			}
		}
	}
	layout, expulsions, err := Expel(updated, electorate, votes, p.Threshold)
	if err != nil {
		return e, err
	}
	e.Expulsions = expulsions
	if e.Skipped, err = depart(layout, churn.Leave); err != nil {
		return e, err
	}
	admitted := make([]Node, 0, len(churn.Join))
	for _, id := range churn.Join {
		admitted = append(admitted, Admit(id, capacity[id], p.Threshold))
	}
	next, supervisor, allocation, err := Reorganize(layout, state.Roles, admitted, p.Fraction, rng)
	if err != nil {
		return e, err
	}
	roles, err := Elect(next, state.Roles, rng)
	e.After, e.Allocation, e.RoleValid = State{Shards: next, Supervisor: supervisor, Roles: roles}, allocation, err == nil
	return e, err
}

func depart(layout Layout, ids []int) ([]int, error) {
	current, err := roster(layout)
	if err != nil {
		return nil, err
	}
	scheduled := make(map[int]bool)
	var skipped []int
	for _, id := range ids {
		if scheduled[id] {
			return nil, fmt.Errorf("duplicate departure %d", id)
		}
		scheduled[id] = true
		if _, ok := current[id]; !ok {
			skipped = append(skipped, id)
		}
	}
	for shard, nodes := range layout {
		out := nodes[:0]
		for _, node := range nodes {
			if !scheduled[node.ID] {
				out = append(out, node)
			}
		}
		layout[shard] = out
	}
	return skipped, nil
}

func Run(request Request) (Result, error) {
	if err := request.Validate(); err != nil {
		return Result{}, err
	}
	result := Result{Schema: EngineSchema, Model: ModelID, Consumed: request}
	for _, seed := range request.Seeds {
		sample, err := runSeed(request.Parameters, seed, request.Trace)
		if err != nil {
			return Result{}, err
		}
		result.Replicates = append(result.Replicates, sample)
	}
	return result, nil
}

func runSeed(p Parameters, text string, trace bool) (Sample, error) {
	seed, _ := strconv.ParseInt(text, 10, 64)
	env := external(p, seed)
	layoutDigest, err := sim.Digest(env.Layout)
	if err != nil {
		return Sample{}, err
	}
	inputDigest, err := sim.Digest(env)
	if err != nil {
		return Sample{}, err
	}
	performanceRNG := sim.Stream(seed, "zhang2024_capacity_v1")
	observeRNG := sim.Stream(seed, "zhang2024_observations_v1")
	decideRNG := sim.Stream(seed, ModelID)
	capacity := make([]int, len(env.Risk))
	for i := 1; i < len(capacity); i++ {
		capacity[i] = performanceRNG.IntN(3) + 1
	}
	obsDigest, err := sim.Digest(struct {
		Model    string
		Count    int
		Capacity []int
	}{"binary_correctness_efficiency_rank_v1", p.Observations, capacity})
	if err != nil {
		return Sample{}, err
	}
	sample := Sample{Seed: text, Status: "completed", InputDigest: inputDigest, LayoutDigest: layoutDigest, ObservationDigest: obsDigest, Active: p.Nodes, SizeHistogram: make(map[int]int)}
	if trace {
		sample.Capacity = capacity
		for id, bad := range env.Risk {
			if bad {
				sample.RiskIDs = append(sample.RiskIDs, id)
			}
		}
	}
	layout := make(Layout, p.Shards)
	for shard, members := range env.Layout {
		for _, node := range members {
			layout[shard] = append(layout[shard], Node{ID: node.ID, C: capacity[node.ID], Score: p.InitialScore})
		}
	}
	roles, err := Elect(layout, nil, decideRNG)
	if err != nil {
		sample.Status, sample.Termination, sample.RoleUnavailable = "failed", err.Error(), 1
		return sample, nil
	}
	state := State{Shards: layout, Roles: roles, Supervisor: topShard(shardTotals(layout))}
	if p.InitialLayoutMode == "native_seniority" {
		state.Supervisor = 0
	}
	for index, churn := range env.Churn {
		observations := observe(state.Shards, env.Risk, p.Observations, observeRNG)
		start := time.Now()
		epoch, err := decide(p, state, observations, churn, capacity, decideRNG)
		epoch.Index, epoch.DecisionNS = index+1, time.Since(start).Nanoseconds()
		if epoch.After.Shards == nil {
			return Sample{}, fmt.Errorf("epoch %d: %w", index+1, err)
		}
		sample.record(&epoch, env.Risk)
		if trace {
			sample.Trace = append(sample.Trace, epoch)
		}
		if err != nil {
			sample.Status, sample.Termination = "failed", fmt.Sprintf("epoch %d: %v", index+1, err)
			sample.FailureRisk = epoch.Risk
			break
		}
		state = epoch.After
	}
	return sample, nil
}

func (s *Sample) record(e *Epoch, risky []bool) {
	s.ObservedEpochs++
	s.DecisionNS += e.DecisionNS
	s.Joined += len(e.External.Join)
	s.Left += len(e.External.Leave) - len(e.Skipped)
	s.Skipped += len(e.Skipped)
	for _, vote := range e.Expulsions {
		if vote.Removed {
			s.Expelled++
			if !risky[vote.ID] {
				s.HonestExpelled++
			}
		}
	}
	s.Extracted += len(e.Allocation.Extracted)
	s.Moves += len(e.Allocation.Moves)
	s.NetMoved += len(e.Allocation.Moves)
	e.Risk = scoreLayout(e.After.Shards, risky)
	s.Active = 0
	for _, shard := range e.Risk {
		s.Active += shard.Size
		s.SizeHistogram[shard.Size]++
		if shard.Size == 0 {
			s.EmptyShards++
		}
	}
	if !e.RoleValid {
		s.RoleUnavailable++
		return
	}
	s.CompletedEpochs++
	for shard, roles := range e.After.Roles {
		if roles != e.Before.Roles[shard] {
			s.RoleChanges++
		}
	}
	var weightedDefined, weightedBad, collusionBad, pbftDefined, pbftBad int
	for _, shard := range e.Risk {
		if shard.Size == 0 {
			continue
		}
		s.ScoreSum += shard.Weight
		fraction := float64(shard.Risky) / float64(shard.Size)
		if s.MaxRisk == nil || *s.MaxRisk < fraction {
			s.MaxRisk = &fraction
		}
		pbftDefined++
		if pbftUnsafe(shard.Risky, shard.Size) {
			pbftBad++
		}
		if shard.Weight <= 0 {
			continue
		}
		weightedDefined++
		if reputationUnsafe(shard.RiskyWeight, shard.Weight) {
			weightedBad++
		}
		if collusionUnsafe(shard.RiskyWeight, shard.Weight) {
			collusionBad++
		}
	}
	s.Native.add(weightedDefined, weightedBad)
	s.Collusion.add(weightedDefined, collusionBad)
	s.PBFT.add(pbftDefined, pbftBad)
}

func scoreLayout(layout Layout, risky []bool) []ShardRisk {
	out := make([]ShardRisk, len(layout))
	for shard, nodes := range layout {
		out[shard].Size = len(nodes)
		for _, node := range nodes {
			out[shard].Weight += node.Score
			if risky[node.ID] {
				out[shard].Risky++
				out[shard].RiskyWeight += node.Score
			}
		}
	}
	return out
}

func pbftUnsafe(b, n int) bool           { return n > 0 && b > (n-1)/3 }
func reputationUnsafe(b, n float64) bool { return n > 0 && 3*b > n }
func collusionUnsafe(b, n float64) bool  { return n > 0 && 100*b >= 51*n }
func (c *Counts) add(defined, unsafe int) {
	c.DefinedShards += defined
	c.UnsafeShards += unsafe
	if defined > 0 {
		c.DefinedEpochs++
	}
	if unsafe > 0 {
		c.UnsafeEpochs++
	}
}
