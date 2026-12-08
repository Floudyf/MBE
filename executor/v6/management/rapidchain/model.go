package rapidchain

import (
	"fmt"
	"math"
	"strconv"
	"time"

	sim "metaverse-chainlab/executor/v6/management/committee_sim"
)

const ModelID = "rapidchain_bounded_cuckoo_v1"
const EngineSchema = "mbe_rapidchain_offline_v1"

type Parameters struct {
	Nodes        int     `json:"nodes"`
	Shards       int     `json:"shards"`
	Epochs       int     `json:"epochs"`
	Alpha        float64 `json:"alpha0"`
	Joins        int     `json:"joins_per_epoch"`
	Leaves       int     `json:"leaves_per_epoch"`
	Draw         int     `json:"cuckoo_draw"`
	Observations int     `json:"observations_per_epoch"`
}

type Request struct {
	Parameters Parameters `json:"parameters"`
	Seeds      []string   `json:"seeds"`
	Trace      bool       `json:"trace"`
}

func (r Request) Validate() error {
	p := r.Parameters
	if p.Nodes < 4 || p.Nodes > 4000 || p.Shards < 2 || p.Shards > 16 || p.Shards%2 != 0 || p.Nodes%p.Shards != 0 ||
		p.Epochs < 1 || p.Epochs > 10000 || math.IsNaN(p.Alpha) || p.Alpha < 0 || p.Alpha > 1 ||
		p.Joins < 0 || p.Joins > 10 || p.Leaves < 0 || p.Leaves > 10 || p.Draw < 1 || p.Draw > 5 || p.Observations != 0 ||
		p.Joins > 0 && p.Shards < 4 || len(r.Seeds) < 1 || len(r.Seeds) > 100 ||
		p.Nodes+(p.Joins-p.Leaves)*p.Epochs < 0 || p.Nodes+p.Joins*p.Epochs > 15000 ||
		p.Shards*p.Epochs*len(r.Seeds) > 1000000 || max(p.Nodes, p.Nodes+(p.Joins-p.Leaves)*p.Epochs)*p.Epochs*len(r.Seeds) > 100000000 ||
		r.Trace && (len(r.Seeds) != 1 || (p.Nodes+p.Joins*p.Epochs)*p.Epochs > 20000) {
		return fmt.Errorf("invalid topology, churn, observation, risk or work budget")
	}
	seen := make(map[string]bool)
	for _, value := range r.Seeds {
		seed, err := strconv.ParseInt(value, 10, 64)
		if err != nil || strconv.FormatInt(seed, 10) != value || seen[value] {
			return fmt.Errorf("invalid or duplicate int64 seed: %q", value)
		}
		seen[value] = true
	}
	return nil
}

type RiskCounts struct {
	UnsafeShards  int `json:"unsafe_shard_epochs"`
	DefinedShards int `json:"defined_shard_epochs"`
	UnsafeEpochs  int `json:"unsafe_epochs"`
	DefinedEpochs int `json:"defined_epochs"`
}

type ShardRisk struct {
	Size  int `json:"size"`
	Risky int `json:"risky"`
}

type Epoch struct {
	Index  int         `json:"epoch"`
	Shards []ShardRisk `json:"shards"`
	Churn  *sim.Churn  `json:"churn,omitempty"`
	Before sim.Layout  `json:"before,omitempty"`
	After  sim.Layout  `json:"after,omitempty"`
	Audit  *Audit      `json:"audit,omitempty"`
}

type Sample struct {
	Seed          string      `json:"seed"`
	InputDigest   string      `json:"exogenous_input_digest"`
	LayoutDigest  string      `json:"initial_layout_digest"`
	Native        RiskCounts  `json:"native"`
	Common        RiskCounts  `json:"pbft"`
	MaxRisk       *float64    `json:"max_risky_fraction"`
	Moves         int         `json:"cross_shard_moves"`
	NetMoved      int         `json:"net_moved_members"`
	Joined        int         `json:"joined"`
	Left          int         `json:"left"`
	EmptyShards   int         `json:"empty_shard_epochs"`
	SizeHistogram map[int]int `json:"size_histogram"`
	DecisionNs    int64       `json:"decision_ns"`
	Epochs        []Epoch     `json:"epochs,omitempty"`
}

type Result struct {
	Schema     string   `json:"schema_version"`
	Model      string   `json:"model"`
	Consumed   Request  `json:"consumed"`
	Replicates []Sample `json:"replicates"`
}

// Run executes a frozen request. Only the post-decision scorer receives risk labels.
func Run(request Request) (Result, error) {
	if err := request.Validate(); err != nil {
		return Result{}, err
	}
	result := Result{Schema: EngineSchema, Model: ModelID, Consumed: request}
	for _, seed := range request.Seeds {
		sample, err := runSeed(request.Parameters, seed, request.Trace)
		if err != nil {
			return Result{}, fmt.Errorf("seed %s: %w", seed, err)
		}
		result.Replicates = append(result.Replicates, sample)
	}
	return result, nil
}

func runSeed(p Parameters, seedText string, trace bool) (Sample, error) {
	seed, _ := strconv.ParseInt(seedText, 10, 64)
	layoutRng := sim.Stream(seed, "multishard_layout_v1")
	churnRng := sim.Stream(seed, "multishard_churn_v1")
	riskRng := sim.Stream(seed, "multishard_risk_v1")
	decisionRng := sim.Stream(seed, ModelID)
	count := p.Nodes + p.Joins*p.Epochs
	active := make([]int, p.Nodes)
	risky := make([]bool, count+1)
	for index := range active {
		active[index] = index + 1
	}
	initialRisk := riskRng.Perm(p.Nodes)
	for _, index := range initialRisk[:int(float64(p.Nodes)*p.Alpha)] {
		risky[index+1] = true
	}
	for id := p.Nodes + 1; id <= count; id++ {
		risky[id] = riskRng.Float64() < p.Alpha
	}
	layout := make(sim.Layout, p.Shards)
	for i, index := range layoutRng.Perm(p.Nodes) {
		shard := i % p.Shards
		layout[shard] = append(layout[shard], sim.Member{ID: index + 1})
	}
	plan := make([]sim.Churn, p.Epochs)
	nextID := p.Nodes + 1
	for epoch := range plan {
		if len(active) < p.Leaves {
			return Sample{}, fmt.Errorf("epoch %d: departures exceed active population", epoch+1)
		}
		for i := 0; i < p.Leaves; i++ {
			index := churnRng.IntN(len(active))
			last := len(active) - 1
			plan[epoch].Leave = append(plan[epoch].Leave, active[index])
			active[index] = active[last]
			active = active[:last]
		}
		for i := 0; i < p.Joins; i++ {
			plan[epoch].Join = append(plan[epoch].Join, nextID)
			active = append(active, nextID)
			nextID++
		}
	}
	layoutDigest, err := sim.Digest(layout)
	if err != nil {
		return Sample{}, err
	}
	inputDigest, err := sim.Digest(struct {
		Layout sim.Layout
		Churn  []sim.Churn
		Risk   []bool
	}{layout, plan, risky})
	if err != nil {
		return Sample{}, err
	}
	sample := Sample{Seed: seedText, InputDigest: inputDigest, LayoutDigest: layoutDigest, SizeHistogram: make(map[int]int)}
	for index, event := range plan {
		before := layout
		start := time.Now()
		next, audit, err := Reconfigure(before, event, index+1, p.Draw, decisionRng)
		sample.DecisionNs += time.Since(start).Nanoseconds()
		if err != nil {
			return Sample{}, fmt.Errorf("epoch %d: %w", index+1, err)
		}
		sample.score(index+1, next, risky, trace, event, before, audit)
		layout = next
	}
	return sample, nil
}

func (sample *Sample) score(index int, layout sim.Layout, risky []bool, trace bool, event sim.Churn, before sim.Layout, audit Audit) {
	sample.Joined += len(audit.Joined)
	sample.Left += len(audit.Left)
	sample.Moves += audit.Moves
	sample.NetMoved += audit.NetMoved
	epoch := Epoch{Index: index, Shards: make([]ShardRisk, len(layout))}
	defined, native, common := false, false, false
	for shard, nodes := range layout {
		size := len(nodes)
		sample.SizeHistogram[size]++
		if size == 0 {
			sample.EmptyShards++
			continue
		}
		defined = true
		risk := 0
		for _, node := range nodes {
			if risky[node.ID] {
				risk++
			}
		}
		epoch.Shards[shard] = ShardRisk{Size: size, Risky: risk}
		fraction := float64(risk) / float64(size)
		if sample.MaxRisk == nil || fraction > *sample.MaxRisk {
			sample.MaxRisk = &fraction
		}
		a, b := riskThresholds(size)
		sample.Native.DefinedShards++
		sample.Common.DefinedShards++
		if risk >= a {
			sample.Native.UnsafeShards++
			native = true
		}
		if risk >= b {
			sample.Common.UnsafeShards++
			common = true
		}
	}
	if defined {
		sample.Native.DefinedEpochs++
		sample.Common.DefinedEpochs++
	}
	if native {
		sample.Native.UnsafeEpochs++
	}
	if common {
		sample.Common.UnsafeEpochs++
	}
	if trace {
		epoch.Before, epoch.After, epoch.Churn, epoch.Audit = before, layout, &event, &audit
		sample.Epochs = append(sample.Epochs, epoch)
	}
}
