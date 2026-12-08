// mbe-recon-model runs offline ReCon models without starting a network node.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sync"

	"metaverse-chainlab/executor/v6/management/recon"
)

const (
	fixed    = "fixed"
	periodic = "periodic_partial"
)

type parameters struct {
	Mode          string  `json:"mode"`
	Distribution  string  `json:"distribution"`
	Initial       string  `json:"initial_reputation"`
	Nodes         int     `json:"nodes"`
	Committee     int     `json:"committee_size"`
	Rounds        int     `json:"rounds"`
	Alpha         float64 `json:"alpha0"`
	Risk          string  `json:"risk"`
	PolicyEvery   int     `json:"periodic_interval"`
	PolicyReplace int     `json:"periodic_replacements"`
}

type result struct {
	Seed                  int64         `json:"seed"`
	TruthDigest           string        `json:"exogenous_input_digest"`
	FinalRankingDigest    string        `json:"final_ranking_digest"`
	Normal                int           `json:"normal_success"`
	Failed                int           `json:"failure"`
	Forged                int           `json:"simulated_forgery"`
	LastWindowNormal      int           `json:"last_window_normal_success"`
	LastWindowSize        int           `json:"last_window_size"`
	ExceedsFaultThreshold int           `json:"rounds_exceeding_f"`
	DistinctMembers       int           `json:"distinct_members"`
	Replacements          int           `json:"total_replacements"`
	Changes               int           `json:"committee_changes"`
	ForgeryFirstRound     int           `json:"first_simulated_forgery_round,omitempty"`
	FinalPopulationRisk   int           `json:"final_risky_population"`
	Parameters            parameters    `json:"parameters"`
	Decision              *recon.Config `json:"recon_parameters,omitempty"`
}

type sampleTrace struct {
	Uniform float64 `json:"uniform"`
	recon.Draw
}

type roundRecord struct {
	Round    int               `json:"round"`
	Ranking  []recon.Candidate `json:"input_ranking,omitempty"`
	Selected []string          `json:"members"`
	Risky    int               `json:"risky_members"`
	Outcome  recon.Outcome     `json:"outcome"`
	Scale    float64           `json:"selection_scale,omitempty"`
	Draws    []sampleTrace     `json:"draws,omitempty"`
	Feedback *recon.Feedback   `json:"feedback,omitempty"`
	RNGDraws int64             `json:"policy_uniform_draws"`
}

func stream(seed int64, domain string) *rand.Rand {
	key := sha256.Sum256([]byte(fmt.Sprintf("mbe/recon/offline/chacha8/v1/%s/%d", domain, seed)))
	return rand.New(rand.NewChaCha8(key))
}

func hashJSON(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	digest := sha256.Sum256(encoded)
	return hex.EncodeToString(digest[:])
}

func validate(params parameters) error {
	if !slices.Contains([]string{recon.Paper, recon.AuthorCode, fixed, periodic}, params.Mode) {
		return errors.New("mode must be paper, author_code, fixed, or periodic_partial")
	}
	if params.Nodes < 1 || params.Nodes > 100000 || params.Committee < 1 || params.Committee > min(params.Nodes, 1024) ||
		params.Rounds < 1 || params.Rounds > 100000 || math.IsNaN(params.Alpha) || params.Alpha < 0 || params.Alpha > 1 ||
		(params.Initial != recon.Zero && params.Alpha < 0.05) || !slices.Contains([]string{"fixed", "progressive"}, params.Risk) {
		return errors.New("invalid offline population, rounds, reputation/risk settings or alpha0")
	}
	if params.Mode == periodic && (params.PolicyEvery < 1 || params.PolicyReplace < 1 ||
		params.PolicyReplace > min(params.Committee, params.Nodes-params.Committee)) {
		return errors.New("invalid offline periodic reference budget")
	}
	mode := params.Mode
	if mode == fixed || mode == periodic {
		mode = recon.Paper
	}
	return recon.OfflineConfig(mode, params.Distribution, params.Initial).Validate()
}

func simulate(params parameters, seed int64, trace io.Writer) (result, error) {
	mode := params.Mode
	dynamic := mode == recon.Paper || mode == recon.AuthorCode
	if !dynamic {
		mode = recon.Paper
	}
	config := recon.OfflineConfig(mode, params.Distribution, params.Initial)
	init := stream(seed, "reputation")
	risk := stream(seed, "exogenous-risk")
	selection := stream(seed, "selection")
	candidates := make([]recon.Candidate, params.Nodes)
	riskValues := make([]float64, params.Nodes)
	identity := make(map[string]int, params.Nodes)
	for index := range candidates {
		id := fmt.Sprintf("n%06d", index)
		candidates[index] = recon.Candidate{ID: id, Reputation: recon.InitialScore(config, init.Float64, init.NormFloat64)}
		riskValues[index] = risk.Float64()
		identity[id] = index
	}
	summary := result{
		Seed: seed, Parameters: params, LastWindowSize: min(100, params.Rounds),
		TruthDigest: hashJSON(struct {
			Candidates []recon.Candidate
			RiskValues []float64
			Alpha      float64
			Trajectory string
			Rounds     int
		}{candidates, riskValues, params.Alpha, params.Risk, params.Rounds}),
	}
	if dynamic {
		summary.Decision = &config
	}
	var encoder *json.Encoder
	if trace != nil {
		encoder = json.NewEncoder(trace)
	}
	policy, err := recon.New(config, candidates)
	if err != nil {
		return summary, err
	}
	inCommittee := make([]bool, params.Nodes)
	previous := make([]bool, params.Nodes)
	everSelected := make([]bool, params.Nodes)
	members := make([]string, params.Committee)
	for index := range members {
		members[index] = candidates[index].ID
	}
	var draws int64
	for round := 1; round <= params.Rounds; round++ {
		record := roundRecord{Round: round}
		if encoder != nil {
			record.Ranking = policy.Ranking()
		}
		if dynamic {
			var lastUniform float64
			var sample func(recon.Draw)
			if encoder != nil {
				sample = func(draw recon.Draw) { record.Draws = append(record.Draws, sampleTrace{lastUniform, draw}) }
			}
			selected, err := policy.Select(params.Committee, nil, func() float64 {
				draws++
				lastUniform = selection.Float64()
				return lastUniform
			}, sample)
			if err != nil {
				return summary, err
			}
			members, record.Scale = selected.Members, selected.Scale
		} else if params.Mode == periodic && round > 1 && (round-1)%params.PolicyEvery == 0 {
			outside := make([]string, 0, params.Nodes-params.Committee)
			for index, candidate := range candidates {
				if !previous[index] {
					outside = append(outside, candidate.ID)
				}
			}
			selection.Shuffle(len(members), func(i, j int) { members[i], members[j] = members[j], members[i] })
			selection.Shuffle(len(outside), func(i, j int) { outside[i], outside[j] = outside[j], outside[i] })
			copy(members[:params.PolicyReplace], outside[:params.PolicyReplace])
		}
		clear(inCommittee)
		joined := 0
		for _, id := range members {
			index := identity[id]
			inCommittee[index] = true
			if !everSelected[index] {
				summary.DistinctMembers++
				everSelected[index] = true
			}
			if !previous[index] && round > 1 {
				joined++
			}
			if isRisky(params, candidates[index].Reputation, riskValues[index], round) {
				record.Risky++
			}
		}
		if joined != 0 {
			summary.Changes++
			summary.Replacements += joined
		}
		previous, inCommittee = inCommittee, previous
		if record.Risky > (params.Committee-1)/3 {
			summary.ExceedsFaultThreshold++
		}
		record.Selected = members
		record.RNGDraws = draws
		record.Outcome, err = recon.SimulatedOutcome(mode, params.Committee-record.Risky, params.Committee)
		if err != nil {
			return summary, err
		}
		switch record.Outcome {
		case recon.NormalSuccess:
			summary.Normal++
			if round > params.Rounds-summary.LastWindowSize {
				summary.LastWindowNormal++
			}
		case recon.Failure:
			summary.Failed++
		case recon.ForgedOutcome:
			summary.Forged++
			if summary.ForgeryFirstRound == 0 {
				summary.ForgeryFirstRound = round
			}
		}
		if dynamic {
			feedback, err := policy.Observe(recon.Observation{Round: round, Members: members, Outcome: record.Outcome})
			if err != nil {
				return summary, err
			}
			record.Feedback = &feedback
		}
		if encoder != nil {
			if err := encoder.Encode(record); err != nil {
				return summary, err
			}
		}
	}
	for index, candidate := range candidates {
		if isRisky(params, candidate.Reputation, riskValues[index], params.Rounds) {
			summary.FinalPopulationRisk++
		}
	}
	summary.FinalRankingDigest = hashJSON(policy.Ranking())
	return summary, nil
}

func isRisky(params parameters, initial, uniform float64, round int) bool {
	risk := params.Alpha
	if params.Initial != recon.Zero {
		risk = 0.05 + (risk-0.05)*(1-initial)
	}
	if params.Risk == "progressive" {
		risk *= float64(1+(round-1)*3/params.Rounds) / 3
	}
	return uniform < risk
}

func run() error {
	var params parameters
	var seed int64
	var replicates, workers int
	var tracePath string
	flag.StringVar(&params.Mode, "mode", recon.Paper, "paper, author_code, fixed, or periodic_partial")
	flag.StringVar(&params.Distribution, "distribution", recon.Exponential, "rank law: exponential or triangular")
	flag.StringVar(&params.Initial, "initial-reputation", recon.Zero, "zero, normal, or exponential")
	flag.IntVar(&params.Nodes, "nodes", 16, "candidate population")
	flag.IntVar(&params.Committee, "committee", 7, "committee size")
	flag.IntVar(&params.Rounds, "rounds", 200, "offline rounds")
	flag.Float64Var(&params.Alpha, "alpha", 0.4, "default malicious probability")
	flag.StringVar(&params.Risk, "risk", "fixed", "fixed or progressive exogenous risk")
	flag.IntVar(&params.PolicyEvery, "periodic-every", 10, "evaluation interval of periodic reference")
	flag.IntVar(&params.PolicyReplace, "periodic-replace", 2, "replacement count of periodic reference")
	flag.Int64Var(&seed, "seed", 1, "first replicate seed")
	flag.IntVar(&replicates, "replicates", 1, "number of sequential seeds")
	flag.IntVar(&workers, "workers", 1, "offline-only parallel workers")
	flag.StringVar(&tracePath, "trace", "", "write full per-round JSONL for a small single replicate")
	watchParent := flag.Bool("watch-parent", false, "stop on EOF of the supervising process")
	flag.Parse()
	if *watchParent {
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			os.Exit(125)
		}()
	}
	if err := validate(params); err != nil {
		return err
	}
	if replicates < 1 || replicates > 1000 || workers < 1 || workers > 32 || seed > math.MaxInt64-int64(replicates-1) {
		return errors.New("invalid replicate, worker, or seed count")
	}
	if tracePath != "" && (replicates != 1 || params.Rounds*params.Nodes > 1_000_000) {
		return errors.New("full traces require a single replicate with at most 1,000,000 candidate-round pairs")
	}
	var trace *bufio.Writer
	var output *os.File
	if tracePath != "" {
		var err error
		output, err = os.OpenFile(tracePath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		defer output.Close()
		trace = bufio.NewWriter(output)
	}
	published := make([]result, replicates)
	failures := make([]error, replicates)
	jobs := make(chan int)
	var ready sync.WaitGroup
	for range min(workers, replicates) {
		ready.Go(func() {
			for index := range jobs {
				if trace != nil {
					published[index], failures[index] = simulate(params, seed+int64(index), trace)
				} else {
					published[index], failures[index] = simulate(params, seed+int64(index), nil)
				}
			}
		})
	}
	for index := range replicates {
		jobs <- index
	}
	close(jobs)
	ready.Wait()
	if trace != nil {
		if err := trace.Flush(); err != nil {
			return err
		}
	}
	for index, err := range failures {
		if err != nil {
			return fmt.Errorf("seed %d: %w", published[index].Seed, err)
		}
	}
	model := map[string]string{
		recon.Paper: recon.PaperModelID, recon.AuthorCode: recon.AuthorModelID,
		fixed: "offline_fixed_v1", periodic: "offline_periodic_partial_v1",
	}[params.Mode]
	schema := struct {
		Schema  string   `json:"schema"`
		Model   string   `json:"model"`
		RNG     string   `json:"rng"`
		Results []result `json:"replicates"`
	}{"mbe_recon_offline_v1", model, "rand_v2_chacha8_domain_separated_v1", published}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(schema)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
