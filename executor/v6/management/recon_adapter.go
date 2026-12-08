package management

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"strconv"

	"metaverse-chainlab/executor/v6/management/recon"
)

const reconPolicyID = recon.MethodID

type reconMethod struct{ config recon.Config }

func loadReConPolicy(parameters json.RawMessage) (policyImplementation, error) {
	var config recon.Config
	decoder := json.NewDecoder(bytes.NewReader(parameters))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&config); err != nil {
		return nil, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return nil, errors.New("unexpected trailing ReCon parameters")
	}
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if config.Schedule != recon.Terminal && config.Schedule != recon.MBEInterpolated {
		return nil, errors.New("offline ReCon selection schedule cannot run in the management plane")
	}
	return reconMethod{config}, nil
}

func (r reconMethod) decisionDue(round int) bool {
	return round > 0 && round%r.config.EvaluationEvery == 0
}

func reconRandom(namespace string, seed int64, key string) *rand.Rand {
	encoded := sha256.Sum256([]byte("mbe/recon/pcg/v1/" + namespace + "/" + strconv.FormatInt(seed, 10) + "/" + key))
	return rand.New(rand.NewPCG(binary.LittleEndian.Uint64(encoded[:8]), binary.LittleEndian.Uint64(encoded[8:16])))
}

func (r reconMethod) evaluate(input policyInput) (policyOutput, error) {
	candidates := make([]recon.Candidate, 0, len(input.candidates))
	eligibleCount := 0
	for _, id := range input.candidates {
		random := reconRandom("initial", input.seed, id)
		candidates = append(candidates, recon.Candidate{ID: id, Reputation: recon.InitialScore(r.config, random.Float64, random.NormFloat64)})
		if input.eligible[id] {
			eligibleCount++
		}
	}
	policy, err := recon.New(r.config, candidates)
	if err != nil {
		return policyOutput{}, err
	}
	var feedback recon.Feedback
	for _, observation := range input.observations {
		outcome := recon.Failure
		if observation.Outcome == OutcomeCertified {
			outcome = recon.NormalSuccess
		}
		feedback, err = policy.Observe(recon.Observation{Round: observation.Round, Members: observation.Members, Outcome: outcome})
		if err != nil {
			return policyOutput{}, err
		}
	}
	output := policyOutput{ranking: policy.Ranking(), feedback: feedback}
	if eligibleCount < input.size {
		return output, nil
	}
	random := reconRandom("selection", input.seed, strconv.Itoa(len(input.observations)))
	selection, err := policy.Select(input.size, func(id string) bool { return input.eligible[id] }, random.Float64, nil)
	if err != nil {
		return policyOutput{}, err
	}
	output.target, output.selection = selection.Members, selection
	return output, nil
}
