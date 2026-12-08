package management

import (
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

type PolicyMethod struct {
	ID         string          `json:"id"`
	Parameters json.RawMessage `json:"parameters"`
}

type PolicyBinding struct {
	Method      PolicyMethod `json:"method"`
	ObserverKey []byte       `json:"observer_key"`
	Seed        int64        `json:"seed"`
}

type PolicyObservation struct {
	Round        int      `json:"round"`
	OfferedRound int      `json:"offered_round"`
	RequestID    string   `json:"request_id"`
	Epoch        uint64   `json:"epoch"`
	Head         string   `json:"head"`
	Members      []string `json:"members"`
	Outcome      string   `json:"outcome"`
	CertSequence uint64   `json:"certificate_sequence,omitempty"`
}

const (
	OutcomeCertified = "certified"
	OutcomeFailed    = "failed"
)

type PolicyAttestation struct {
	Domain        string              `json:"domain"`
	GenesisDigest string              `json:"genesis_digest"`
	Epoch         uint64              `json:"epoch"`
	Head          string              `json:"head"`
	Cutoff        int                 `json:"cutoff"`
	Observations  []PolicyObservation `json:"observations"`
}

type PolicyProof struct {
	Attestation   PolicyAttestation `json:"attestation"`
	Signature     []byte            `json:"observer_signature"`
	TargetMembers []string          `json:"target_members"`
}

type PolicyDecision struct {
	Status            string          `json:"status"`
	Reason            string          `json:"reason"`
	MethodID          string          `json:"method_id"`
	Parameters        json.RawMessage `json:"parameters"`
	ParameterDigest   string          `json:"parameter_digest"`
	ObservationDigest string          `json:"observation_digest"`
	Round             int             `json:"round"`
	Epoch             uint64          `json:"epoch"`
	Head              string          `json:"head"`
	Members           []string        `json:"members"`
	TargetMembers     []string        `json:"target_members"`
	Joining           []string        `json:"joining"`
	Departing         []string        `json:"departing"`
	Selection         any             `json:"selection,omitempty"`
	Ranking           any             `json:"ranking,omitempty"`
	Feedback          any             `json:"feedback,omitempty"`
}

const (
	PolicyKeep       = "keep"
	PolicyRotate     = "request_rotation"
	PolicyInfeasible = "no_feasible_set"
	maxPolicyRounds  = 100
)

type policyInput struct {
	candidates   []string
	eligible     map[string]bool
	size         int
	seed         int64
	observations []PolicyObservation
}

type policyOutput struct {
	target    []string
	selection any
	ranking   any
	feedback  any
}

type policyImplementation interface {
	evaluate(policyInput) (policyOutput, error)
	decisionDue(round int) bool
}

var policyRegistry = map[string]func(json.RawMessage) (policyImplementation, error){
	reconPolicyID: loadReConPolicy,
}

func resolvePolicy(method PolicyMethod) (policyImplementation, error) {
	factory := policyRegistry[method.ID]
	if factory == nil {
		return nil, fmt.Errorf("unknown management method %q", method.ID)
	}
	return factory(method.Parameters)
}

func ValidatePolicyMethod(method PolicyMethod) error {
	_, err := resolvePolicy(method)
	return err
}

func policyAttestationBytes(value PolicyAttestation) []byte {
	return []byte("mbe/v6/management/policy-observation/v1/" + hash(value))
}

func evaluatePolicy(genesis Genesis, state chainState, attestation PolicyAttestation) (PolicyDecision, error) {
	binding := genesis.Policy
	if binding == nil {
		return PolicyDecision{}, errors.New("no frozen management method")
	}
	if attestation.Domain != genesis.Domain || attestation.GenesisDigest != hash(genesis) ||
		attestation.Epoch != state.Epoch || attestation.Head != state.Head ||
		attestation.Cutoff != len(attestation.Observations) || attestation.Cutoff > maxPolicyRounds ||
		attestation.Cutoff <= state.lastPolicyRound {
		return PolicyDecision{}, errors.New("stale or unbound management policy observations")
	}
	method, err := resolvePolicy(binding.Method)
	if err != nil {
		return PolicyDecision{}, err
	}
	if !method.decisionDue(attestation.Cutoff) {
		return PolicyDecision{}, errors.New("management policy decision is outside its evaluation schedule")
	}
	previousOffer := 0
	certifiedOffers := 0
	for idx, observation := range attestation.Observations {
		if observation.OfferedRound <= previousOffer || observation.OfferedRound > maxPolicyRounds {
			return PolicyDecision{}, errors.New("unordered offered management rounds")
		}
		if err := validatePolicyObservation(genesis, state, idx+1, observation); err != nil {
			return PolicyDecision{}, err
		}
		previousOffer = observation.OfferedRound
		if observation.Outcome == OutcomeCertified {
			certifiedOffers++
		}
	}
	if certifiedOffers != len(state.policyPublications) {
		return PolicyDecision{}, errors.New("management observations omit a certified publication")
	}
	candidates := make([]string, 0, len(state.Eligible))
	for id := range state.Eligible {
		candidates = append(candidates, id)
	}
	slices.Sort(candidates)
	output, err := method.evaluate(policyInput{candidates, state.Eligible, len(state.Members), binding.Seed, attestation.Observations})
	if err != nil {
		return PolicyDecision{}, err
	}
	target := slices.Clone(output.target)
	slices.Sort(target)
	decision := PolicyDecision{
		MethodID: binding.Method.ID, Parameters: slices.Clone(binding.Method.Parameters), ParameterDigest: hash(binding.Method),
		ObservationDigest: hash(attestation), Round: attestation.Cutoff, Epoch: state.Epoch, Head: state.Head,
		Members: slices.Clone(state.Members), TargetMembers: target,
		Selection: output.selection, Ranking: output.ranking, Feedback: output.feedback,
	}
	if len(target) != len(state.Members) {
		decision.Status, decision.Reason = PolicyInfeasible, "insufficient_eligible_candidates"
		return decision, nil
	}
	for index, id := range target {
		if !state.Eligible[id] || (index > 0 && target[index-1] == id) {
			return PolicyDecision{}, errors.New("management policy produced invalid candidates")
		}
		if !slices.Contains(state.Members, id) {
			decision.Joining = append(decision.Joining, id)
		}
	}
	for _, id := range state.Members {
		if !slices.Contains(target, id) {
			decision.Departing = append(decision.Departing, id)
		}
	}
	if len(decision.Joining) == 0 {
		decision.Status, decision.Reason = PolicyKeep, "selected_committee_unchanged"
	} else {
		decision.Status, decision.Reason = PolicyRotate, "selected_committee_differs"
	}
	return decision, nil
}

func validatePolicyObservation(genesis Genesis, state chainState, round int, observation PolicyObservation) error {
	if observation.Round != round || !validID(observation.RequestID) || observation.Epoch > state.Epoch ||
		len(observation.Members) != len(state.Members) || !slices.IsSorted(observation.Members) {
		return errors.New("invalid management policy observation")
	}
	for index, id := range observation.Members {
		if genesis.Candidates[id] == nil || (index > 0 && observation.Members[index-1] == id) {
			return errors.New("invalid observed committee")
		}
	}
	known, certified := state.policyPublications[observation.OfferedRound]
	if observation.Outcome == OutcomeCertified && certified &&
		observation.CertSequence == known.CertSequence && observation.RequestID == known.RequestID &&
		observation.Head == known.Head && observation.Epoch == known.Epoch && slices.Equal(observation.Members, known.Members) {
		return nil
	}
	if observation.Outcome == OutcomeFailed && !certified && observation.CertSequence == 0 &&
		state.requests[observation.RequestID] == 0 && observation.Epoch == state.Epoch && observation.Head == state.Head &&
		slices.Equal(observation.Members, state.Members) {
		return nil
	}
	return errors.New("management outcome differs from certified history")
}

func validatePolicyRotation(genesis Genesis, state chainState, proof *PolicyProof) ([]string, error) {
	if genesis.Policy == nil || proof == nil ||
		!ed25519.Verify(genesis.Policy.ObserverKey, policyAttestationBytes(proof.Attestation), proof.Signature) {
		return nil, errors.New("invalid management policy observer signature")
	}
	decision, err := evaluatePolicy(genesis, state, proof.Attestation)
	if err != nil {
		return nil, err
	}
	if decision.Status != PolicyRotate || !slices.Equal(decision.TargetMembers, proof.TargetMembers) {
		return nil, errors.New("target does not match the recomputed policy rotation")
	}
	return decision.TargetMembers, nil
}
