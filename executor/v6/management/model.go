package management

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

const (
	PublishOperation     = "publish_config"
	EligibilityOperation = "set_eligibility"
	RotateOperation      = "rotate_committee"
	maxCandidates        = 64
	maxOperations        = 10000
)

type Genesis struct {
	Domain     string            `json:"domain"`
	Candidates map[string][]byte `json:"candidates"`
	Members    []string          `json:"members"`
	Research   bool              `json:"research,omitempty"`
	Policy     *PolicyBinding    `json:"policy,omitempty"`
}

type Operation struct {
	ID                    string       `json:"id"`
	Kind                  string       `json:"kind"`
	Key                   string       `json:"key,omitempty"`
	Value                 string       `json:"value,omitempty"`
	Eligible              *bool        `json:"eligible,omitempty"`
	Replace               int          `json:"replace,omitempty"`
	Seed                  int64        `json:"seed,omitempty"`
	MemberSelectionPolicy string       `json:"member_selection_policy,omitempty"`
	ResearchRound         int          `json:"research_round,omitempty"`
	PolicyProof           *PolicyProof `json:"policy_proof,omitempty"`
}

type Entry struct {
	GenesisDigest string    `json:"genesis_digest"`
	Epoch         uint64    `json:"epoch"`
	Sequence      uint64    `json:"sequence"`
	Previous      string    `json:"previous"`
	Configuration string    `json:"configuration"`
	Operation     Operation `json:"operation"`
	NextMembers   []string  `json:"next_members,omitempty"`
	StateDigest   string    `json:"state_digest"`
}

type Signature struct {
	NodeID string `json:"node_id"`
	Value  []byte `json:"signature"`
}

type Certificate struct {
	Entry Entry       `json:"entry"`
	Votes []Signature `json:"votes"`
	Ready []Signature `json:"ready,omitempty"`
}

type Snapshot struct {
	Epoch         uint64            `json:"epoch"`
	Sequence      uint64            `json:"sequence"`
	Head          string            `json:"head"`
	Members       []string          `json:"members"`
	Configuration map[string]string `json:"configuration"`
	Eligible      map[string]bool   `json:"eligible"`
}

type chainState struct {
	Snapshot
	requests             map[string]uint64
	policyPublications   map[int]PolicyObservation
	lastPolicyRound      int
	lastPublicationRound int
}

func hash(value any) string {
	// All callers pass closed protocol types that can always be encoded.
	data, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	return strings.IndexFunc(id, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '_' || r == '-')
	}) < 0
}

func newState(genesis Genesis) (chainState, error) {
	if !validID(genesis.Domain) || len(genesis.Candidates) == 0 || len(genesis.Candidates) > maxCandidates ||
		len(genesis.Members) == 0 || !slices.IsSorted(genesis.Members) {
		return chainState{}, errors.New("invalid management genesis")
	}
	state := chainState{Snapshot: Snapshot{
		Head: hash(genesis), Members: slices.Clone(genesis.Members),
		Configuration: map[string]string{}, Eligible: map[string]bool{},
	}, requests: map[string]uint64{}}
	if genesis.Policy != nil {
		binding := genesis.Policy
		if !genesis.Research || len(binding.ObserverKey) != ed25519.PublicKeySize {
			return chainState{}, errors.New("invalid management policy binding")
		}
		if err := ValidatePolicyMethod(binding.Method); err != nil {
			return chainState{}, err
		}
	}
	if genesis.Research {
		state.policyPublications = make(map[int]PolicyObservation)
	}
	keys := map[string]bool{}
	for id, key := range genesis.Candidates {
		if !validID(id) || len(key) != ed25519.PublicKeySize || keys[string(key)] {
			return chainState{}, fmt.Errorf("invalid or duplicate candidate identity: %s", id)
		}
		keys[string(key)] = true
		state.Eligible[id] = true
	}
	members := map[string]bool{}
	for _, id := range genesis.Members {
		if !state.Eligible[id] || members[id] {
			return chainState{}, fmt.Errorf("invalid initial member: %s", id)
		}
		members[id] = true
	}
	return state, nil
}

func configurationDigest(epoch uint64, members []string) string {
	return hash(struct {
		Epoch   uint64
		Members []string
	}{epoch, members})
}

func stateDigest(state Snapshot) string {
	return hash(struct {
		Configuration map[string]string
		Eligible      map[string]bool
	}{state.Configuration, state.Eligible})
}

func nextEntry(genesis Genesis, state chainState, operation Operation) (Entry, Snapshot, error) {
	if !validID(operation.ID) || state.requests[operation.ID] != 0 || state.Sequence >= maxOperations {
		return Entry{}, Snapshot{}, errors.New("invalid or repeated operation ID, or operation limit exceeded")
	}
	if operation.ResearchRound < 0 || operation.ResearchRound > maxPolicyRounds ||
		(!genesis.Research && operation.ResearchRound != 0) ||
		(operation.Kind != RotateOperation && operation.PolicyProof != nil) {
		return Entry{}, Snapshot{}, errors.New("invalid management research operation")
	}
	next := Snapshot{
		Epoch: state.Epoch, Sequence: state.Sequence + 1, Members: slices.Clone(state.Members),
		Configuration: maps.Clone(state.Configuration), Eligible: maps.Clone(state.Eligible),
	}
	entry := Entry{
		GenesisDigest: hash(genesis), Epoch: state.Epoch, Sequence: next.Sequence,
		Previous: state.Head, Configuration: configurationDigest(state.Epoch, state.Members), Operation: operation,
	}
	switch operation.Kind {
	case PublishOperation:
		if !validID(operation.Key) || len(operation.Value) == 0 || len(operation.Value) > 1024 ||
			operation.Eligible != nil || operation.Replace != 0 || operation.Seed != 0 || operation.MemberSelectionPolicy != "" {
			return Entry{}, Snapshot{}, errors.New("invalid configuration operation")
		}
		if (genesis.Research && operation.ResearchRound == 0) ||
			(genesis.Research && operation.ResearchRound <= state.lastPublicationRound) {
			return Entry{}, Snapshot{}, errors.New("missing or duplicate management publication round")
		}
		next.Configuration[operation.Key] = operation.Value
	case EligibilityOperation:
		if _, ok := state.Eligible[operation.Key]; !ok || operation.Eligible == nil || operation.Value != "" ||
			operation.Replace != 0 || operation.Seed != 0 || operation.MemberSelectionPolicy != "" || operation.ResearchRound != 0 ||
			(!*operation.Eligible && slices.Contains(state.Members, operation.Key)) {
			return Entry{}, Snapshot{}, errors.New("invalid candidate eligibility operation")
		}
		next.Eligible[operation.Key] = *operation.Eligible
	case RotateOperation:
		if operation.Key != "" || operation.Value != "" || operation.Eligible != nil {
			return Entry{}, Snapshot{}, errors.New("invalid rotation operation")
		}
		var members []string
		var err error
		if genesis.Policy != nil || operation.PolicyProof != nil {
			if operation.Replace != 0 || operation.Seed != 0 || operation.MemberSelectionPolicy != "" || operation.PolicyProof == nil {
				return Entry{}, Snapshot{}, errors.New("management policy rotation cannot use fixed replacement parameters")
			}
			observations := operation.PolicyProof.Attestation.Observations
			if len(observations) == 0 || operation.ResearchRound != observations[len(observations)-1].OfferedRound {
				return Entry{}, Snapshot{}, errors.New("management policy rotation does not match offered round")
			}
			members, err = validatePolicyRotation(genesis, state, operation.PolicyProof)
		} else {
			if genesis.Research && (operation.ResearchRound == 0 || operation.ResearchRound != state.lastPublicationRound) {
				return Entry{}, Snapshot{}, errors.New("research rotation does not match the latest certified publication round")
			}
			members, err = selectMembers(state.Snapshot, operation.Replace, operation.Seed, operation.MemberSelectionPolicy)
		}
		if err != nil {
			return Entry{}, Snapshot{}, err
		}
		entry.NextMembers = members
		next.Members = members
		next.Epoch++
	default:
		return Entry{}, Snapshot{}, fmt.Errorf("unknown management operation %q", operation.Kind)
	}
	entry.StateDigest = stateDigest(next)
	next.Head = hash(entry)
	return entry, next, nil
}

func (s *chainState) advance(entry Entry, next Snapshot) {
	s.requests[entry.Operation.ID] = next.Sequence
	s.Snapshot = next
	if s.policyPublications != nil && entry.Operation.Kind == PublishOperation {
		s.lastPublicationRound = entry.Operation.ResearchRound
		s.policyPublications[entry.Operation.ResearchRound] = PolicyObservation{
			RequestID: entry.Operation.ID, Epoch: next.Epoch, Head: next.Head,
			Members: slices.Clone(next.Members), CertSequence: next.Sequence, Outcome: OutcomeCertified,
		}
	}
	if entry.Operation.PolicyProof != nil {
		s.lastPolicyRound = entry.Operation.PolicyProof.Attestation.Cutoff
	}
}

const DefaultMemberSelectionPolicy = "sha256_seeded_v1"

type memberRanker func([]string, int64, uint64) []string

var memberSelectionPolicies = map[string]memberRanker{
	DefaultMemberSelectionPolicy: seededMemberOrder,
	"canonical_order_v1": func(ids []string, _ int64, _ uint64) []string {
		ordered := slices.Clone(ids)
		slices.Sort(ordered)
		return ordered
	},
}

func SupportedMemberSelectionPolicy(id string) bool {
	if id == "" {
		id = DefaultMemberSelectionPolicy
	}
	return memberSelectionPolicies[id] != nil
}

func selectMembers(state Snapshot, replace int, seed int64, policy string) ([]string, error) {
	outside := []string{}
	for id, eligible := range state.Eligible {
		if eligible && !slices.Contains(state.Members, id) {
			outside = append(outside, id)
		}
	}
	if replace < 1 || replace > len(state.Members) || replace > len(outside) {
		return nil, errors.New("replacement count exceeds member or eligible reserve capacity")
	}
	if policy == "" {
		policy = DefaultMemberSelectionPolicy
	}
	rank := memberSelectionPolicies[policy]
	if rank == nil {
		return nil, fmt.Errorf("unknown member selection policy %q", policy)
	}
	result := append(rank(state.Members, seed, state.Epoch)[replace:], rank(outside, seed, state.Epoch)[:replace]...)
	slices.Sort(result)
	return result, nil
}

func seededMemberOrder(ids []string, seed int64, epoch uint64) []string {
	ranks := make(map[string]string, len(ids))
	for _, id := range ids {
		ranks[id] = hash(struct {
			Seed   int64
			Epoch  uint64
			NodeID string
		}{seed, epoch, id})
	}
	ordered := slices.Clone(ids)
	slices.SortFunc(ordered, func(a, b string) int {
		if n := strings.Compare(ranks[a], ranks[b]); n != 0 {
			return n
		}
		return strings.Compare(a, b)
	})
	return ordered
}
func signingBody(entry Entry, stage string) []byte {
	return []byte("mbe/v6/management/" + stage + "/" + hash(entry))
}

func quorum(n int) int { return 2*n/3 + 1 }

func verifyVotes(genesis Genesis, ids []string, entry Entry, stage string, votes []Signature) error {
	if len(votes) < quorum(len(ids)) || len(votes) > len(ids) {
		return fmt.Errorf("insufficient or excessive %s votes: %d", stage, len(votes))
	}
	seen := map[string]bool{}
	body := signingBody(entry, stage)
	for _, vote := range votes {
		if seen[vote.NodeID] || !slices.Contains(ids, vote.NodeID) ||
			!ed25519.Verify(ed25519.PublicKey(genesis.Candidates[vote.NodeID]), body, vote.Value) {
			return fmt.Errorf("invalid %s signature from %q", stage, vote.NodeID)
		}
		seen[vote.NodeID] = true
	}
	return nil
}

func checkCertificate(genesis Genesis, state chainState, cert Certificate, requireReady bool) (Snapshot, error) {
	expected, next, err := nextEntry(genesis, state, cert.Entry.Operation)
	if err != nil {
		return Snapshot{}, err
	}
	if hash(expected) != hash(cert.Entry) {
		return Snapshot{}, errors.New("entry does not match current epoch, configuration, predecessor or state")
	}
	if err := verifyVotes(genesis, state.Members, cert.Entry, "vote", cert.Votes); err != nil {
		return Snapshot{}, err
	}
	if cert.Entry.Operation.Kind == RotateOperation && requireReady {
		if err := verifyVotes(genesis, next.Members, cert.Entry, "ready", cert.Ready); err != nil {
			return Snapshot{}, err
		}
	} else if len(cert.Ready) != 0 {
		return Snapshot{}, errors.New("unexpected readiness signatures")
	}
	return next, nil
}

func verifyChain(genesis Genesis, chain []Certificate) (chainState, error) {
	state, err := newState(genesis)
	if err != nil {
		return chainState{}, err
	}
	if len(chain) > maxOperations {
		return chainState{}, errors.New("management chain exceeds limit")
	}
	for _, cert := range chain {
		next, err := checkCertificate(genesis, state, cert, true)
		if err != nil {
			return chainState{}, fmt.Errorf("management sequence %d: %w", state.Sequence+1, err)
		}
		state.advance(cert.Entry, next)
	}
	return state, nil
}

// Verify replays a certified history from the trusted genesis and returns the
// authenticated configuration and current committee.
func Verify(genesis Genesis, chain []Certificate) (Snapshot, error) {
	state, err := verifyChain(genesis, chain)
	return state.Snapshot, err
}
