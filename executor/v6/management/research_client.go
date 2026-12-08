package management

import (
	"context"
	"crypto/ed25519"
	"errors"
	"slices"
	"time"
)

type ResearchExchange struct {
	Stage               string `json:"stage"`
	NodeID              string `json:"node_id"`
	Outcome             string `json:"outcome"`
	Error               string `json:"error,omitempty"`
	StartedAtUnixNano   int64  `json:"started_at_unix_nano"`
	CompletedAtUnixNano int64  `json:"completed_at_unix_nano"`
}

func NewResearchClient(genesis Genesis, addresses map[string]string, timeout time.Duration) *Client {
	client := NewClient(genesis, addresses)
	client.researchTimeout = timeout
	// Legacy transport has a fixed request timeout. The experiment's observed
	// stage timeout is authoritative for the opt-in research client.
	client.transport.Timeout = 0
	return client
}

func (c *Client) PublishResearch(ctx context.Context, id, key, value string, offeredRound int) (Receipt, error) {
	return c.submit(ctx, Operation{ID: id, Kind: PublishOperation, Key: key, Value: value, ResearchRound: offeredRound})
}

func (c *Client) RotateResearchWithPolicy(ctx context.Context, id string, replace int, seed int64, policy string, offeredRound int) (Receipt, error) {
	return c.submit(ctx, Operation{
		ID: id, Kind: RotateOperation, Replace: replace, Seed: seed, MemberSelectionPolicy: policy, ResearchRound: offeredRound,
	})
}

func (c *Client) RotateTo(ctx context.Context, id string, proof PolicyProof) (Receipt, error) {
	observations := proof.Attestation.Observations
	if len(observations) == 0 {
		return Receipt{}, errors.New("rotation requires management observations")
	}
	proof.Attestation.Observations = copyPolicyObservations(observations)
	proof.TargetMembers = slices.Clone(proof.TargetMembers)
	proof.Signature = slices.Clone(proof.Signature)
	return c.submit(ctx, Operation{
		ID: id, Kind: RotateOperation, ResearchRound: observations[len(observations)-1].OfferedRound, PolicyProof: &proof,
	})
}

func copyPolicyObservations(observations []PolicyObservation) []PolicyObservation {
	result := slices.Clone(observations)
	for index := range result {
		result[index].Members = slices.Clone(result[index].Members)
	}
	return result
}

func (c *Client) CurrentPolicyDecision(observations []PolicyObservation, observer ed25519.PrivateKey) (PolicyDecision, PolicyProof, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.initErr != nil {
		return PolicyDecision{}, PolicyProof{}, false, c.initErr
	}
	if c.genesis.Policy == nil {
		return PolicyDecision{}, PolicyProof{}, false, nil
	}
	method, err := resolvePolicy(c.genesis.Policy.Method)
	if err != nil || !method.decisionDue(len(observations)) {
		return PolicyDecision{}, PolicyProof{}, false, err
	}
	if len(observer) != ed25519.PrivateKeySize || !slices.Equal([]byte(observer.Public().(ed25519.PublicKey)), c.genesis.Policy.ObserverKey) {
		return PolicyDecision{}, PolicyProof{}, false, errors.New("management observer key does not match genesis")
	}
	attestation := PolicyAttestation{
		Domain: c.genesis.Domain, GenesisDigest: hash(c.genesis), Epoch: c.state.Epoch,
		Head: c.state.Head, Cutoff: len(observations), Observations: copyPolicyObservations(observations),
	}
	decision, err := evaluatePolicy(c.genesis, c.state, attestation)
	if err != nil {
		return PolicyDecision{}, PolicyProof{}, false, err
	}
	proof := PolicyProof{
		Attestation: attestation, Signature: ed25519.Sign(observer, policyAttestationBytes(attestation)),
		TargetMembers: slices.Clone(decision.TargetMembers),
	}
	return decision, proof, true, nil
}

func (c *Client) ObservePublication(round, offeredRound int, operationID string) (PolicyObservation, []ResearchExchange) {
	c.mu.Lock()
	defer c.mu.Unlock()
	observation, certified := c.state.policyPublications[offeredRound]
	if !certified || observation.RequestID != operationID {
		observation = PolicyObservation{
			RequestID: operationID, Epoch: c.state.Epoch, Head: c.state.Head,
			Members: slices.Clone(c.state.Members), Outcome: OutcomeFailed,
		}
	}
	observation.Round, observation.OfferedRound = round, offeredRound
	observation.Members = slices.Clone(observation.Members)
	return observation, slices.Clone(c.lastExchanges)
}

func (c *Client) ResearchSnapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Snapshot{
		Epoch: c.state.Epoch, Sequence: c.state.Sequence, Head: c.state.Head, Members: slices.Clone(c.state.Members),
	}
}

func (c *Client) LastResearchExchanges() []ResearchExchange {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.lastExchanges)
}

func (c *Client) recordExchange(stage, outcome string, reply rpcResult) {
	if c.researchTimeout == 0 {
		return
	}
	event := ResearchExchange{
		Stage: stage, NodeID: reply.nodeID, Outcome: outcome,
		StartedAtUnixNano: reply.started.UnixNano(), CompletedAtUnixNano: reply.completed.UnixNano(),
	}
	err := reply.err
	if err != nil {
		event.Error = err.Error()
		if errors.Is(err, context.DeadlineExceeded) {
			event.Outcome = "timed_out"
		} else if errors.Is(err, context.Canceled) {
			event.Outcome = "cancelled"
		}
	}
	c.lastExchanges = append(c.lastExchanges, event)
}
