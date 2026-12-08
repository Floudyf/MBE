package management

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"metaverse-chainlab/executor/v6/management/recon"
)

func researchCluster(t *testing.T, candidates, active int, seed int64, faults []ResearchFault) (*loopbackCluster, ed25519.PrivateKey) {
	t.Helper()
	genesis, keys := identities(t, candidates, active)
	public, observer, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	config := recon.OfflineConfig(recon.Paper, recon.Exponential, recon.Zero)
	config.Schedule = recon.Terminal
	parameters, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	genesis.Research = true
	genesis.Policy = &PolicyBinding{Method: PolicyMethod{recon.MethodID, parameters}, ObserverKey: public, Seed: seed}
	s := &loopbackCluster{
		genesis: genesis, configuration: map[string]NodeConfig{}, addresses: map[string]string{}, stop: map[string]func(){},
	}
	path := t.TempDir()
	for id, key := range keys {
		nodeConfig := NodeConfig{Genesis: genesis, NodeID: id, PrivateKey: key, DataDir: filepath.Join(path, id)}
		for _, fault := range faults {
			if fault.NodeID == id {
				nodeConfig.ResearchFaults = append(nodeConfig.ResearchFaults, fault)
			}
		}
		s.configuration[id] = nodeConfig
		s.start(t, id)
	}
	t.Cleanup(func() {
		for _, stop := range s.stop {
			stop()
		}
	})
	return s, observer
}

func publishObserved(t *testing.T, ctx context.Context, c *Client, round int) PolicyObservation {
	t.Helper()
	id := fmt.Sprintf("publish-%d", round)
	if _, err := c.PublishResearch(ctx, id, "k", "v", round); err != nil {
		t.Fatal(err)
	}
	observation, _ := c.ObservePublication(round, round, id)
	if observation.Outcome != OutcomeCertified || observation.CertSequence != uint64(round) {
		t.Fatalf("publication not traced to its certificate: %+v", observation)
	}
	return observation
}

func TestResearchPolicyAttestationAndFullTarget(t *testing.T) {
	cluster, observer := researchCluster(t, 12, 4, 11, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client := NewResearchClient(cluster.genesis, cluster.addresses, time.Second)
	defer client.Close()
	var observations []PolicyObservation
	var decision PolicyDecision
	var proof PolicyProof
	for round := 1; round <= 6; round++ {
		observations = append(observations, publishObserved(t, ctx, client, round))
		var due bool
		var err error
		decision, proof, due, err = client.CurrentPolicyDecision(observations, observer)
		if err != nil || !due || len(decision.TargetMembers) != 4 {
			t.Fatalf("invalid policy decision: %+v %v", decision, err)
		}
		if decision.Status == PolicyRotate {
			break
		}
	}
	if decision.Status != PolicyRotate {
		t.Fatal("the fixed selection stream should request a rotation within six rounds")
	}

	tampered := proof
	tampered.TargetMembers = slices.Repeat([]string{proof.TargetMembers[0]}, len(proof.TargetMembers))
	if _, err := client.RotateTo(ctx, "target-tampered", tampered); err == nil {
		t.Fatal("target changed without matching recomputation")
	}
	tampered = proof
	tampered.Attestation.Head = "stale"
	tampered.Signature = ed25519.Sign(observer, policyAttestationBytes(tampered.Attestation))
	if _, err := client.RotateTo(ctx, "head-tampered", tampered); err == nil {
		t.Fatal("stale attestation accepted even though observer signed it")
	}
	tampered = proof
	tampered.Attestation.Observations = slices.Clone(proof.Attestation.Observations)
	tampered.Attestation.Observations[0].Outcome = OutcomeFailed
	tampered.Attestation.Observations[0].CertSequence = 0
	tampered.Signature = ed25519.Sign(observer, policyAttestationBytes(tampered.Attestation))
	if _, err := client.RotateTo(ctx, "outcome-tampered", tampered); err == nil {
		t.Fatal("observation inconsistent with a certified publication accepted")
	}
	if _, err := client.RotateResearchWithPolicy(ctx, "fixed-override", 1, 1, "", 1); err == nil {
		t.Fatal("legacy fixed replacement accepted under a pinned research method")
	}
	receipt, err := client.RotateTo(ctx, "rotate", proof)
	if err != nil || receipt.Epoch != 1 || !slices.Equal(decision.TargetMembers, receipt.Members) {
		t.Fatalf("valid policy target failed to activate: %+v %v", receipt, err)
	}
	evidence := client.Evidence()
	lastIndex := len(evidence.Certificates) - 1
	verification, err := VerifyEvidence(cluster.genesis, evidence)
	if err != nil || !verification.Complete || verification.Snapshot.Head != receipt.EntryDigest ||
		len(evidence.Certificates[lastIndex].Ready) < quorum(4) {
		t.Fatalf("independent certificate verification failed: %+v %v", verification, err)
	}
	if _, err := client.RotateTo(ctx, "stale-replay", proof); err == nil {
		t.Fatal("same decision accepted at a later epoch")
	}
	evidence.Certificates[lastIndex].Ready = evidence.Certificates[lastIndex].Ready[:2]
	if _, err := VerifyEvidence(cluster.genesis, evidence); err == nil {
		t.Fatal("certificate accepted without the new committee readiness quorum")
	}
}

func TestResearchUnchangedTargetDoesNotAdvanceEpoch(t *testing.T) {
	cluster, observer := researchCluster(t, 4, 4, 11, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client := NewResearchClient(cluster.genesis, cluster.addresses, time.Second)
	defer client.Close()
	observations := []PolicyObservation{publishObserved(t, ctx, client, 1)}
	decision, proof, due, err := client.CurrentPolicyDecision(observations, observer)
	if err != nil || !due || decision.Status != PolicyKeep || !slices.Equal(cluster.genesis.Members, decision.TargetMembers) {
		t.Fatalf("expected no-change: %+v %v", decision, err)
	}
	if _, err := client.RotateTo(ctx, "unneeded-rotation", proof); err == nil {
		t.Fatal("empty membership change produced a rotation certificate")
	}
	if snapshot := client.ResearchSnapshot(); snapshot.Epoch != 0 || snapshot.Sequence != 1 {
		t.Fatalf("unchanged committee advanced epoch: %+v", snapshot)
	}
}

func TestResearchNodeResponsesCannotAuthorizeBelowOldQuorum(t *testing.T) {
	faults := []ResearchFault{
		{NodeID: "m00", StartRound: 1, EndRound: 1, Behavior: "withhold", Every: 1},
		{NodeID: "m01", StartRound: 1, EndRound: 1, Behavior: "invalid_signature", Every: 1},
	}
	cluster, observer := researchCluster(t, 8, 4, 11, faults)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client := NewResearchClient(cluster.genesis, cluster.addresses, 250*time.Millisecond)
	defer client.Close()
	if _, err := client.PublishResearch(ctx, "publish-1", "k", "v", 1); err == nil {
		t.Fatal("publication gained quorum without three verified votes")
	}
	observation, exchanges := client.ObservePublication(1, 1, "publish-1")
	expected := map[string]string{"m00": "timed_out", "m01": "invalid_signature", "m02": "verified_signature", "m03": "verified_signature"}
	if observation.Outcome != OutcomeFailed || observation.CertSequence != 0 || len(exchanges) != len(expected) {
		t.Fatalf("unexpected failed-round trace: %+v %+v", observation, exchanges)
	}
	for _, exchange := range exchanges {
		if exchange.Stage != "vote" || exchange.Outcome != expected[exchange.NodeID] ||
			exchange.CompletedAtUnixNano < exchange.StartedAtUnixNano {
			t.Fatalf("unexpected exchange: %+v", exchange)
		}
	}
	if decision, proof, due, err := client.CurrentPolicyDecision([]PolicyObservation{observation}, observer); err != nil || !due {
		t.Fatalf("no feedback decision after observed failure: %+v %v", decision, err)
	} else if decision.Status == PolicyRotate {
		if _, err := client.RotateTo(ctx, "pending-rotation", proof); err == nil {
			t.Fatal("stall bypassed the outstanding proposal fence")
		}
	}
	if evidence := client.Evidence(); len(evidence.Certificates) != 0 || len(evidence.Receipts) != 0 {
		t.Fatalf("failed old quorum produced certified evidence: %+v", evidence)
	}
}

func TestResearchRotationRequiresReadyQuorumAndRetriesSameProof(t *testing.T) {
	cluster, observer := researchCluster(t, 14, 4, 9, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client := NewResearchClient(cluster.genesis, cluster.addresses, time.Second)
	defer client.Close()
	var observations []PolicyObservation
	var decision PolicyDecision
	var proof PolicyProof
	for round := 1; round <= 12; round++ {
		observations = append(observations, publishObserved(t, ctx, client, round))
		var err error
		decision, proof, _, err = client.CurrentPolicyDecision(observations, observer)
		if err != nil {
			t.Fatal(err)
		}
		if len(decision.Joining) >= 2 {
			break
		}
	}
	if len(decision.Joining) < 2 {
		t.Fatal("deterministic fixture should select two new members")
	}
	cluster.stop[decision.Joining[0]]()
	cluster.stop[decision.Joining[1]]()
	if _, err := client.RotateTo(ctx, "same-rotation", proof); err == nil {
		t.Fatal("old quorum activated target without the new ready quorum")
	}
	if snapshot := client.ResearchSnapshot(); snapshot.Epoch != 0 || !slices.Equal(snapshot.Members, cluster.genesis.Members) {
		t.Fatalf("failed readiness advanced the active committee: %+v", snapshot)
	}
	readyObserved := false
	for _, exchange := range client.LastResearchExchanges() {
		if exchange.Stage == "ready" {
			readyObserved = true
		}
	}
	if !readyObserved {
		t.Fatal("fixture did not reach the incoming ready round")
	}
	if _, err := client.PublishResearch(ctx, "another-publish", "k", "v", len(observations)+1); err == nil {
		t.Fatal("coordinator bypassed pending-proposal fence")
	}
	cluster.start(t, decision.Joining[0])
	receipt, err := client.RotateTo(ctx, "same-rotation", proof)
	if err != nil || receipt.Epoch != 1 || !slices.Equal(receipt.Members, decision.TargetMembers) {
		t.Fatalf("exact previously attested proposal did not resume: %+v %v", receipt, err)
	}
}
