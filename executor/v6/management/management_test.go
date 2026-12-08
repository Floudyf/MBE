package management

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func identities(t *testing.T, count, active int) (Genesis, map[string]ed25519.PrivateKey) {
	t.Helper()
	genesis := Genesis{Domain: "test-run", Candidates: map[string][]byte{}}
	keys := map[string]ed25519.PrivateKey{}
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("m%02d", i)
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		genesis.Candidates[id] = pub
		keys[id] = key
		if i < active {
			genesis.Members = append(genesis.Members, id)
		}
	}
	return genesis, keys
}

type loopbackCluster struct {
	genesis       Genesis
	configuration map[string]NodeConfig
	addresses     map[string]string
	stop          map[string]func()
}

func cluster(t *testing.T, count, active int) *loopbackCluster {
	t.Helper()
	genesis, keys := identities(t, count, active)
	s := &loopbackCluster{genesis: genesis, configuration: map[string]NodeConfig{},
		addresses: map[string]string{}, stop: map[string]func(){}}
	for id, key := range keys {
		s.configuration[id] = NodeConfig{Genesis: genesis, NodeID: id, PrivateKey: key, DataDir: filepath.Join(t.TempDir(), id)}
		s.start(t, id)
	}
	t.Cleanup(func() {
		for _, stop := range s.stop {
			stop()
		}
	})
	return s
}

func (s *loopbackCluster) start(t *testing.T, id string) {
	t.Helper()
	addr := s.addresses[id]
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	s.addresses[id] = l.Addr().String()
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	config := s.configuration[id]
	go func() { result <- Serve(ctx, l, config) }()
	s.stop[id] = func() {
		cancel()
		if err := <-result; err != nil {
			t.Error(err)
		}
		delete(s.stop, id)
	}
}

func TestCertifiedMemberSelectionPolicies(t *testing.T) {
	seededCluster := cluster(t, 8, 4)
	orderedCluster := cluster(t, 8, 4)
	seeded := NewClient(seededCluster.genesis, seededCluster.addresses)
	ordered := NewClient(orderedCluster.genesis, orderedCluster.addresses)
	defer seeded.Close()
	defer ordered.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	want := []string{"m02", "m03", "m04", "m05"}
	var seed int64
	for ; seed < 100; seed++ {
		initial, err := Verify(seededCluster.genesis, nil)
		if err != nil {
			t.Fatal(err)
		}
		members, err := selectMembers(initial, 2, seed, "")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(members, want) {
			break
		}
	}
	if seed == 100 {
		t.Fatal("no divergent seeded rotation found")
	}
	if _, err := ordered.RotateWithPolicy(ctx, "unknown", 2, seed, "unknown_policy"); err == nil {
		t.Fatal("unknown member policy was authorized")
	}
	oldReceipt, err := seeded.Rotate(ctx, "r1", 2, seed)
	if err != nil {
		t.Fatal(err)
	}
	newReceipt, err := ordered.RotateWithPolicy(ctx, "r1", 2, seed, "canonical_order_v1")
	if err != nil {
		t.Fatal(err)
	}
	if slices.Equal(oldReceipt.Members, newReceipt.Members) || !slices.Equal(newReceipt.Members, want) {
		t.Fatalf("runtime policy had unexpected results: seeded=%v canonical=%v", oldReceipt.Members, newReceipt.Members)
	}
	report, err := VerifyEvidence(orderedCluster.genesis, ordered.Evidence())
	if err != nil || !report.Complete || !slices.Equal(report.Snapshot.Members, want) {
		t.Fatalf("canonical handoff verification failed: %+v / %v", report, err)
	}
}

func TestCertifiedFullPartialAndConsecutiveRotation(t *testing.T) {
	s := cluster(t, 8, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := NewClient(s.genesis, s.addresses)
	defer client.Close()
	if _, err := client.Publish(ctx, "p1", "routing-policy", "profile-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := client.SetEligibility(ctx, "e1", "m00", false); err == nil {
		t.Fatal("removed an active member")
	}
	full, err := client.Rotate(ctx, "r1", 4, 12)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range full.Members {
		if slices.Contains(full.BeforeMembers, id) {
			t.Fatalf("full rotation retained %s", id)
		}
	}
	if _, err := client.SetEligibility(ctx, "e2", "m00", false); err != nil {
		t.Fatal(err)
	}
	partial, err := client.Rotate(ctx, "r2", 2, 17)
	if err != nil {
		t.Fatal(err)
	}
	retained := 0
	for _, id := range partial.Members {
		if id == "m00" {
			t.Fatal("ineligible candidate was chosen")
		}
		if slices.Contains(partial.BeforeMembers, id) {
			retained++
		}
	}
	if retained != 2 || partial.Epoch != 2 {
		t.Fatalf("unexpected partial rotation: %#v", partial)
	}
	s.stop[partial.Members[0]]()
	s.start(t, partial.Members[0])
	published, err := client.Publish(ctx, "p2", "traffic-profile", "scenario-b")
	if err != nil {
		t.Fatal(err)
	}
	retry, err := client.Publish(ctx, "p2", "traffic-profile", "scenario-b")
	if err != nil || retry.EntryDigest != published.EntryDigest {
		t.Fatal("idempotent retry failed", err)
	}
	if _, err := client.Publish(ctx, "p2", "traffic-profile", "different"); err == nil {
		t.Fatal("conflicting duplicate accepted")
	}
	published.Applied[0].Value[0] ^= 1
	evidence := client.Evidence()
	verify, err := VerifyEvidence(s.genesis, evidence)
	if err != nil {
		t.Fatal(err)
	}
	if !verify.Complete || verify.VerifiedReceipts != 5 || verify.Snapshot.Epoch != 2 ||
		verify.Snapshot.Configuration["routing-policy"] != "profile-a" ||
		verify.Snapshot.Configuration["traffic-profile"] != "scenario-b" {
		t.Fatalf("bad verified snapshot: %#v", verify)
	}
	if got := evidence.Traffic["ready"]; got.Requests != 8 || got.RequestBodyBytes == 0 || got.ResponseBodyBytes == 0 {
		t.Fatalf("missing real transport accounting: %#v", got)
	}
	restarted := NewClient(s.genesis, s.addresses)
	defer restarted.Close()
	snapshot, err := restarted.Recover(ctx)
	if err != nil || snapshot.Head != verify.Snapshot.Head {
		t.Fatal("client recovery failed", err)
	}
	if _, err := restarted.Publish(ctx, "p3", "routing-policy", "profile-c"); err != nil {
		t.Fatal(err)
	}
}

func TestQuorumFailureAndReadyRetry(t *testing.T) {
	s := cluster(t, 8, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	client := NewClient(s.genesis, s.addresses)
	defer client.Close()
	s.stop["m04"]()
	s.stop["m05"]()
	if _, err := client.Rotate(ctx, "rotate", 4, 1); err == nil {
		t.Fatal("rotation completed without incoming quorum")
	}
	if e := client.Evidence(); len(e.Certificates) != 0 || len(e.Receipts) != 0 {
		t.Fatal("failed readiness reported as a completed operation")
	}
	if _, err := client.Publish(ctx, "other", "key", "value"); err == nil {
		t.Fatal("accepted competing proposal after lock")
	}
	s.start(t, "m04")
	if _, err := client.Rotate(ctx, "rotate", 4, 1); err != nil {
		t.Fatal("readiness replay did not resume", err)
	}
	s.stop["m04"]()
	s.stop["m06"]()
	if _, err := client.Publish(ctx, "p3", "key", "value"); err == nil {
		t.Fatal("published below quorum")
	}
}

func TestPersistedFenceAndExclusiveJournal(t *testing.T) {
	genesis, keys := identities(t, 8, 4)
	id := genesis.Members[0]
	cfg := NodeConfig{Genesis: genesis, NodeID: id, PrivateKey: keys[id], DataDir: t.TempDir()}
	n, err := openNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if duplicate, err := openNode(cfg); err == nil {
		_ = duplicate.log.Close()
		t.Fatal("duplicate signer opened the journal")
	}
	state, _ := newState(genesis)
	entry, _, err := nextEntry(genesis, state, Operation{ID: "r1", Kind: RotateOperation, Replace: 4, Seed: 9})
	if err != nil {
		t.Fatal(err)
	}
	first, err := n.sign("vote", rpcRequest{Entry: entry})
	if err != nil {
		t.Fatal(err)
	}
	_ = n.log.Close()
	n, err = openNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	again, err := n.sign("vote", rpcRequest{Entry: entry})
	if err != nil || !slices.Equal(again.Value, first.Value) {
		t.Fatal("same proposal did not resume", err)
	}
	conflict, _, err := nextEntry(genesis, state, Operation{ID: "p1", Kind: PublishOperation, Key: "key", Value: "value"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.sign("vote", rpcRequest{Entry: conflict}); err == nil {
		t.Fatal("restart released conflicting vote fence")
	}
	_ = n.log.Close()
	journal, err := os.OpenFile(filepath.Join(cfg.DataDir, "journal.jsonl"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = journal.WriteString("{"); err != nil {
		t.Fatal(err)
	}
	_ = journal.Close()
	if corrupted, err := openNode(cfg); err == nil {
		_ = corrupted.log.Close()
		t.Fatal("corrupted journal recovered with uncertain vote history")
	}
}

func TestRejectForgedReplayedAndConflictingCertificates(t *testing.T) {
	genesis, keys := identities(t, 8, 4)
	state, err := newState(genesis)
	if err != nil {
		t.Fatal(err)
	}
	entry, next, err := nextEntry(genesis, state, Operation{ID: "r", Kind: RotateOperation, Replace: 4})
	if err != nil {
		t.Fatal(err)
	}
	sign := func(ids []string, stage string) []Signature {
		var out []Signature
		for _, id := range ids {
			out = append(out, Signature{id, ed25519.Sign(keys[id], signingBody(entry, stage))})
		}
		return out
	}
	good := Certificate{Entry: entry, Votes: sign(state.Members[:3], "vote"), Ready: sign(next.Members[:3], "ready")}
	if _, err := Verify(genesis, []Certificate{good}); err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(*Certificate){
		"forged signature":        func(c *Certificate) { c.Votes[0].Value = make([]byte, ed25519.SignatureSize) },
		"duplicate signature":     func(c *Certificate) { c.Votes[1] = c.Votes[0] },
		"wrong epoch":             func(c *Certificate) { c.Entry.Epoch++ },
		"wrong config":            func(c *Certificate) { c.Entry.Configuration = "other" },
		"damaged state":           func(c *Certificate) { c.Entry.StateDigest = "other" },
		"wrong domain":            func(c *Certificate) { c.Entry.GenesisDigest = "other" },
		"missing incoming quorum": func(c *Certificate) { c.Ready = c.Ready[:2] },
		"outside signing set":     func(c *Certificate) { c.Votes[0] = sign(next.Members[:1], "vote")[0] },
		"wrong signing phase":     func(c *Certificate) { c.Ready = sign(next.Members[:3], "vote") },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			bad := good
			bad.Votes = slices.Clone(good.Votes)
			bad.Ready = slices.Clone(good.Ready)
			mutate(&bad)
			if _, err := Verify(genesis, []Certificate{bad}); err == nil {
				t.Fatal("accepted invalid history")
			}
		})
	}
	if _, err := Verify(genesis, []Certificate{good, good}); err == nil {
		t.Fatal("accepted replay")
	}
}

func TestTwoProposersCannotCertifyConflictingOperations(t *testing.T) {
	s := cluster(t, 4, 4)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	clientA, clientB := NewClient(s.genesis, s.addresses), NewClient(s.genesis, s.addresses)
	defer clientA.Close()
	defer clientB.Close()
	var a, b error
	var wg sync.WaitGroup
	wg.Go(func() { _, a = clientA.Publish(ctx, "a", "key", "a") })
	wg.Go(func() { _, b = clientB.Publish(ctx, "b", "key", "b") })
	wg.Wait()
	if a == nil && b == nil {
		t.Fatal("certified a quorum for two proposals at one slot")
	}
}
