package management

import (
	"context"
	"testing"
	"time"
)

func TestProbeObservesOldFenceAndCertifiedRecovery(t *testing.T) {
	cluster := cluster(t, 8, 4)
	publisher := NewClient(cluster.genesis, cluster.addresses)
	defer publisher.Close()
	observer := NewClient(cluster.genesis, cluster.addresses)
	defer observer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	before := publisher.ProbeHead()
	probe := func(head ProbeHead, available bool) ProbeResult {
		t.Helper()
		result, err := observer.Probe(ctx, head)
		if err != nil {
			t.Fatal(err)
		}
		if (result.Accepts >= result.Quorum) != available {
			t.Fatalf("epoch %d availability = %d/%d, expected %t", head.Epoch, result.Accepts, result.Quorum, available)
		}
		return result
	}
	first := probe(before, true)
	// Leave fewer candidates than the new committee's readiness quorum.
	unavailable := []string{"m04", "m05", "m06"}
	for _, id := range unavailable {
		cluster.stop[id]()
	}
	if _, err := publisher.Rotate(ctx, "r1", 4, 12); err == nil {
		t.Fatal("handoff succeeded without a ready quorum")
	}
	fenced := probe(before, false)
	if len(fenced.Proofs) < fenced.Quorum || first.Nonce == fenced.Nonce {
		t.Fatal("lack of readiness should carry independently signed refusals")
	}
	if len(observer.Evidence().Certificates) != 0 {
		t.Fatal("a read-only probe changed the management log")
	}
	for _, id := range unavailable {
		cluster.start(t, id)
	}
	if _, err := publisher.Rotate(ctx, "r1", 4, 12); err != nil {
		t.Fatal(err)
	}
	if publisher.ProbeHead().Epoch != 1 {
		t.Fatal("verified handoff did not activate the next epoch")
	}
	probe(publisher.ProbeHead(), true)
	probe(before, false)
}
