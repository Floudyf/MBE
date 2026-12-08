package p2p

import (
	"bytes"
	"context"
	"testing"
	"time"

	"metaverse-chainlab/executor/realism/faults"
)

func TestMessageEncodeDecode(t *testing.T) {
	msg, err := NewEnvelope(MessageNodeHello, "n0", "n1", "s0", 1, 0, 1, map[string]string{"hello": "world"})
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := Encode(&buf, msg); err != nil {
		t.Fatal(err)
	}
	got, _, err := Decode(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if got.MessageID != msg.MessageID || got.MessageType != MessageNodeHello {
		t.Fatalf("unexpected decoded message: %+v", got)
	}
}

func TestP2PFaultPolicyDelayLogsRealDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	received := make(chan MessageEnvelope, 1)
	b := NewTransport("n1", "127.0.0.1:0", nil, func(ctx context.Context, msg MessageEnvelope) error {
		received <- msg
		return nil
	})
	b.Log.EnableApplicationTraffic()
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	a := NewTransport("n0", "127.0.0.1:0", []Peer{{NodeID: "n1", ListenAddr: b.ListenAddr}}, nil)
	defer a.Stop()
	a.Log.EnableApplicationTraffic()
	a.SetFaultPolicy(faults.Policy{Enabled: true, DelayMS: 25, Seed: 1})
	msg, err := NewEnvelope(MessageNodeHello, "n0", "n1", "s0", 1, 0, 1, map[string]string{"hello": "world"})
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := a.Send(ctx, "n1", msg); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed < 20*time.Millisecond {
		t.Fatalf("expected real delay, got %s", elapsed)
	}
	select {
	case <-received:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delayed send")
	}
	if !hasLogDirection(a.Log.Entries(), "fault_delay_send") {
		t.Fatalf("expected fault_delay_send log")
	}
	var encoded bytes.Buffer
	if err := Encode(&encoded, msg); err != nil {
		t.Fatal(err)
	}
	length := uint64(encoded.Len())
	if actual, ok := a.Log.ApplicationTraffic(); !ok || actual != (ApplicationTraffic{SentMessages: 1, SentBytes: length}) {
		t.Fatalf("sender envelope evidence %+v", actual)
	}
	if actual, ok := b.Log.ApplicationTraffic(); !ok || actual != (ApplicationTraffic{ReceivedMessages: 1, ReceivedBytes: length}) {
		t.Fatalf("receiver envelope evidence %+v", actual)
	}
}

func TestP2PFaultPolicyDropByMessageType(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	received := make(chan MessageEnvelope, 1)
	b := NewTransport("n1", "127.0.0.1:0", nil, func(ctx context.Context, msg MessageEnvelope) error {
		received <- msg
		return nil
	})
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	a := NewTransport("n0", "127.0.0.1:0", []Peer{{NodeID: "n1", ListenAddr: b.ListenAddr}}, nil)
	a.SetFaultPolicy(faults.Policy{Enabled: true, DropMessageTypes: []string{MessageNodeHello}, Seed: 1})
	msg, err := NewEnvelope(MessageNodeHello, "n0", "n1", "s0", 1, 0, 1, map[string]string{"hello": "world"})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Send(ctx, "n1", msg); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-received:
		t.Fatalf("message should have been dropped, got %+v", got)
	case <-time.After(100 * time.Millisecond):
	}
	if !hasLogDirection(a.Log.Entries(), "fault_drop_send") {
		t.Fatalf("expected fault_drop_send log")
	}
}

func hasLogDirection(entries []NetworkLogEntry, direction string) bool {
	for _, entry := range entries {
		if entry.Direction == direction {
			return true
		}
	}
	return false
}

func TestSendReceiveAndBroadcast(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	received := make(chan MessageEnvelope, 2)
	b := NewTransport("n1", "127.0.0.1:0", nil, func(ctx context.Context, msg MessageEnvelope) error {
		received <- msg
		return nil
	})
	c := NewTransport("n2", "127.0.0.1:0", nil, func(ctx context.Context, msg MessageEnvelope) error {
		received <- msg
		return nil
	})
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer c.Stop()
	a := NewTransport("n0", "127.0.0.1:0", []Peer{{NodeID: "n1", ListenAddr: b.ListenAddr}, {NodeID: "n2", ListenAddr: c.ListenAddr}}, nil)
	msg, err := NewEnvelope(MessageNodeHello, "n0", "", "s0", 1, 0, 1, map[string]string{"hello": "world"})
	if err != nil {
		t.Fatal(err)
	}
	if errs := a.Broadcast(ctx, msg); len(errs) != 0 {
		t.Fatalf("broadcast errors: %v", errs)
	}
	for i := 0; i < 2; i++ {
		select {
		case got := <-received:
			if got.MessageType != MessageNodeHello {
				t.Fatalf("unexpected message: %+v", got)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for broadcast")
		}
	}
	if len(a.Log.Entries()) < 2 || len(b.Log.Entries()) < 1 {
		t.Fatalf("expected network logs")
	}
}

func TestPersistentSendReusesConnectionForBurst(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	received := make(chan MessageEnvelope, 100)
	b := NewTransport("n1", "127.0.0.1:0", nil, func(ctx context.Context, msg MessageEnvelope) error {
		received <- msg
		return nil
	})
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	a := NewTransport("n0", "127.0.0.1:0", []Peer{{NodeID: "n1", ListenAddr: b.ListenAddr}}, nil)
	defer a.Stop()
	for i := 0; i < 100; i++ {
		msg, err := NewEnvelope(MessagePBFTPrepare, "n0", "n1", "s0", uint64(i+1), 0, uint64(i+1), map[string]int{"sequence": i})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Send(ctx, "n1", msg); err != nil {
			t.Fatalf("burst send %d: %v", i, err)
		}
	}
	for i := 0; i < 100; i++ {
		select {
		case <-received:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out receiving burst message %d", i)
		}
	}
}

func TestStateAccessLaneBypassesBlockedDefaultPeerStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	received := make(chan MessageEnvelope, 2)
	b := NewTransport("n1", "127.0.0.1:0", nil, func(_ context.Context, msg MessageEnvelope) error {
		received <- msg
		return nil
	})
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Stop()
	a := NewTransport("n0", "127.0.0.1:0", []Peer{{NodeID: "n1", ListenAddr: b.ListenAddr}}, nil)
	defer a.Stop()
	warmup, err := NewEnvelope(MessagePBFTPrePrepare, "n0", "n1", "s0", 1, 0, 1, map[string]string{"payload": "warmup"})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Send(ctx, "n1", warmup); err != nil {
		t.Fatal(err)
	}
	select {
	case <-received:
	case <-time.After(time.Second):
		t.Fatal("warmup did not arrive")
	}
	a.connMu.Lock()
	defaultStream := a.outbound["n1"]
	a.connMu.Unlock()
	if defaultStream == nil {
		t.Fatal("warmup did not create the default peer stream")
	}
	defaultStream.mu.Lock()
	defer defaultStream.mu.Unlock()
	blockedDefault := make(chan error, 1)
	go func() {
		blockedDefault <- a.Send(ctx, "n1", warmup)
	}()
	stateAccess, err := NewEnvelope("V5_STATE_FETCH_RESPONSE", "n0", "n1", "s0", 1, 0, 1, map[string]string{"payload": "state"})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.SendStateAccess(ctx, "n1", stateAccess); err != nil {
		t.Fatalf("state-access send was blocked by the default peer stream: %v", err)
	}
	select {
	case got := <-received:
		if got.MessageType != "V5_STATE_FETCH_RESPONSE" {
			t.Fatalf("received %s before state-access response", got.MessageType)
		}
	case <-time.After(time.Second):
		t.Fatal("state-access message was blocked behind default peer stream")
	}
	select {
	case err := <-blockedDefault:
		t.Fatalf("default send unexpectedly completed while its stream was locked: %v", err)
	default:
	}
}

func TestTransportStopDoesNotPanicAcceptLoop(t *testing.T) {
	for i := 0; i < 100; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		tp := NewTransport("n0", "127.0.0.1:0", nil, nil)
		if err := tp.Start(ctx); err != nil {
			cancel()
			t.Fatalf("start transport: %v", err)
		}
		cancel()
		if err := tp.Stop(); err != nil {
			t.Fatalf("stop transport: %v", err)
		}
		if err := tp.Stop(); err != nil {
			t.Fatalf("second stop transport: %v", err)
		}
	}
}

func TestMultipleTransportConcurrentStopDoesNotPanic(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	transports := make([]*Transport, 0, 20)
	for i := 0; i < 20; i++ {
		tp := NewTransport("n-stop", "127.0.0.1:0", nil, nil)
		if err := tp.Start(ctx); err != nil {
			t.Fatal(err)
		}
		transports = append(transports, tp)
	}
	done := make(chan struct{}, len(transports))
	for _, tp := range transports {
		go func(next *Transport) {
			_ = next.Stop()
			done <- struct{}{}
		}(tp)
	}
	for range transports {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for transport stop")
		}
	}
}
