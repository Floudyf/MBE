package p2p

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"metaverse-chainlab/executor/realism/faults"
)

type Handler func(context.Context, MessageEnvelope) error

type Transport struct {
	NodeID              string
	ListenAddr          string
	Peers               map[string]Peer
	Log                 *NetworkLog
	handler             Handler
	listener            net.Listener
	cancel              context.CancelFunc
	faults              faults.Policy
	wg                  sync.WaitGroup
	mu                  sync.Mutex
	connMu              sync.Mutex
	outbound            map[string]*outboundConn
	stateAccessOutbound map[string]*outboundConn
	catchupOutbound     map[string]*outboundConn
	inbound             map[net.Conn]struct{}
}

type outboundConn struct {
	conn                  net.Conn
	mu                    sync.Mutex
	stateAccessPriorityV2 stateAccessWriteAdmissionV2 // opt-in; PBFT/other methods unchanged
}

func NewTransport(nodeID, listenAddr string, peers []Peer, handler Handler) *Transport {
	peerMap := map[string]Peer{}
	for _, p := range peers {
		if p.NodeID != "" && p.NodeID != nodeID {
			peerMap[p.NodeID] = p
		}
	}
	return &Transport{NodeID: nodeID, ListenAddr: listenAddr, Peers: peerMap, Log: &NetworkLog{}, handler: handler, outbound: map[string]*outboundConn{}, stateAccessOutbound: map[string]*outboundConn{}, catchupOutbound: map[string]*outboundConn{}, inbound: map[net.Conn]struct{}{}}
}

func (t *Transport) Start(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.listener != nil {
		return nil
	}
	if t.ListenAddr == "" {
		t.ListenAddr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", t.ListenAddr)
	if err != nil {
		return fmt.Errorf("start p2p listener: %w", err)
	}
	t.ListenAddr = ln.Addr().String()
	child, cancel := context.WithCancel(ctx)
	t.listener = ln
	t.cancel = cancel
	t.wg.Add(1)
	go t.acceptLoop(child, ln)
	return nil
}

func (t *Transport) SetPeers(peers []Peer) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.Peers = map[string]Peer{}
	for _, p := range peers {
		if p.NodeID != "" && p.NodeID != t.NodeID {
			t.Peers[p.NodeID] = p
		}
	}
}

func (t *Transport) SetFaultPolicy(policy faults.Policy) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.faults = policy
}

func (t *Transport) Stop() error {
	t.mu.Lock()
	cancel := t.cancel
	ln := t.listener
	t.cancel = nil
	t.listener = nil
	t.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	t.connMu.Lock()
	for peerID, outbound := range t.outbound {
		_ = outbound.conn.Close()
		delete(t.outbound, peerID)
	}
	for peerID, outbound := range t.stateAccessOutbound {
		_ = outbound.conn.Close()
		delete(t.stateAccessOutbound, peerID)
	}
	for peerID, outbound := range t.catchupOutbound {
		_ = outbound.conn.Close()
		delete(t.catchupOutbound, peerID)
	}
	for conn := range t.inbound {
		_ = conn.Close()
		delete(t.inbound, conn)
	}
	t.connMu.Unlock()
	t.wg.Wait()
	return nil
}

func (t *Transport) acceptLoop(ctx context.Context, ln net.Listener) {
	defer t.wg.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return
			default:
				return
			}
		}
		t.connMu.Lock()
		t.inbound[conn] = struct{}{}
		t.connMu.Unlock()
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			t.handleConn(ctx, conn)
		}()
	}
}

func (t *Transport) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	defer func() {
		t.connMu.Lock()
		delete(t.inbound, conn)
		t.connMu.Unlock()
	}()
	reader := bufio.NewReader(conn)
	for {
		start := time.Now()
		msg, n, err := DecodeReader(reader)
		entry := NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: msg.FromNode, Direction: "receive", MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Bytes: n, Success: err == nil, LatencyMS: time.Since(start).Milliseconds()}
		if err != nil {
			entry.Error = err.Error()
			t.Log.Add(entry)
			return
		}
		if msg.ToNode != "" && msg.ToNode != t.NodeID {
			entry.Success = false
			entry.Error = "p2p envelope addressed to different node"
			t.Log.Add(entry)
			return
		}
		if decision := t.faultDecision("receive", msg.FromNode, msg); decision.FaultEvent {
			if decision.Delay > 0 {
				time.Sleep(decision.Delay)
				t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: msg.FromNode, Direction: "fault_delay_receive", MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Success: true, Error: decision.Reason, LatencyMS: decision.Delay.Milliseconds()})
			}
			if decision.Drop {
				t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: msg.FromNode, Direction: "fault_drop_receive", MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Success: false, Error: decision.Reason})
				return
			}
		}
		t.Log.Add(entry)
		var handlerErr error
		if t.handler == nil {
			handlerErr = fmt.Errorf("p2p handler is not configured")
		} else {
			handlerErr = t.handler(ctx, msg)
		}
		if handlerErr != nil {
			t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: msg.FromNode, Direction: "handler", MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Success: false, Error: handlerErr.Error()})
		}
		// Only the explicit client admission protocol receives a reply on the
		// same connection. Ordinary gossip, PBFT and state lanes are unchanged.
		if msg.MessageType == MessageTXGossip && msg.FromNode == ClientAdmissionOriginV1 {
			receipt := ClientAdmissionReceiptV1{ReferenceMessageID: msg.MessageID, Accepted: handlerErr == nil}
			if handlerErr != nil {
				receipt.Reason = handlerErr.Error()
			}
			ack, ackErr := NewEnvelope(MessageClientAdmissionAckV1, t.NodeID, ClientAdmissionOriginV1, msg.ShardID, 0, 0, 0, receipt)
			if ackErr == nil {
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				var bytesWritten int
				bytesWritten, ackErr = encodeWithCount(conn, ack)
				_ = conn.SetWriteDeadline(time.Time{})
				if ackErr == nil {
					t.Log.recordAdmissionAck(bytesWritten)
				}
			}
			if ackErr != nil {
				t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: msg.FromNode, Direction: "client_admission_ack_v1", MessageType: msg.MessageType, MessageID: msg.MessageID, Success: false, Error: ackErr.Error()})
				return
			}
		}

	}
}

func (t *Transport) Send(ctx context.Context, peerID string, msg MessageEnvelope) error {
	return t.send(ctx, peerID, msg, t.outbound, "send")
}

// SendStateAccess uses a persistent per-peer TCP lane that is independent of
// PBFT/gossip writes. It prevents bulk consensus envelopes from delaying a
// request/response RPC past its state-access deadline.
func (t *Transport) SendStateAccess(ctx context.Context, peerID string, msg MessageEnvelope) error {
	return t.send(ctx, peerID, msg, t.stateAccessOutbound, "state_access_send")
}

// SendCatchup gives bulk certified recovery traffic a dedicated persistent
// per-peer TCP lane while retaining the same configured network-fault policy.
func (t *Transport) SendCatchup(ctx context.Context, peerID string, msg MessageEnvelope) error {
	t.connMu.Lock()
	if t.catchupOutbound == nil {
		t.catchupOutbound = map[string]*outboundConn{}
	}
	lane := t.catchupOutbound
	t.connMu.Unlock()
	return t.send(ctx, peerID, msg, lane, "send")
}

func (t *Transport) send(ctx context.Context, peerID string, msg MessageEnvelope, outboundByPeer map[string]*outboundConn, direction string) error {
	peer, ok := t.Peers[peerID]
	if !ok {
		return fmt.Errorf("unknown peer %s", peerID)
	}
	msg.ToNode = peerID
	// ToNode participates in Digest/MessageID, so every addressed copy must be
	// finalized after the destination is set. Re-finalization is deterministic
	// and keeps retries idempotent.
	msg = FinalizeEnvelope(msg)
	if decision := t.faultDecision("send", peerID, msg); decision.FaultEvent {
		if decision.Delay > 0 {
			time.Sleep(decision.Delay)
			t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: peerID, Direction: "fault_delay_" + direction, MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Success: true, Error: decision.Reason, LatencyMS: decision.Delay.Milliseconds()})
		}
		if decision.Drop {
			t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: peerID, Direction: "fault_drop_" + direction, MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Success: false, Error: decision.Reason})
			return nil
		}
	}
	for attempt := 0; attempt < 3; attempt++ {
		start := time.Now()
		outbound, err := t.outboundFor(ctx, peerID, peer.ListenAddr, outboundByPeer)
		// MBE_MT_RESOURCE_LANE_V2: tagged MetaTrack state writes arbitrate
		// only at the real per-peer TCP Encode lock. Dial/retry and ACK wait
		// remain outside the admitted service interval.
		var resourceDoneV2 func()
		var classTaggedV2 bool
		if err == nil && direction == "state_access_send" {
			if kind, tagged := ctx.Value(stateAccessClassKeyV2{}).(string); tagged && (kind == "critical" || kind == "background") {
				classTaggedV2 = true
				queueStartV2 := time.Now()
				var queuedV2 bool
				resourceDoneV2, queuedV2, err = outbound.stateAccessPriorityV2.enter(ctx, kind == "critical")
				if queuedV2 {
					t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: peerID, Direction: "state_access_priority_wait_v2", MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Success: err == nil, LatencyMS: time.Since(queueStartV2).Milliseconds()})
				}
			}
		}
		var envelopeBytes int
		if err == nil {
			outbound.mu.Lock()
			_ = outbound.conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			envelopeBytes, err = encodeWithCount(outbound.conn, msg)
			outbound.mu.Unlock()
		}
		if resourceDoneV2 != nil {
			resourceDoneV2()
		}
		if classTaggedV2 && err != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if err == nil {
			t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: peerID, Direction: direction, MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Bytes: len(msg.Payload), Success: true, LatencyMS: time.Since(start).Milliseconds(), envelopeBytes: envelopeBytes})
			return nil
		}
		t.dropOutbound(peerID, outbound, outboundByPeer)
		if attempt < 2 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 10 * time.Millisecond):
			}
			continue
		}
		t.Log.Add(NetworkLogEntry{Timestamp: time.Now().UnixMilli(), NodeID: t.NodeID, PeerID: peerID, Direction: direction, MessageType: msg.MessageType, MessageID: msg.MessageID, Height: msg.Height, View: msg.View, Sequence: msg.Sequence, Bytes: len(msg.Payload), Success: false, Error: err.Error(), LatencyMS: time.Since(start).Milliseconds()})
		return fmt.Errorf("send p2p to %s: %w", peerID, err)
	}
	return fmt.Errorf("send p2p to %s failed", peerID)
}

func (t *Transport) outboundFor(ctx context.Context, peerID, address string, outboundByPeer map[string]*outboundConn) (*outboundConn, error) {
	t.connMu.Lock()
	defer t.connMu.Unlock()
	if outbound := outboundByPeer[peerID]; outbound != nil {
		return outbound, nil
	}
	dialer := net.Dialer{Timeout: 2 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, err
	}
	outbound := &outboundConn{conn: conn}
	outboundByPeer[peerID] = outbound
	return outbound, nil
}

func (t *Transport) dropOutbound(peerID string, outbound *outboundConn, outboundByPeer map[string]*outboundConn) {
	if outbound == nil {
		return
	}
	t.connMu.Lock()
	if current := outboundByPeer[peerID]; current == outbound {
		delete(outboundByPeer, peerID)
		_ = outbound.conn.Close()
	}
	t.connMu.Unlock()
}

func (t *Transport) Broadcast(ctx context.Context, msg MessageEnvelope) []error {
	var errs []error
	for peerID, peer := range t.Peers {
		// Consensus and transaction gossip are shard-local. Cross-shard
		// protocol messages use Send/sendToNode so their target is explicit.
		if msg.ShardID != "" && peer.ShardID != "" && peer.ShardID != msg.ShardID {
			continue
		}
		next := msg
		next.ToNode = peerID
		if err := t.Send(ctx, peerID, next); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

func (t *Transport) faultDecision(direction, peerID string, msg MessageEnvelope) faults.Decision {
	t.mu.Lock()
	policy := t.faults
	t.mu.Unlock()
	return policy.Decide(direction, peerID, msg.MessageType, msg.MessageID)
}

// MBE_PBFT_CATCHUP_TAIL_CLOSURE_20260821_V5
