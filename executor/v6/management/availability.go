package management

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
)

type ProbeHead struct {
	Epoch    uint64   `json:"epoch"`
	Sequence uint64   `json:"sequence"`
	Head     string   `json:"head"`
	Members  []string `json:"members"`
}

type ProbeReply struct {
	NodeID    string `json:"node_id"`
	Accepting bool   `json:"accepting"`
	Signature []byte `json:"signature"`
}

type ProbeResult struct {
	Head    ProbeHead    `json:"head"`
	Nonce   string       `json:"nonce"`
	Quorum  int          `json:"quorum"`
	Proofs  []ProbeReply `json:"proofs"`
	Accepts int          `json:"accepts"`
	Traffic Traffic      `json:"http_application_traffic"`
}

type probeRequest struct {
	Epoch    uint64 `json:"epoch"`
	Sequence uint64 `json:"sequence"`
	Head     string `json:"head"`
	Nonce    string `json:"nonce"`
}

func probeBody(genesisDigest, nodeID string, request probeRequest, accepting bool) []byte {
	body, _ := json.Marshal(struct {
		Context, Genesis, NodeID string
		Request                  probeRequest
		Accepting                bool
	}{"mbe-management-write-admission-probe-v1", genesisDigest, nodeID, request, accepting})
	return body
}

// ProbeHead returns the authenticated prefix currently known to this relay.
// A separate observer can use it without sharing the relay's mutex or transport.
func (c *Client) ProbeHead() ProbeHead {
	c.mu.Lock()
	defer c.mu.Unlock()
	return ProbeHead{c.state.Epoch, c.state.Sequence, c.state.Head, slices.Clone(c.state.Members)}
}

// Probe samples availability without creating an ordered operation, taking a
// vote slot, applying a prefix, or adding bytes to the operation relay's counters.
func (c *Client) Probe(ctx context.Context, head ProbeHead) (ProbeResult, error) {
	if c.initErr != nil {
		return ProbeResult{}, c.initErr
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return ProbeResult{}, err
	}
	if len(head.Members) == 0 {
		return ProbeResult{}, errors.New("probe has no known committee")
	}
	request := probeRequest{head.Epoch, head.Sequence, head.Head, hex.EncodeToString(random[:])}
	body, err := json.Marshal(request)
	if err != nil {
		return ProbeResult{}, err
	}
	result := ProbeResult{Head: head, Nonce: request.Nonce, Quorum: 2*len(head.Members)/3 + 1}
	type response struct {
		reply   ProbeReply
		valid   bool
		traffic Traffic
	}
	digest := hash(c.genesis)
	responses := make(chan response, len(head.Members))
	for _, id := range head.Members {
		go func() {
			data, traffic, err := c.request(ctx, id, http.MethodPost, "probe", body)
			var reply ProbeReply
			key := c.genesis.Candidates[id]
			valid := err == nil && json.Unmarshal(data, &reply) == nil && reply.NodeID == id &&
				len(key) == ed25519.PublicKeySize && ed25519.Verify(key, probeBody(digest, id, request, reply.Accepting), reply.Signature)
			responses <- response{reply, valid, traffic}
		}()
	}
	for range head.Members {
		item := <-responses
		result.Traffic.Requests += item.traffic.Requests
		result.Traffic.Responses += item.traffic.Responses
		result.Traffic.RequestBodyBytes += item.traffic.RequestBodyBytes
		result.Traffic.ResponseBodyBytes += item.traffic.ResponseBodyBytes
		if item.valid {
			result.Proofs = append(result.Proofs, item.reply)
			if item.reply.Accepting {
				result.Accepts++
			}
		}
	}
	slices.SortFunc(result.Proofs, func(a, b ProbeReply) int { return strings.Compare(a.NodeID, b.NodeID) })
	return result, nil
}

func (n *node) handleProbe(w http.ResponseWriter, r *http.Request) {
	var request probeRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 512))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid probe request", http.StatusBadRequest)
		return
	}
	nonce, err := hex.DecodeString(request.Nonce)
	if err != nil || len(nonce) != 16 || len(request.Head) != 64 {
		http.Error(w, "invalid probe identity", http.StatusBadRequest)
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	accepting := n.failed == nil && n.state.Epoch == request.Epoch && n.state.Sequence == request.Sequence &&
		n.state.Head == request.Head && slices.Contains(n.state.Members, n.cfg.NodeID) &&
		n.votes[n.state.Sequence+1] == "" && n.ready[n.state.Sequence+1] == ""
	body := probeBody(hash(n.cfg.Genesis), n.cfg.NodeID, request, accepting)
	writeJSON(w, ProbeReply{n.cfg.NodeID, accepting, ed25519.Sign(n.cfg.PrivateKey, body)})
}
