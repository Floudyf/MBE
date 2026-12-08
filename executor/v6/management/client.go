package management

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

type Receipt struct {
	OperationID          string      `json:"operation_id"`
	Kind                 string      `json:"kind"`
	Epoch                uint64      `json:"epoch"`
	Sequence             uint64      `json:"sequence"`
	EntryDigest          string      `json:"entry_digest"`
	StartedAtUnixNano    int64       `json:"started_at_unix_nano"`
	AuthorizedAtUnixNano int64       `json:"authorized_at_unix_nano"`
	ReadyAtUnixNano      int64       `json:"ready_at_unix_nano,omitempty"`
	CompletedAtUnixNano  int64       `json:"completed_at_unix_nano"`
	BeforeMembers        []string    `json:"before_members"`
	Members              []string    `json:"members"`
	Applied              []Signature `json:"applied"`
}

type Traffic struct {
	Requests          uint64 `json:"requests"`
	Responses         uint64 `json:"responses"`
	RequestBodyBytes  uint64 `json:"request_body_bytes"`
	ResponseBodyBytes uint64 `json:"response_body_bytes"`
}

type Evidence struct {
	Certificates []Certificate      `json:"certificates"`
	Receipts     []Receipt          `json:"receipts"`
	Traffic      map[string]Traffic `json:"http_application_traffic"`
}

type Verification struct {
	Snapshot         Snapshot `json:"snapshot"`
	Certificates     int      `json:"certificates"`
	VerifiedReceipts int      `json:"verified_receipts"`
	Complete         bool     `json:"complete"`
}

// Client serializes local requests and relays evidence. It does not hold
// candidate keys and cannot authorize an operation.
type Client struct {
	mu              sync.Mutex
	genesis         Genesis
	addresses       map[string]string
	transport       *http.Client
	evidence        Evidence
	state           chainState
	initErr         error
	pending         *Receipt
	outstanding     *Operation
	startedAt       int64
	progress        map[string]uint64
	researchTimeout time.Duration
	lastExchanges   []ResearchExchange
}

func NewClient(genesis Genesis, addresses map[string]string) *Client {
	genesis.Members = slices.Clone(genesis.Members)
	genesis.Candidates = maps.Clone(genesis.Candidates)
	for id, key := range genesis.Candidates {
		genesis.Candidates[id] = slices.Clone(key)
	}
	if genesis.Policy != nil {
		binding := *genesis.Policy
		binding.Method.Parameters = slices.Clone(binding.Method.Parameters)
		binding.ObserverKey = slices.Clone(binding.ObserverKey)
		genesis.Policy = &binding
	}
	state, err := newState(genesis)
	transport := &http.Transport{
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		IdleConnTimeout:     15 * time.Second,
		MaxIdleConnsPerHost: 1,
	}
	return &Client{genesis: genesis, addresses: maps.Clone(addresses), state: state, initErr: err,
		transport: &http.Client{Timeout: 3 * time.Second, Transport: transport, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
		evidence: Evidence{Traffic: map[string]Traffic{}},
		progress: map[string]uint64{},
	}
}

func (c *Client) Publish(ctx context.Context, id, key, value string) (Receipt, error) {
	return c.submit(ctx, Operation{ID: id, Kind: PublishOperation, Key: key, Value: value})
}

func (c *Client) SetEligibility(ctx context.Context, id, candidate string, eligible bool) (Receipt, error) {
	return c.submit(ctx, Operation{ID: id, Kind: EligibilityOperation, Key: candidate, Eligible: &eligible})
}

func (c *Client) Rotate(ctx context.Context, id string, replace int, seed int64) (Receipt, error) {
	return c.RotateWithPolicy(ctx, id, replace, seed, "")
}

func (c *Client) RotateWithPolicy(ctx context.Context, id string, replace int, seed int64, policy string) (Receipt, error) {
	return c.submit(ctx, Operation{ID: id, Kind: RotateOperation, Replace: replace, Seed: seed, MemberSelectionPolicy: policy})
}

func (c *Client) submit(ctx context.Context, operation Operation) (Receipt, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.initErr != nil {
		return Receipt{}, c.initErr
	}
	c.lastExchanges = nil
	for _, r := range c.evidence.Receipts {
		if r.OperationID != operation.ID {
			continue
		}
		if hash(c.evidence.Certificates[r.Sequence-1].Entry.Operation) != hash(operation) {
			return Receipt{}, errors.New("operation ID already used with different parameters")
		}
		return copyReceipt(r), nil
	}
	if c.pending != nil {
		if cert := c.evidence.Certificates[c.pending.Sequence-1]; hash(cert.Entry.Operation) != hash(operation) {
			return Receipt{}, fmt.Errorf("complete acknowledgement of operation %s first", c.pending.OperationID)
		}
		return c.finish(ctx)
	}
	if c.outstanding != nil && hash(*c.outstanding) != hash(operation) {
		return Receipt{}, fmt.Errorf("retry operation %s before submitting another proposal", c.outstanding.ID)
	}
	entry, next, err := nextEntry(c.genesis, c.state, operation)
	if err != nil {
		return Receipt{}, err
	}
	if c.outstanding == nil {
		c.startedAt = time.Now().UnixNano()
	}
	receipt := Receipt{
		OperationID: operation.ID, Kind: operation.Kind, Epoch: next.Epoch, Sequence: entry.Sequence,
		EntryDigest: hash(entry), StartedAtUnixNano: c.startedAt,
		BeforeMembers: slices.Clone(c.state.Members), Members: slices.Clone(next.Members),
	}
	c.outstanding = &operation
	cert := Certificate{Entry: entry}
	cert.Votes, err = c.collect(ctx, c.state.Members, "vote", rpcRequest{Prefix: c.evidence.Certificates, Entry: entry})
	if err != nil {
		return Receipt{}, err
	}
	receipt.AuthorizedAtUnixNano = time.Now().UnixNano()
	if operation.Kind == RotateOperation {
		ready, err := c.collect(ctx, next.Members, "ready", rpcRequest{Prefix: c.evidence.Certificates, Entry: entry, Authorization: &cert})
		if err != nil {
			return Receipt{}, err
		}
		cert.Ready = ready
		receipt.ReadyAtUnixNano = time.Now().UnixNano()
	}
	checked, err := checkCertificate(c.genesis, c.state, cert, true)
	if err != nil {
		return Receipt{}, err
	}
	c.state.advance(entry, checked)
	c.evidence.Certificates = append(c.evidence.Certificates, cert)
	c.pending = &receipt
	return c.finish(ctx)
}

func (c *Client) finish(ctx context.Context) (Receipt, error) {
	cert := c.evidence.Certificates[c.pending.Sequence-1]
	applied, err := c.collect(ctx, c.state.Members, "apply", rpcRequest{Prefix: c.evidence.Certificates, Entry: cert.Entry})
	if err != nil {
		return Receipt{}, err
	}
	c.pending.Applied = applied
	c.pending.CompletedAtUnixNano = time.Now().UnixNano()
	receipt := *c.pending
	c.evidence.Receipts = append(c.evidence.Receipts, receipt)
	c.pending = nil
	c.outstanding = nil
	return copyReceipt(receipt), nil
}

func copyReceipt(r Receipt) Receipt {
	r.BeforeMembers = slices.Clone(r.BeforeMembers)
	r.Members = slices.Clone(r.Members)
	r.Applied = slices.Clone(r.Applied)
	for i := range r.Applied {
		r.Applied[i].Value = slices.Clone(r.Applied[i].Value)
	}
	return r
}

type rpcResult struct {
	nodeID             string
	signature          Signature
	traffic            Traffic
	err                error
	started, completed time.Time
}

func (c *Client) collect(ctx context.Context, members []string, stage string, request rpcRequest) ([]Signature, error) {
	if c.researchTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.researchTimeout)
		defer cancel()
	}
	results := make(chan rpcResult, len(members))
	prefixLength := uint64(len(request.Prefix))
	encoded := map[uint64][]byte{}
	for _, id := range members {
		base := c.progress[id]
		if _, ok := encoded[base]; ok {
			continue
		}
		suffix := request
		suffix.PrefixBase = base
		suffix.Prefix = suffix.Prefix[base:]
		body, err := json.Marshal(suffix)
		if err != nil {
			return nil, err
		}
		if int64(len(body)) > maxRPCBytes {
			return nil, errors.New("management proof exceeds transport limit")
		}
		encoded[base] = body
	}
	for _, id := range members {
		body := encoded[c.progress[id]]
		go func() {
			started := time.Now()
			data, traffic, err := c.request(ctx, id, http.MethodPost, stage, body)
			result := rpcResult{nodeID: id, traffic: traffic, err: err, started: started, completed: time.Now()}
			if err == nil {
				result.err = json.Unmarshal(data, &result.signature)
			}
			results <- result
		}()
	}
	votes := []Signature{}
	accounting := c.evidence.Traffic[stage]
	var errs []error
	signed := signingBody(request.Entry, stage)
	for range members {
		r := <-results
		accounting.Requests += r.traffic.Requests
		accounting.Responses += r.traffic.Responses
		accounting.RequestBodyBytes += r.traffic.RequestBodyBytes
		accounting.ResponseBodyBytes += r.traffic.ResponseBodyBytes
		if r.err != nil {
			c.recordExchange(stage, "failed_response", r)
			errs = append(errs, fmt.Errorf("%s: %w", r.nodeID, r.err))
			continue
		}
		if r.signature.NodeID != r.nodeID || !ed25519.Verify(ed25519.PublicKey(c.genesis.Candidates[r.nodeID]), signed, r.signature.Value) {
			c.recordExchange(stage, "invalid_signature", r)
			errs = append(errs, fmt.Errorf("invalid %s signature from %s", stage, r.nodeID))
			continue
		}
		c.progress[r.nodeID] = prefixLength
		votes = append(votes, r.signature)
		c.recordExchange(stage, "verified_signature", r)
	}
	c.evidence.Traffic[stage] = accounting
	if err := verifyVotes(c.genesis, members, request.Entry, stage, votes); err != nil {
		return nil, errors.Join(append([]error{err}, errs...)...)
	}
	slices.SortFunc(votes, func(a, b Signature) int {
		if a.NodeID < b.NodeID {
			return -1
		}
		if a.NodeID > b.NodeID {
			return 1
		}
		return 0
	})
	return votes, nil
}

func (c *Client) request(ctx context.Context, nodeID, method, stage string, body []byte) ([]byte, Traffic, error) {
	address := c.addresses[nodeID]
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return nil, Traffic{}, fmt.Errorf("invalid management endpoint for %s: %w", nodeID, err)
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || !ip.IsLoopback() {
		return nil, Traffic{}, errors.New("management candidates must use IP loopback endpoints")
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+address+"/v1/"+stage, bytes.NewReader(body))
	if err != nil {
		return nil, Traffic{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	traffic := Traffic{Requests: 1}
	var wroteRequest atomic.Bool
	req = req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				wroteRequest.Store(true)
			}
		},
	}))
	resp, err := c.transport.Do(req)
	if wroteRequest.Load() {
		traffic.RequestBodyBytes = uint64(len(body))
	}
	if err != nil {
		return nil, traffic, err
	}
	defer resp.Body.Close()
	traffic.Responses = 1
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxRPCBytes+1))
	traffic.ResponseBodyBytes = uint64(len(data))
	if err != nil {
		return nil, traffic, err
	}
	if int64(len(data)) > maxRPCBytes {
		return nil, traffic, errors.New("management response too large")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, traffic, fmt.Errorf("management HTTP %d: %.200s", resp.StatusCode, bytes.TrimSpace(data))
	}
	return data, traffic, nil
}

// Recover authenticates candidate histories, then adopts the longest certified
// prefix. A pending proposal can be retried with the same operation ID and data.
func (c *Client) Recover(ctx context.Context) (Snapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.initErr != nil {
		return Snapshot{}, c.initErr
	}
	if c.outstanding != nil {
		return Snapshot{}, errors.New("retry the outstanding proposal first")
	}
	best := c.evidence.Certificates
	responded := false
	type history struct {
		chain []Certificate
		valid bool
	}
	histories := make(chan history, len(c.genesis.Candidates))
	for id := range c.genesis.Candidates {
		go func() {
			data, _, err := c.request(ctx, id, http.MethodGet, "chain", nil)
			var chain []Certificate
			if err != nil || json.Unmarshal(data, &chain) != nil {
				histories <- history{}
				return
			}
			_, err = verifyChain(c.genesis, chain)
			histories <- history{chain: chain, valid: err == nil}
		}()
	}
	for range c.genesis.Candidates {
		result := <-histories
		if !result.valid {
			continue
		}
		chain := result.chain
		responded = true
		for i := 0; i < min(len(chain), len(best)); i++ {
			if hash(chain[i].Entry) != hash(best[i].Entry) {
				return Snapshot{}, errors.New("conflicting authenticated histories")
			}
		}
		if len(chain) > len(best) {
			best = chain
		}
	}
	if !responded {
		return Snapshot{}, errors.New("no reachable candidate supplied a valid chain")
	}
	state, err := verifyChain(c.genesis, best)
	if err != nil {
		return Snapshot{}, err
	}
	c.state = state
	c.evidence.Certificates = best
	return state.Snapshot, nil
}

func (c *Client) Evidence() Evidence {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Isolate the log from nested slices and values returned to callers.
	var snapshot Evidence
	raw, _ := json.Marshal(c.evidence)
	_ = json.Unmarshal(raw, &snapshot)
	return snapshot
}

func (c *Client) Close() {
	c.transport.CloseIdleConnections()
}

// VerifyEvidence checks the chain and authenticates each reported operation's
// applied quorum. Timing fields are client observations, not signed timestamps.
func VerifyEvidence(genesis Genesis, evidence Evidence) (Verification, error) {
	if len(evidence.Certificates) > maxOperations || len(evidence.Receipts) > len(evidence.Certificates) {
		return Verification{}, errors.New("management evidence exceeds operation limit")
	}
	state, err := newState(genesis)
	if err != nil {
		return Verification{}, err
	}
	receipts := map[uint64]Receipt{}
	for _, r := range evidence.Receipts {
		if r.Sequence == 0 || r.Sequence > uint64(len(evidence.Certificates)) || receipts[r.Sequence].Sequence != 0 {
			return Verification{}, errors.New("duplicate or unknown management receipt")
		}
		receipts[r.Sequence] = r
	}
	for _, cert := range evidence.Certificates {
		next, err := checkCertificate(genesis, state, cert, true)
		if err != nil {
			return Verification{}, err
		}
		if r, found := receipts[next.Sequence]; found {
			if r.OperationID != cert.Entry.Operation.ID || r.Kind != cert.Entry.Operation.Kind ||
				r.Epoch != next.Epoch || r.EntryDigest != next.Head ||
				!slices.Equal(r.BeforeMembers, state.Members) || !slices.Equal(r.Members, next.Members) ||
				r.StartedAtUnixNano <= 0 || r.AuthorizedAtUnixNano < r.StartedAtUnixNano ||
				r.CompletedAtUnixNano < r.AuthorizedAtUnixNano ||
				(r.Kind == RotateOperation && (r.ReadyAtUnixNano < r.AuthorizedAtUnixNano || r.ReadyAtUnixNano > r.CompletedAtUnixNano)) ||
				(r.Kind != RotateOperation && r.ReadyAtUnixNano != 0) {
				return Verification{}, errors.New("management receipt does not match certified operation")
			}
			if err := verifyVotes(genesis, next.Members, cert.Entry, "apply", r.Applied); err != nil {
				return Verification{}, err
			}
		}
		state.advance(cert.Entry, next)
	}
	return Verification{Snapshot: state.Snapshot, Certificates: len(evidence.Certificates), VerifiedReceipts: len(receipts),
		Complete: len(receipts) == len(evidence.Certificates)}, nil
}
