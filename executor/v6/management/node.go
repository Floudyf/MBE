package management

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

const maxRPCBytes int64 = 32 << 20

type NodeConfig struct {
	Genesis        Genesis              `json:"genesis"`
	NodeID         string               `json:"node_id"`
	DataDir        string               `json:"data_dir"`
	PrivateKey     ed25519.PrivateKey   `json:"-"`
	OnReady        func(net.Addr) error `json:"-"`
	ResearchFaults []ResearchFault      `json:"research_faults,omitempty"`
}

type rpcRequest struct {
	PrefixBase    uint64        `json:"prefix_base,omitempty"`
	Prefix        []Certificate `json:"prefix,omitempty"`
	Entry         Entry         `json:"entry"`
	Authorization *Certificate  `json:"authorization,omitempty"`
}

type record struct {
	Kind        string       `json:"kind"`
	Entry       *Entry       `json:"entry,omitempty"`
	Certificate *Certificate `json:"certificate,omitempty"`
}

type node struct {
	mu     sync.Mutex
	cfg    NodeConfig
	state  chainState
	chain  []Certificate
	votes  map[uint64]string
	ready  map[uint64]string
	log    *os.File
	failed error
}

func openNode(cfg NodeConfig) (*node, error) {
	state, err := newState(cfg.Genesis)
	if err != nil {
		return nil, err
	}
	pub, exists := cfg.Genesis.Candidates[cfg.NodeID]
	if !exists || len(cfg.PrivateKey) != ed25519.PrivateKeySize ||
		!bytes.Equal(ed25519.NewKeyFromSeed(cfg.PrivateKey.Seed()), cfg.PrivateKey) ||
		!bytes.Equal(cfg.PrivateKey.Public().(ed25519.PublicKey), pub) {
		return nil, errors.New("management key does not match the pinned candidate identity")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("missing management data directory")
	}
	for _, fault := range cfg.ResearchFaults {
		if !cfg.Genesis.Research || fault.NodeID != cfg.NodeID {
			return nil, errors.New("management fault configuration must refer to this research candidate")
		}
		if err := fault.Validate(); err != nil {
			return nil, err
		}
	}
	if err := os.MkdirAll(cfg.DataDir, 0700); err != nil {
		return nil, err
	}
	log, err := os.OpenFile(filepath.Join(cfg.DataDir, "journal.jsonl"), os.O_RDWR|os.O_CREATE|os.O_APPEND, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockJournal(log); err != nil {
		_ = log.Close()
		return nil, fmt.Errorf("management journal already in use or unavailable: %w", err)
	}
	n := &node{cfg: cfg, state: state, log: log, votes: map[uint64]string{}, ready: map[uint64]string{}}
	if err := n.load(); err != nil {
		_ = log.Close()
		return nil, err
	}
	return n, nil
}

func (n *node) load() error {
	r := bufio.NewReader(n.log)
	for {
		raw, err := r.ReadSlice('\n')
		if err == bufio.ErrBufferFull {
			raw, err = n.readLongRecord(r, raw)
		}
		if err == io.EOF && len(raw) == 0 {
			return nil
		}
		if err != nil {
			return fmt.Errorf("invalid management journal: %w", err)
		}
		var item record
		if err := json.Unmarshal(raw, &item); err != nil {
			return fmt.Errorf("invalid management journal: %w", err)
		}
		switch item.Kind {
		case "vote":
			if item.Entry == nil {
				return errors.New("invalid vote journal record")
			}
			if err := n.validateVote(*item.Entry); err != nil {
				return err
			}
			n.votes[item.Entry.Sequence] = hash(*item.Entry)
		case "ready":
			if item.Certificate == nil {
				return errors.New("invalid readiness journal record")
			}
			if err := n.validateReady(*item.Certificate); err != nil {
				return err
			}
			n.ready[item.Certificate.Entry.Sequence] = hash(item.Certificate.Entry)
		case "apply":
			if item.Certificate == nil {
				return errors.New("invalid apply journal record")
			}
			if err := n.apply(*item.Certificate, false); err != nil {
				return err
			}
		default:
			return errors.New("unknown management journal record")
		}
	}
}

func (n *node) readLongRecord(r *bufio.Reader, first []byte) ([]byte, error) {
	raw := slices.Clone(first)
	for len(raw) < 256<<10 {
		more, err := r.ReadSlice('\n')
		raw = append(raw, more...)
		if err != bufio.ErrBufferFull {
			return raw, err
		}
	}
	return nil, errors.New("management journal record exceeds limit")
}

func (n *node) append(item record) error {
	data, err := json.Marshal(item)
	if err == nil {
		_, err = n.log.Write(append(data, '\n'))
	}
	if err == nil {
		err = n.log.Sync()
	}
	if err != nil {
		n.failed = fmt.Errorf("management journal unavailable: %w", err)
	}
	return n.failed
}

func (n *node) apply(cert Certificate, durable bool) error {
	next, err := checkCertificate(n.cfg.Genesis, n.state, cert, true)
	if err != nil {
		return err
	}
	if durable {
		if err := n.append(record{Kind: "apply", Certificate: &cert}); err != nil {
			return err
		}
	}
	n.state.advance(cert.Entry, next)
	n.chain = append(n.chain, cert)
	// Once a certified prefix is durable the old slot can no longer be voted.
	delete(n.votes, cert.Entry.Sequence)
	delete(n.ready, cert.Entry.Sequence)
	return nil
}

func (n *node) syncChain(base uint64, prefix []Certificate) error {
	if base > n.state.Sequence || uint64(len(prefix)) < n.state.Sequence-base ||
		uint64(len(prefix)) > maxOperations-base {
		return errors.New("stale or excessive certified prefix")
	}
	offset := n.state.Sequence - base
	if offset > 0 && hash(prefix[offset-1].Entry) != n.state.Head {
		return errors.New("conflicting certified prefix")
	}
	for _, cert := range prefix[offset:] {
		if err := n.apply(cert, true); err != nil {
			return err
		}
	}
	return nil
}

func (n *node) validateVote(entry Entry) error {
	if !slices.Contains(n.state.Members, n.cfg.NodeID) {
		return errors.New("node is outside the current committee")
	}
	expected, _, err := nextEntry(n.cfg.Genesis, n.state, entry.Operation)
	if err != nil {
		return err
	}
	digest := hash(entry)
	if hash(expected) != digest {
		return errors.New("unexpected management proposal")
	}
	if vote, found := n.votes[entry.Sequence]; found && vote != digest {
		return errors.New("management vote fenced at this sequence")
	}
	return nil
}

func (n *node) validateReady(cert Certificate) error {
	if cert.Entry.Operation.Kind != RotateOperation || !slices.Contains(cert.Entry.NextMembers, n.cfg.NodeID) {
		return errors.New("node is outside the proposed next committee")
	}
	if _, err := checkCertificate(n.cfg.Genesis, n.state, cert, false); err != nil {
		return err
	}
	if vote, found := n.ready[cert.Entry.Sequence]; found && vote != hash(cert.Entry) {
		return errors.New("readiness already fenced at this sequence")
	}
	return nil
}

func (n *node) sign(stage string, request rpcRequest) (Signature, error) {
	if n.failed != nil {
		return Signature{}, n.failed
	}
	if err := n.syncChain(request.PrefixBase, request.Prefix); err != nil {
		return Signature{}, err
	}
	entry := request.Entry
	switch stage {
	case "vote":
		if request.Authorization != nil {
			return Signature{}, errors.New("unexpected authorization")
		}
		if err := n.validateVote(entry); err != nil {
			return Signature{}, err
		}
		if n.votes[entry.Sequence] == "" {
			if err := n.append(record{Kind: "vote", Entry: &entry}); err != nil {
				return Signature{}, err
			}
			n.votes[entry.Sequence] = hash(entry)
		}
	case "ready":
		cert := request.Authorization
		if cert == nil || hash(entry) != hash(cert.Entry) {
			return Signature{}, errors.New("missing handoff certificate")
		}
		if err := n.validateReady(*cert); err != nil {
			return Signature{}, err
		}
		if n.ready[entry.Sequence] == "" {
			if err := n.append(record{Kind: "ready", Certificate: cert}); err != nil {
				return Signature{}, err
			}
			n.ready[entry.Sequence] = hash(entry)
		}
	case "apply":
		if request.Authorization != nil || n.state.Sequence == 0 ||
			hash(entry) != n.state.Head || !slices.Contains(n.state.Members, n.cfg.NodeID) {
			return Signature{}, errors.New("configuration not active on this member")
		}
	default:
		return Signature{}, errors.New("unsupported management stage")
	}
	return Signature{NodeID: n.cfg.NodeID, Value: ed25519.Sign(n.cfg.PrivateKey, signingBody(entry, stage))}, nil
}

func (n *node) router() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/probe", n.handleProbe)
	mux.HandleFunc("GET /v1/snapshot", func(w http.ResponseWriter, r *http.Request) {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.failed != nil {
			http.Error(w, n.failed.Error(), http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, n.state.Snapshot)
	})
	mux.HandleFunc("GET /v1/chain", func(w http.ResponseWriter, r *http.Request) {
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.failed != nil {
			http.Error(w, n.failed.Error(), http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, n.chain)
	})
	for _, stage := range []string{"vote", "ready", "apply"} {
		mux.HandleFunc("POST /v1/"+stage, func(w http.ResponseWriter, r *http.Request) {
			var input rpcRequest
			reader := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRPCBytes))
			reader.DisallowUnknownFields()
			if err := reader.Decode(&input); err != nil {
				http.Error(w, "invalid management request", http.StatusBadRequest)
				return
			}
			if err := reader.Decode(new(any)); err != io.EOF {
				http.Error(w, "unexpected trailing request data", http.StatusBadRequest)
				return
			}
			if n.testBehavior(w, r, stage, input.Entry.Operation.ResearchRound) {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			signature, err := n.sign(stage, input)
			if err != nil {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			writeJSON(w, signature)
		})
	}
	return mux
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

// Serve runs a management candidate with its own journal and signing identity.
func Serve(ctx context.Context, listener net.Listener, config NodeConfig) error {
	defer listener.Close()
	n, err := openNode(config)
	if err != nil {
		return err
	}
	defer n.log.Close()
	if ctx.Err() != nil {
		return nil
	}
	if config.OnReady != nil {
		if err := config.OnReady(listener.Addr()); err != nil {
			return err
		}
	}
	writeTimeout := 5 * time.Second
	if config.Genesis.Research {
		writeTimeout = 12 * time.Second
	}
	server := &http.Server{
		Handler: n.router(), ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: writeTimeout, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 16 << 10,
	}
	watcher := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		select {
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = server.Shutdown(shutdown)
			_ = listener.Close()
		case <-watcher:
		}
	}()
	err = server.Serve(listener)
	close(watcher)
	<-stopped
	n.mu.Lock()
	n.failed = errors.New("management candidate stopped")
	n.mu.Unlock()
	if errors.Is(err, http.ErrServerClosed) || ctx.Err() != nil {
		return nil
	}
	return err
}
