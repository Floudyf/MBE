package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"metaverse-chainlab/executor/v5"
	"metaverse-chainlab/executor/v6/management"
)

type sceneProbeResult struct {
	Case     string           `json:"case"`
	Request  v5.SceneEntry    `json:"request"`
	Decision v5.SceneDecision `json:"decision"`
}

type sceneNodeResult struct {
	NodeID                 string                   `json:"node_id"`
	Configuration          v5.ManagementConsumption `json:"configuration"`
	InvalidCertificateHTTP int                      `json:"invalid_certificate_http,omitempty"`
	Probes                 []sceneProbeResult       `json:"probes"`
	Failure                string                   `json:"failure,omitempty"`
}

type sceneProbeBatch struct {
	Sequence  uint64            `json:"sequence"`
	Operation string            `json:"operation"`
	Nodes     []sceneNodeResult `json:"nodes"`
}

type sceneProber struct {
	run       *managementRun
	http      *http.Client
	authority ed25519.PrivateKey
	identity  ed25519.PrivateKey
	addresses []string
	previous  string
	report    []sceneProbeBatch
}

func (s *sceneProber) summary() map[string]any {
	reasons := make(map[string]int)
	cases := make(map[string]int)
	for _, batch := range s.report {
		for _, node := range batch.Nodes {
			if node.InvalidCertificateHTTP == http.StatusUnprocessableEntity {
				cases["invalid_certificate"]++
			}
			for _, probe := range node.Probes {
				cases[probe.Case]++
				if probe.Decision.Reason != "" {
					reasons[probe.Decision.Reason]++
				}
			}
		}
	}
	return map[string]any{
		"artifact": "management/scene_probes.json", "business_nodes": len(s.addresses),
		"configuration_steps": len(s.report), "observed_cases": cases, "decision_reasons": reasons,
	}
}

func (r *managementRun) newSceneProber() (*sceneProber, error) {
	_, authority, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	_, identity, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	prober := &sceneProber{
		run: r, authority: authority, identity: identity,
		http: &http.Client{
			Transport: &http.Transport{MaxIdleConns: len(r.business), IdleConnTimeout: 30 * time.Second},
			Timeout:   5 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
	deadline := time.Now().Add(5 * time.Second)
	for _, node := range r.business {
		for {
			raw, err := os.ReadFile(filepath.Join(node.DataDir, v5.ManagementSceneReadyFile))
			if err == nil && len(raw) > 0 {
				address := strings.TrimSpace(string(raw))
				host, _, err := net.SplitHostPort(address)
				if err != nil || host != "127.0.0.1" {
					return nil, fmt.Errorf("invalid managed scene address for %s", node.NodeID)
				}
				prober.addresses = append(prober.addresses, address)
				break
			}
			if time.Now().After(deadline) {
				return nil, fmt.Errorf("managed scene node %s did not become ready", node.NodeID)
			}
			select {
			case <-r.ctx.Done():
				return nil, r.ctx.Err()
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	return prober, nil
}

func (s *sceneProber) apply(evidence management.Evidence, receipt management.Receipt, published bool) error {
	return s.applyWithin(s.run.ctx, evidence, receipt, published)
}

func (s *sceneProber) applyWithin(ctx context.Context, evidence management.Evidence, receipt management.Receipt, published bool) error {
	batch := sceneProbeBatch{Sequence: receipt.Sequence, Operation: receipt.Kind, Nodes: make([]sceneNodeResult, len(s.addresses))}
	// Serialize once. All business processes independently verify the same bytes.
	evidence.Traffic = nil
	encoded, err := json.Marshal(evidence)
	if err != nil {
		return err
	}
	var forged []byte
	if receipt.Sequence == 1 {
		// Mutating a signed entry without updating its signatures must be rejected.
		evidence.Certificates[0].Entry.StateDigest = "tampered"
		forged, err = json.Marshal(evidence)
		if err != nil {
			return err
		}
	}
	var wg sync.WaitGroup
	for i, address := range s.addresses {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result := &batch.Nodes[i]
			result.NodeID = s.run.business[i].NodeID
			if err := s.applyAtNode(ctx, address, encoded, forged, receipt, published, result); err != nil {
				result.Failure = err.Error()
			}
		}()
	}
	wg.Wait()
	s.report = append(s.report, batch)
	for _, node := range batch.Nodes {
		if node.Failure != "" {
			return fmt.Errorf("managed scene %s at sequence %d: %s", node.NodeID, receipt.Sequence, node.Failure)
		}
		if node.Configuration.Head != batch.Nodes[0].Configuration.Head ||
			node.Configuration.Generation != batch.Nodes[0].Configuration.Generation ||
			node.Configuration.AccessPolicy != batch.Nodes[0].Configuration.AccessPolicy {
			return fmt.Errorf("managed scene nodes disagree at sequence %d", receipt.Sequence)
		}
	}
	s.previous = receipt.EntryDigest
	return v5.SaveJSON(filepath.Join(s.run.directory, "business_consumer.json"), batch.Nodes[0].Configuration)
}

func (s *sceneProber) applyAtNode(ctx context.Context, address string, encoded, forged []byte, receipt management.Receipt, published bool, result *sceneNodeResult) error {
	if forged != nil {
		status, err := s.call(ctx, address, "/configuration", forged, nil)
		result.InvalidCertificateHTTP = status
		if err != nil || status != http.StatusUnprocessableEntity {
			return fmt.Errorf("forged configuration returned HTTP %d: %v", status, err)
		}
	}
	status, err := s.call(ctx, address, "/configuration", encoded, &result.Configuration)
	if err != nil || status != http.StatusOK {
		return fmt.Errorf("configuration returned HTTP %d: %v", status, err)
	}
	configuration := result.Configuration
	if configuration.NodeID != result.NodeID || configuration.Head != receipt.EntryDigest ||
		configuration.Epoch != receipt.Epoch || uint64(configuration.VerifiedReceipts) != receipt.Sequence {
		return fmt.Errorf("node acknowledged a different configuration")
	}

	makeRequest := func(label, head string, invited bool) v5.SceneEntry {
		req := v5.SceneEntry{
			Domain: s.run.genesis.Domain, Head: head, Nonce: fmt.Sprintf("%d-%s", receipt.Sequence, label),
			Identity: s.identity.Public().(ed25519.PublicKey),
		}
		req.Signature = ed25519.Sign(s.identity, req.SigningBytes(false))
		if invited {
			req.Invite = ed25519.Sign(s.authority, req.SigningBytes(true))
		}
		return req
	}
	probe := func(label string, req v5.SceneEntry, expected string) error {
		body, err := json.Marshal(req)
		if err != nil {
			return err
		}
		record := sceneProbeResult{Case: label, Request: req}
		status, err := s.call(ctx, address, "/entry", body, &record.Decision)
		result.Probes = append(result.Probes, record)
		if err != nil || status != http.StatusOK {
			return fmt.Errorf("entry probe %s returned HTTP %d: %v", label, status, err)
		}
		decision := record.Decision
		if decision.Reason != expected || decision.Allowed != (expected == "admitted") ||
			decision.Head != configuration.Head || decision.Generation != configuration.Generation {
			return fmt.Errorf("entry probe %s expected %s, got %+v", label, expected, decision)
		}
		return nil
	}
	if s.previous != "" {
		if err := probe("stale_configuration", makeRequest("stale", s.previous, true), "stale_configuration"); err != nil {
			return err
		}
	}
	if !published {
		return nil
	}
	req := makeRequest("uninvited", configuration.Head, false)
	expected := "admitted"
	if configuration.AccessPolicy == "invite_only" {
		expected = "invitation_required"
	}
	if err := probe("uninvited_entry", req, expected); err != nil {
		return err
	}
	if expected != "admitted" {
		req = makeRequest("invited", configuration.Head, true)
		if err := probe("invited_entry", req, "admitted"); err != nil {
			return err
		}
	}
	if err := probe("replay", req, "replayed_entry"); err != nil {
		return err
	}
	if receipt.Sequence == 1 {
		invalid := makeRequest("forged", configuration.Head, false)
		invalid.Signature[0] ^= 1
		if err := probe("invalid_identity", invalid, "invalid_identity"); err != nil {
			return err
		}
	}
	return nil
}

func (s *sceneProber) call(ctx context.Context, address, path string, body []byte, output any) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+path, bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if output != nil && resp.StatusCode == http.StatusOK {
		err = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(output)
	} else {
		_, err = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	}
	return resp.StatusCode, err
}
