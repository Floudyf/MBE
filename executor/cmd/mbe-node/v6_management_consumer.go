package main

import (
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"metaverse-chainlab/executor/v5"
	"metaverse-chainlab/executor/v6/management"
)

type sceneState struct {
	GenesisHead string                         `json:"genesis_head"`
	Consumption v5.ManagementConsumption       `json:"consumption"`
	Sequence    uint64                         `json:"sequence"`
	Config      v5.ManagementApplicationConfig `json:"configuration"`
	Admissions  map[string]v5.SceneDecision    `json:"admissions"`
}

type managedScene struct {
	mu      sync.Mutex
	genesis management.Genesis
	nodeID  string
	path    string
	state   sceneState
}

func prepareManagementConsumer(ctx context.Context, genesisPath string, node v5.NodePlan) error {
	var genesis management.Genesis
	if err := readManagementJSON(genesisPath, &genesis); err != nil {
		return fmt.Errorf("pin management genesis: %w", err)
	}
	expected, err := management.Verify(genesis, nil)
	if err != nil {
		return err
	}
	scene := &managedScene{
		genesis: genesis, nodeID: node.NodeID,
		path: filepath.Join(node.DataDir, v5.ManagementSceneStateFile),
		state: sceneState{
			GenesisHead: expected.Head,
			Consumption: v5.ManagementConsumption{Head: expected.Head},
			Admissions:  map[string]v5.SceneDecision{},
		},
	}
	if err := readManagementJSON(scene.path, &scene.state); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("restore managed scene: %w", err)
	}
	if scene.state.GenesisHead != expected.Head || scene.state.Admissions == nil ||
		(scene.state.Sequence == 0 && scene.state.Consumption.Head != expected.Head) ||
		(scene.state.Sequence > 0 && (scene.state.Consumption.NodeID != node.NodeID || scene.state.Config.Generation < 1)) {
		return fmt.Errorf("invalid persisted scene state")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(node.DataDir, v5.ManagementSceneReadyFile), []byte(listener.Addr().String()), 0o600); err != nil {
		listener.Close()
		return err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /configuration", scene.applyConfiguration)
	mux.HandleFunc("POST /entry", scene.enter)
	server := &http.Server{Handler: mux, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		_ = server.Close()
	}()
	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			fmt.Fprintln(os.Stderr, "managed scene:", err)
		}
	}()
	return nil
}

func (s *managedScene) applyConfiguration(w http.ResponseWriter, r *http.Request) {
	var evidence management.Evidence
	if !decodeSceneBody(w, r, 8<<20, &evidence) {
		return
	}
	report, err := management.VerifyEvidence(s.genesis, evidence)
	if err != nil || !report.Complete || report.Snapshot.Sequence == 0 {
		http.Error(w, "invalid configuration certificate", http.StatusUnprocessableEntity)
		return
	}
	config, err := v5.ParseManagementApplication(report.Snapshot.Configuration[v5.ManagementApplicationKey])
	if err != nil || len(config.InviteAuthority) != ed25519.PublicKeySize {
		http.Error(w, "invalid scene configuration", http.StatusUnprocessableEntity)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	sequence := report.Snapshot.Sequence
	if sequence == s.state.Sequence && report.Snapshot.Head == s.state.Consumption.Head {
		writeSceneResponse(w, s.state.Consumption)
		return
	}
	if sequence != s.state.Sequence+1 || evidence.Certificates[sequence-1].Entry.Previous != s.state.Consumption.Head {
		http.Error(w, "configuration is stale or does not extend the applied head", http.StatusConflict)
		return
	}
	operation := evidence.Certificates[sequence-1].Entry.Operation
	if (operation.Kind == management.PublishOperation && config.Generation != s.state.Config.Generation+1) ||
		(operation.Kind != management.PublishOperation && config.Generation != s.state.Config.Generation) {
		http.Error(w, "configuration generation is not sequential", http.StatusConflict)
		return
	}
	next := s.state
	next.Sequence, next.Config = sequence, config
	next.Consumption = v5.ManagementConsumption{
		NodeID: s.nodeID, PID: os.Getpid(), Epoch: report.Snapshot.Epoch,
		Head: report.Snapshot.Head, Generation: config.Generation, AccessPolicy: config.AccessPolicy,
		VerifiedReceipts: report.VerifiedReceipts, ConsumedAtMS: time.Now().UnixMilli(),
	}
	if err := s.save(next); err != nil {
		http.Error(w, "configuration could not be persisted", http.StatusInternalServerError)
		return
	}
	writeSceneResponse(w, s.state.Consumption)
}

func (s *managedScene) enter(w http.ResponseWriter, r *http.Request) {
	var req v5.SceneEntry
	if !decodeSceneBody(w, r, 4096, &req) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	decision := v5.SceneDecision{Head: s.state.Consumption.Head, Generation: s.state.Config.Generation}
	switch {
	case req.Domain != s.genesis.Domain || len(req.Nonce) < 1 || len(req.Nonce) > 128 || !req.VerifyIdentity():
		decision.Reason = "invalid_identity"
	case s.state.Sequence == 0 || req.Head != s.state.Consumption.Head:
		decision.Reason = "stale_configuration"
	default:
		key := hex.EncodeToString(req.Identity) + ":" + req.Nonce
		_, replay := s.state.Admissions[key]
		switch {
		case replay:
			decision.Reason = "replayed_entry"
		case s.state.Config.AccessPolicy == "invite_only" &&
			!ed25519.Verify(s.state.Config.InviteAuthority, req.SigningBytes(true), req.Invite):
			decision.Reason = "invitation_required"
		default:
			decision.Allowed, decision.Reason = true, "admitted"
			s.state.Admissions[key] = decision
			if err := s.save(s.state); err != nil {
				delete(s.state.Admissions, key)
				http.Error(w, "admission could not be persisted", http.StatusInternalServerError)
				return
			}
		}
	}
	writeSceneResponse(w, decision)
}

func (s *managedScene) save(next sceneState) error {
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".scene-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	err = json.NewEncoder(tmp).Encode(next)
	if err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err := os.Rename(tmp.Name(), s.path); err != nil {
		return err
	}
	s.state = next
	return nil
}

func decodeSceneBody(w http.ResponseWriter, r *http.Request, maxBytes int64, value any) bool {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBytes))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid scene request", http.StatusBadRequest)
		return false
	}
	return true
}

func writeSceneResponse(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

func readManagementJSON(path string, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	return json.NewDecoder(io.LimitReader(file, 8<<20)).Decode(value)
}
