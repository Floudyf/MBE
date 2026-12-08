package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"metaverse-chainlab/executor/v5"
	"metaverse-chainlab/executor/v6/management"
)

func TestManagedSceneRestoresCertifiedHeadAndAdmissions(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	genesis := management.Genesis{Domain: "scene-test", Candidates: make(map[string][]byte)}
	keys := make(map[string]ed25519.PrivateKey)
	addresses := make(map[string]string)
	for i := range 4 {
		id := fmt.Sprintf("m%d", i)
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		genesis.Candidates[id], keys[id] = pub, key
		genesis.Members = append(genesis.Members, id)
	}
	for _, id := range genesis.Members {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = listener.Close() })
		addresses[id] = listener.Addr().String()
		config := management.NodeConfig{Genesis: genesis, NodeID: id, PrivateKey: keys[id], DataDir: t.TempDir()}
		go func() { _ = management.Serve(ctx, listener, config) }()
	}
	authority, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	identity, identityKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	project := t.TempDir()
	genesisPath := filepath.Join(project, "genesis.json")
	if err := v5.SaveJSON(genesisPath, genesis); err != nil {
		t.Fatal(err)
	}
	business := v5.NodePlan{NodeID: "n0", DataDir: project}
	open := func() (string, context.CancelFunc) {
		t.Helper()
		sceneCtx, closeScene := context.WithCancel(ctx)
		t.Cleanup(closeScene)
		if err := prepareManagementConsumer(sceneCtx, genesisPath, business); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(project, v5.ManagementSceneReadyFile))
		if err != nil {
			t.Fatal(err)
		}
		return "http://" + string(raw), closeScene
	}
	address, closeScene := open()
	httpClient := &http.Client{Timeout: 3 * time.Second}
	defer httpClient.CloseIdleConnections()
	post := func(route string, input, output any, status int) {
		t.Helper()
		data, err := json.Marshal(input)
		if err != nil {
			t.Fatal(err)
		}
		r, err := httpClient.Post(address+route, "application/json", bytes.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		defer r.Body.Close()
		if r.StatusCode != status {
			t.Fatalf("%s returned %d, want %d", route, r.StatusCode, status)
		}
		if output != nil {
			if err := json.NewDecoder(r.Body).Decode(output); err != nil {
				t.Fatal(err)
			}
		}
	}
	client := management.NewClient(genesis, addresses)
	defer client.Close()
	publish := func(generation int, policy string) management.Receipt {
		t.Helper()
		data, err := json.Marshal(v5.ManagementApplicationConfig{
			Generation: generation, AccessPolicy: policy, InviteAuthority: authority,
		})
		if err != nil {
			t.Fatal(err)
		}
		receipt, err := client.Publish(ctx, fmt.Sprintf("publish-%d", generation), v5.ManagementApplicationKey, string(data))
		if err != nil {
			t.Fatal(err)
		}
		return receipt
	}
	first := publish(1, "public")
	evidence := client.Evidence()
	var consumed v5.ManagementConsumption
	post("/configuration", evidence, &consumed, http.StatusOK)
	request := v5.SceneEntry{Domain: genesis.Domain, Head: first.EntryDigest, Nonce: "nonce-1", Identity: identity}
	request.Signature = ed25519.Sign(identityKey, request.SigningBytes(false))
	var decision v5.SceneDecision
	post("/entry", request, &decision, http.StatusOK)
	if !decision.Allowed {
		t.Fatalf("public admission denied: %+v", decision)
	}
	closeScene()
	address, _ = open()
	post("/entry", request, &decision, http.StatusOK)
	if decision.Allowed || decision.Reason != "replayed_entry" {
		t.Fatalf("restart lost nonce: %+v", decision)
	}
	second := publish(2, "invite_only")
	post("/configuration", client.Evidence(), &consumed, http.StatusOK)
	if consumed.Head != second.EntryDigest || consumed.Generation != 2 {
		t.Fatalf("restart failed to advance configuration: %+v", consumed)
	}
	post("/configuration", evidence, nil, http.StatusConflict)
	post("/entry", request, &decision, http.StatusOK)
	if decision.Allowed || decision.Reason != "stale_configuration" {
		t.Fatalf("restored node accepted an old head: %+v", decision)
	}
}
