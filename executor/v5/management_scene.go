package v5

import (
	"crypto/ed25519"
	"encoding/json"
)

const ManagementSceneReadyFile = "management_scene.ready"
const ManagementSceneStateFile = "management_scene.json"

// SceneEntry binds a request to one application, certified head, identity,
// and nonce. An invitation is valid only for those same fields.
type SceneEntry struct {
	Domain    string `json:"domain"`
	Head      string `json:"head"`
	Nonce     string `json:"nonce"`
	Identity  []byte `json:"identity"`
	Signature []byte `json:"signature"`
	Invite    []byte `json:"invite,omitempty"`
}

func (r SceneEntry) SigningBytes(invitation bool) []byte {
	kind := "mbe_scene_entry_v1"
	if invitation {
		kind = "mbe_scene_invitation_v1"
	}
	raw, _ := json.Marshal([]any{kind, r.Domain, r.Head, r.Nonce, r.Identity})
	return raw
}

func (r SceneEntry) VerifyIdentity() bool {
	return len(r.Identity) == ed25519.PublicKeySize &&
		ed25519.Verify(r.Identity, r.SigningBytes(false), r.Signature)
}

type SceneDecision struct {
	Head       string `json:"head"`
	Generation int    `json:"config_generation"`
	Allowed    bool   `json:"allowed"`
	Reason     string `json:"reason"`
}
