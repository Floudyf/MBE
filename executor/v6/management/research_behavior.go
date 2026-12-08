package management

import (
	"crypto/ed25519"
	"fmt"
	"net/http"
	"time"
)

type ResearchFault struct {
	NodeID     string `json:"node_id"`
	StartRound int    `json:"start_round"`
	EndRound   int    `json:"end_round"`
	Behavior   string `json:"behavior"`
	DelayMS    int    `json:"delay_ms,omitempty"`
	Every      int    `json:"every"`
}

func (f ResearchFault) Validate() error {
	if !validID(f.NodeID) || f.StartRound < 1 || f.EndRound < f.StartRound || f.EndRound > maxPolicyRounds ||
		f.Every < 1 || f.Every > maxPolicyRounds {
		return fmt.Errorf("invalid management research fault timing or candidate")
	}
	switch f.Behavior {
	case "withhold", "invalid_signature":
		if f.DelayMS != 0 {
			return fmt.Errorf("only a slow research candidate accepts a delay")
		}
	case "slow":
		if f.DelayMS < 1 || f.DelayMS > 10000 {
			return fmt.Errorf("invalid slow management candidate delay")
		}
	default:
		return fmt.Errorf("unknown management research behavior %q", f.Behavior)
	}
	return nil
}

func (f ResearchFault) Active(round int) bool {
	return round >= f.StartRound && round <= f.EndRound && f.Every > 0 && (round-f.StartRound)%f.Every == 0
}

// Research behavior belongs to the candidate process only. The verifier,
// recovery, and selector consume the resulting responses, not this config.
func (n *node) testBehavior(w http.ResponseWriter, r *http.Request, stage string, round int) bool {
	if round == 0 || (stage != "vote" && stage != "ready") {
		return false
	}
	for _, fault := range n.cfg.ResearchFaults {
		if !fault.Active(round) {
			continue
		}
		switch fault.Behavior {
		case "withhold":
			<-r.Context().Done()
			return true
		case "invalid_signature":
			writeJSON(w, Signature{NodeID: n.cfg.NodeID, Value: make([]byte, ed25519.SignatureSize)})
			return true
		case "slow":
			timer := time.NewTimer(time.Duration(fault.DelayMS) * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
				return false
			case <-r.Context().Done():
				return true
			}
		}
	}
	return false
}
