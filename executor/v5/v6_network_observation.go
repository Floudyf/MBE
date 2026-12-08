package v5

import (
	"path/filepath"
	"time"

	"metaverse-chainlab/executor/realism/p2p"
)

func (r *NodeRuntime) writeApplicationTrafficObservation() {
	traffic, available := r.transport.Log.ApplicationTraffic()
	if !available {
		return
	}
	observation := struct {
		Source     string `json:"source"`
		ObservedMS int64  `json:"observed_at_ms"`
		p2p.ApplicationTraffic
	}{"business_p2p_successful_application_envelopes", time.Now().UnixMilli(), traffic}
	// Telemetry shares the status cadence but must not affect runtime completion.
	_ = SaveJSON(filepath.Join(r.node.DataDir, "v6_network_status.json"), observation)
}
