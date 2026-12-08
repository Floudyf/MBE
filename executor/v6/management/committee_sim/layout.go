// Package committeesim defines input and output shared by offline shard models.
package committeesim

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
)

type Member struct {
	ID          int `json:"id"`
	JoinedEpoch int `json:"joined_epoch"`
}

// Layout contains active members only. The index is the fixed shard ID.
type Layout [][]Member

type Churn struct {
	Join  []int `json:"join"`
	Leave []int `json:"leave"`
}

type Move struct {
	ID   int `json:"id"`
	From int `json:"from"`
	To   int `json:"to"`
}

func Placements(layout Layout, epoch int) (map[int]int, error) {
	if len(layout) < 2 || len(layout)%2 != 0 {
		return nil, fmt.Errorf("an even number of shards >= 2 is required")
	}
	live := make(map[int]int)
	for shard, members := range layout {
		for _, node := range members {
			if node.ID <= 0 || node.JoinedEpoch < 0 || node.JoinedEpoch >= epoch {
				return nil, fmt.Errorf("bad prior identity or tenure: %+v", node)
			}
			if _, exists := live[node.ID]; exists {
				return nil, fmt.Errorf("duplicate member %d", node.ID)
			}
			live[node.ID] = shard
		}
	}
	return live, nil
}

// Stream isolates input generation, layout, risk scoring, and decisions.
func Stream(seed int64, domain string) *rand.Rand {
	var prefix [8]byte
	binary.BigEndian.PutUint64(prefix[:], uint64(seed))
	key := sha256.Sum256(append(prefix[:], domain...))
	return rand.New(rand.NewChaCha8(key))
}

func Digest(value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%x", sha256.Sum256(data)), nil
}
