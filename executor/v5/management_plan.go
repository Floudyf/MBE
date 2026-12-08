package v5

import (
	"encoding/json"
	"fmt"
	"regexp"

	"metaverse-chainlab/executor/v6/management"
)

type ManagementPlan struct {
	CandidateCount        int                      `json:"candidate_count"`
	CommitteeSize         int                      `json:"committee_size"`
	ReplaceCount          int                      `json:"replace_count"`
	Operations            int                      `json:"operations"`
	MemberSelectionPolicy string                   `json:"member_selection_policy,omitempty"`
	Events                []ManagementEvent        `json:"events"`
	Method                *management.PolicyMethod `json:"method,omitempty"`
	Research              *ManagementResearchPlan  `json:"research,omitempty"`
}

type ManagementResearchPlan struct {
	ArrivalIntervalMS int                        `json:"arrival_interval_ms"`
	QueueCapacity     int                        `json:"queue_capacity"`
	DrainTimeoutMS    int                        `json:"drain_timeout_ms"`
	RequestTimeoutMS  int                        `json:"request_timeout_ms"`
	Faults            []management.ResearchFault `json:"faults"`
}

func (p ManagementResearchPlan) validate(nodes, operations int) error {
	if p.ArrivalIntervalMS < 25 || p.ArrivalIntervalMS > 2000 || p.QueueCapacity < 1 || p.QueueCapacity > 100 ||
		p.DrainTimeoutMS < 100 || p.DrainTimeoutMS > 120000 || p.RequestTimeoutMS < 25 || p.RequestTimeoutMS > 10000 ||
		(operations-1)*p.ArrivalIntervalMS+p.DrainTimeoutMS > 120000 || len(p.Faults) > 32 {
		return fmt.Errorf("invalid management research arrival, queue, or time budget")
	}
	candidates := make(map[string]bool, nodes)
	for index := 0; index < nodes; index++ {
		candidates[fmt.Sprintf("m%02d", index)] = true
	}
	previous := map[string]int{}
	for _, fault := range p.Faults {
		if err := fault.Validate(); err != nil {
			return err
		}
		if !candidates[fault.NodeID] || fault.EndRound > operations || fault.StartRound <= previous[fault.NodeID] {
			return fmt.Errorf("overlapping, unordered, or out-of-range management research fault")
		}
		previous[fault.NodeID] = fault.EndRound
	}
	return nil
}

type ManagementEvent struct {
	ID        string            `json:"id"`
	Type      string            `json:"type"`
	Trigger   ManagementTrigger `json:"trigger"`
	TimeoutMS int               `json:"timeout_ms,omitempty"`
}

type ManagementTrigger struct {
	Kind   string `json:"kind"`
	Value  int    `json:"value"`
	Domain string `json:"domain,omitempty"`
}

var managementEventID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

type ManagementConsumption struct {
	NodeID           string `json:"node_id"`
	PID              int    `json:"pid"`
	Epoch            uint64 `json:"epoch"`
	Head             string `json:"head"`
	Generation       int    `json:"config_generation"`
	AccessPolicy     string `json:"access_policy"`
	VerifiedReceipts int    `json:"verified_receipts"`
	ConsumedAtMS     int64  `json:"consumed_at_ms"`
}

const ManagementApplicationKey = "application.scene_access_v1"

type ManagementApplicationConfig struct {
	Generation      int    `json:"generation"`
	AccessPolicy    string `json:"access_policy"`
	InviteAuthority []byte `json:"invite_authority,omitempty"`
}

func ParseManagementApplication(raw string) (ManagementApplicationConfig, error) {
	var config ManagementApplicationConfig
	if err := json.Unmarshal([]byte(raw), &config); err != nil {
		return config, err
	}
	if config.Generation < 1 || (config.AccessPolicy != "public" && config.AccessPolicy != "invite_only") {
		return config, fmt.Errorf("invalid managed scene access configuration")
	}
	return config, nil
}

func (p ManagementPlan) Validate(nodes []NodePlan) error {
	if !management.SupportedMemberSelectionPolicy(p.MemberSelectionPolicy) {
		return fmt.Errorf("unknown management member selection policy %q", p.MemberSelectionPolicy)
	}
	businessNodes := len(nodes)
	if p.CommitteeSize < 4 || p.CommitteeSize > 16 || (p.CommitteeSize-1)%3 != 0 ||
		p.CandidateCount < p.CommitteeSize || p.CandidateCount > 32 ||
		businessNodes < 1 || p.CandidateCount+businessNodes > 64 {
		return fmt.Errorf("invalid management candidate or committee capacity")
	}
	if p.ReplaceCount < 0 || p.ReplaceCount > p.CommitteeSize ||
		p.CandidateCount < p.CommitteeSize+p.ReplaceCount ||
		p.Operations < 1 || p.Operations > 100 {
		return fmt.Errorf("invalid management replacement or operation count")
	}
	if p.Research != nil {
		if err := p.Research.validate(p.CandidateCount, p.Operations); err != nil {
			return err
		}
	}
	if p.Method != nil {
		if p.Research == nil || p.ReplaceCount != 0 || p.MemberSelectionPolicy != "" || len(p.Events) != 0 {
			return fmt.Errorf("a management policy method requires research and cannot use fixed replacement or static events")
		}
		if err := management.ValidatePolicyMethod(*p.Method); err != nil {
			return err
		}
	}
	if (p.ReplaceCount > 0) != (len(p.Events) > 0) || len(p.Events) > 32 || (len(p.Events) > 0 && p.Operations < 2) {
		return fmt.Errorf("management replacement and scheduled rotations must be enabled together")
	}
	ids := make(map[string]bool, len(p.Events))
	domains := make(map[string]bool)
	for _, node := range nodes {
		domains[effectiveConsensusDomainID(node)] = true
	}
	minimumPublications := 1
	for index, event := range p.Events {
		trigger := event.Trigger
		if !managementEventID.MatchString(event.ID) || ids[event.ID] || event.Type != "management_rotation" ||
			trigger.Value < 1 || trigger.Value > (1<<53)-1 || event.TimeoutMS < 0 || event.TimeoutMS > 120000 ||
			(trigger.Kind != "business_height" && trigger.Domain != "") {
			return fmt.Errorf("invalid or duplicate management rotation %q", event.ID)
		}
		switch trigger.Kind {
		case "management_operations":
			minimumPublications = max(minimumPublications, trigger.Value)
		case "elapsed_ms":
			if trigger.Value > 120000 {
				return fmt.Errorf("management rotation %q time exceeds the scenario limit", event.ID)
			}
			timeout := event.TimeoutMS
			if timeout == 0 {
				timeout = 10000
			}
			if index == 0 && trigger.Value >= timeout {
				return fmt.Errorf("management rotation %q cannot fire before its first-event timeout", event.ID)
			}
		case "business_height":
			if !domains[trigger.Domain] {
				return fmt.Errorf("management rotation %q targets an unknown business consensus domain", event.ID)
			}
		case "management_epoch":
			if trigger.Value > index {
				return fmt.Errorf("management rotation %q depends on an unreachable epoch", event.ID)
			}
		default:
			return fmt.Errorf("unsupported management trigger %q", trigger.Kind)
		}
		minimumPublications++
		ids[event.ID] = true
	}
	if minimumPublications > p.Operations {
		return fmt.Errorf("every handoff must leave at least one publication")
	}
	return nil
}
