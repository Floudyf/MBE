package main

import (
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"metaverse-chainlab/executor/v5"
	"metaverse-chainlab/executor/v6/management"
)

type managementResearchSummary struct {
	Offered         int    `json:"offered"`
	Admitted        int    `json:"admitted"`
	Started         int    `json:"started"`
	Certified       int    `json:"certified"`
	Applied         int    `json:"applied"`
	Failed          int    `json:"failed"`
	TimedOut        int    `json:"timed_out"`
	Unfinished      int    `json:"unfinished"`
	NotOffered      int    `json:"not_offered"`
	Rotations       int    `json:"rotations"`
	StopReason      string `json:"stop_reason,omitempty"`
	ServiceComplete bool   `json:"service_complete"`
	IntegrityPassed bool   `json:"certificate_integrity_passed"`
}

type researchJournal struct {
	streams map[string]*os.File
	mu      sync.Mutex
	counts  map[string]int
	failure error
}

func openResearchJournal(directory string) (*researchJournal, error) {
	j := &researchJournal{streams: map[string]*os.File{}, counts: map[string]int{}}
	for _, name := range []string{"management_requests", "fault_truth", "round_observations", "membership_timeline", "policy_decisions", "rotation_phases"} {
		f, err := os.OpenFile(filepath.Join(directory, name+".jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, errors.Join(err, j.close())
		}
		j.streams[name] = f
	}
	return j, nil
}

func (j *researchJournal) write(name string, value any) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.writeLocked(name, value)
}

func (j *researchJournal) writeLocked(name string, value any) {
	if j.failure == nil {
		j.failure = json.NewEncoder(j.streams[name]).Encode(value)
	}
}

func (j *researchJournal) close() error {
	err := j.failure
	for _, stream := range j.streams {
		err = errors.Join(err, stream.Sync(), stream.Close())
	}
	return err
}

type researchOffer struct {
	id      string
	round   int
	planned time.Time
}

type researchRequestEvent struct {
	RequestID    string   `json:"request_id"`
	OfferedRound int      `json:"offered_round"`
	Status       string   `json:"status"`
	TimestampNS  int64    `json:"timestamp_unix_nano"`
	PlannedAtNS  int64    `json:"planned_at_unix_nano"`
	Detail       string   `json:"detail,omitempty"`
	Epoch        uint64   `json:"epoch"`
	Members      []string `json:"members,omitempty"`
}

func (j *researchJournal) request(offer researchOffer, status, detail string, at time.Time, snapshot management.Snapshot) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.requestLocked(offer, status, detail, at, snapshot)
}

func (j *researchJournal) requestLocked(offer researchOffer, status, detail string, at time.Time, snapshot management.Snapshot) {
	j.writeLocked("management_requests", researchRequestEvent{
		RequestID: offer.id, OfferedRound: offer.round, Status: status, TimestampNS: at.UnixNano(),
		PlannedAtNS: offer.planned.UnixNano(), Detail: detail, Epoch: snapshot.Epoch, Members: snapshot.Members,
	})
	j.counts[status]++
}

func offerResearchRequests(ctx context.Context, started time.Time, operations, intervalMS int, queue chan<- researchOffer, journal *researchJournal) {
	defer close(queue)
	for round := 1; round <= operations; round++ {
		planned := started.Add(time.Duration((round-1)*intervalMS) * time.Millisecond)
		timer := time.NewTimer(time.Until(planned))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		offer := researchOffer{id: fmt.Sprintf("publish-%d", round), round: round, planned: planned}
		journal.mu.Lock()
		now := time.Now()
		journal.requestLocked(offer, "offered", "", now, management.Snapshot{})
		select {
		case queue <- offer:
			journal.requestLocked(offer, "admitted", "", now, management.Snapshot{})
		default:
			journal.requestLocked(offer, "unfinished", "queue_full", now, management.Snapshot{})
		}
		journal.mu.Unlock()
	}
}

type researchExecution struct {
	run                  *managementRun
	client               *management.Client
	scene                *sceneProber
	observer             *availabilityObserver
	journal              *researchJournal
	log                  *os.File
	started              time.Time
	eventSince           time.Time
	nextEvent            int
	lastHandoffPublished int
	published            int
	activeRotations      int
	lastOffer            int
	stopReason           string
	observations         []management.PolicyObservation
}

func (r *managementRun) executeResearch(started time.Time, log *os.File) (result error) {
	config := r.plan.Research
	end := started.Add(time.Duration((r.plan.Operations-1)*config.ArrivalIntervalMS+config.DrainTimeoutMS) * time.Millisecond)
	ctx, cancel := context.WithDeadline(r.ctx, end)
	defer cancel()
	journal, err := openResearchJournal(r.directory)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, journal.close()) }()
	if err := v5.SaveJSON(filepath.Join(r.directory, "research_config.json"), map[string]any{
		"method": r.plan.Method, "research": config, "operations": r.plan.Operations,
		"candidate_count": r.plan.CandidateCount, "committee_size": r.plan.CommitteeSize, "seed": r.seed,
		"observation_started_at_unix_nano": started.UnixNano(), "observation_ends_at_unix_nano": end.UnixNano(),
		"seeded_selection_scope": "management_policy_v1", "request_timeout_scope": "each_management_rpc_stage",
	}); err != nil {
		return err
	}
	for _, fault := range config.Faults {
		journal.write("fault_truth", struct {
			management.ResearchFault
			Malicious bool `json:"malicious"`
		}{fault, fault.Behavior != "slow"})
	}
	client := management.NewResearchClient(r.genesis, r.addresses, time.Duration(config.RequestTimeoutMS)*time.Millisecond)
	defer client.Close()
	evidencePath := filepath.Join(r.directory, "evidence.json")
	defer func() {
		if result != nil {
			_ = v5.SaveJSON(evidencePath, client.Evidence())
		}
	}()
	scene, err := r.newSceneProber()
	if err != nil {
		return err
	}
	defer scene.http.CloseIdleConnections()
	defer func() {
		result = errors.Join(result, v5.SaveJSON(filepath.Join(r.directory, "scene_probes.json"), scene.report))
		r.sceneSummary = scene.summary()
	}()
	observer, err := r.observeAvailability(client)
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, observer.close()) }()
	work := researchExecution{
		run: r, client: client, scene: scene, observer: observer, journal: journal, log: log,
		started: started, eventSince: started,
	}
	work.membership("initial")
	queue := make(chan researchOffer, config.QueueCapacity)
	go offerResearchRequests(ctx, started, r.plan.Operations, config.ArrivalIntervalMS, queue, journal)
	work.processQueue(ctx, queue)
	if err := v5.SaveJSON(evidencePath, client.Evidence()); err != nil {
		return err
	}
	verification, err := r.verifyManagementEvidence(evidencePath)
	if err != nil {
		return err
	}
	count := journal.counts
	r.researchSummary = &managementResearchSummary{
		Offered: count["offered"], Admitted: count["admitted"], Started: count["started"],
		Certified: count["certified"], Applied: count["applied"], Failed: count["failed"],
		TimedOut: count["timed_out"], Unfinished: count["unfinished"],
		NotOffered: r.plan.Operations - count["offered"], Rotations: work.activeRotations,
		StopReason: work.stopReason, IntegrityPassed: true,
		ServiceComplete: count["applied"] == r.plan.Operations && work.stopReason == "" && verification.Complete,
	}
	if count["offered"] != count["applied"]+count["failed"]+count["timed_out"]+count["unfinished"] ||
		int(verification.Snapshot.Epoch) != work.activeRotations {
		return errors.New("management research accounting disagrees with observed requests or certified membership")
	}
	return v5.SaveJSON(filepath.Join(r.directory, "research_summary.json"), r.researchSummary)
}

func (w *researchExecution) processQueue(ctx context.Context, queue <-chan researchOffer) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		w.checkStaticRotation(ctx)
		select {
		case <-ticker.C:
		case offer, open := <-queue:
			if !open {
				if w.stopReason == "" && w.nextEvent < len(w.run.plan.Events) {
					w.stopReason = "scheduled_rotation_unreached"
				}
				return
			}
			if ctx.Err() != nil || w.stopReason != "" {
				w.journal.request(offer, "unfinished", "no_further_proposal", time.Now(), w.client.ResearchSnapshot())
				continue
			}
			w.publish(ctx, offer)
		}
	}
}

func (w *researchExecution) membership(source string) {
	snapshot := w.client.ResearchSnapshot()
	w.journal.write("membership_timeline", struct {
		TimeNS  int64    `json:"timestamp_unix_nano"`
		Epoch   uint64   `json:"epoch"`
		Head    string   `json:"head"`
		Members []string `json:"members"`
		Source  string   `json:"source"`
	}{time.Now().UnixNano(), snapshot.Epoch, snapshot.Head, snapshot.Members, source})
}

func (w *researchExecution) publish(ctx context.Context, offer researchOffer) {
	w.lastOffer = offer.round
	previous := w.client.ResearchSnapshot()
	w.journal.request(offer, "started", "", time.Now(), previous)
	operation := w.published + 1
	policy := "public"
	if operation%2 == 0 {
		policy = "invite_only"
	}
	application, _ := json.Marshal(v5.ManagementApplicationConfig{
		Generation: operation, AccessPolicy: policy, InviteAuthority: w.scene.authority.Public().(ed25519.PublicKey),
	})
	receipt, err := w.client.PublishResearch(ctx, offer.id, v5.ManagementApplicationKey, string(application), offer.round)
	observation, exchanges := w.client.ObservePublication(len(w.observations)+1, offer.round, offer.id)
	w.observations = append(w.observations, observation)
	snapshot := w.client.ResearchSnapshot()
	w.journal.write("round_observations", struct {
		TimeNS int64 `json:"timestamp_unix_nano"`
		management.PolicyObservation
		Exchanges []management.ResearchExchange `json:"exchanges"`
	}{time.Now().UnixNano(), observation, exchanges})
	if observation.Outcome == management.OutcomeCertified {
		w.published++
		certifiedAt := time.Now()
		if receipt.AuthorizedAtUnixNano > 0 {
			certifiedAt = time.Unix(0, receipt.AuthorizedAtUnixNano)
		}
		w.journal.request(offer, "certified", "", certifiedAt, snapshot)
		w.observer.update(w.client)
	}
	if err == nil {
		err = w.scene.applyWithin(ctx, w.client.Evidence(), receipt, true)
	}
	if err != nil {
		status := "failed"
		w.stopReason = "publication_or_application_stalled"
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			status = "timed_out"
		}
		w.journal.request(offer, status, err.Error(), time.Now(), snapshot)
	} else {
		w.journal.request(offer, "applied", "", time.Now(), snapshot)
	}
	w.checkPolicyRotation(ctx)
}

func (w *researchExecution) checkPolicyRotation(ctx context.Context) {
	if w.run.plan.Method == nil {
		return
	}
	before := time.Now()
	decision, proof, due, err := w.client.CurrentPolicyDecision(w.observations, w.run.policyObserver)
	if err != nil {
		w.stopReason = "invalid_policy_evidence"
		w.journal.write("rotation_phases", map[string]any{"status": "policy_error", "reason": err.Error(), "timestamp_unix_nano": time.Now().UnixNano()})
		return
	}
	if !due {
		return
	}
	now := time.Now()
	w.journal.write("policy_decisions", struct {
		TimeNS    int64 `json:"timestamp_unix_nano"`
		ComputeNS int64 `json:"compute_duration_ns"`
		management.PolicyDecision
	}{now.UnixNano(), now.Sub(before).Nanoseconds(), decision})
	if decision.Status != management.PolicyRotate {
		return
	}
	event := v5.ManagementEvent{
		ID: fmt.Sprintf("policy-%d", decision.Round), Type: "management_rotation",
		Trigger: v5.ManagementTrigger{Kind: "management_operations", Value: decision.Round},
	}
	if w.stopReason != "" || ctx.Err() != nil {
		w.rotationRecord(event, "blocked", w.stopReason, nil, management.Receipt{})
		return
	}
	w.rotate(ctx, event, func(rotationCtx context.Context) (management.Receipt, error) {
		return w.client.RotateTo(rotationCtx, "rotation-"+event.ID, proof)
	})
}

func (w *researchExecution) checkStaticRotation(ctx context.Context) {
	if w.stopReason != "" || ctx.Err() != nil || w.nextEvent >= len(w.run.plan.Events) {
		return
	}
	event := w.run.plan.Events[w.nextEvent]
	timeout := event.TimeoutMS
	if timeout == 0 {
		timeout = 10000
	}
	now := time.Now()
	deadline := w.eventSince.Add(time.Duration(timeout) * time.Millisecond)
	if !now.Before(deadline) {
		w.stopReason = "rotation_trigger_timeout"
		w.rotationRecord(event, "timed_out", w.stopReason, nil, management.Receipt{})
		return
	}
	if w.published <= w.lastHandoffPublished ||
		!managementTriggerReached(event.Trigger, now.Sub(w.started), w.published, w.nextEvent, w.run.businessHeight) {
		return
	}
	rotationCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	w.rotate(rotationCtx, event, func(operationCtx context.Context) (management.Receipt, error) {
		return w.client.RotateResearchWithPolicy(operationCtx, "rotation-"+event.ID, w.run.plan.ReplaceCount,
			w.run.seed+int64(w.nextEvent), w.run.plan.MemberSelectionPolicy, w.lastOffer)
	})
	w.nextEvent++
	w.lastHandoffPublished = w.published
	w.eventSince = time.Now()
}

func (w *researchExecution) rotate(ctx context.Context, event v5.ManagementEvent, rotate func(context.Context) (management.Receipt, error)) {
	w.rotationRecord(event, "triggered", "", nil, management.Receipt{})
	before := w.client.ResearchSnapshot()
	receipt, err := rotate(ctx)
	exchanges := w.client.LastResearchExchanges()
	after := w.client.ResearchSnapshot()
	if after.Epoch > before.Epoch {
		w.activeRotations++
		w.membership("certified_rotation")
		w.observer.update(w.client)
	}
	if err == nil {
		err = w.scene.applyWithin(ctx, w.client.Evidence(), receipt, false)
	}
	if err != nil {
		w.stopReason = "rotation_or_application_stalled"
		w.rotationRecord(event, "failed", err.Error(), exchanges, receipt)
		return
	}
	w.rotationRecord(event, "completed", "", exchanges, receipt)
}

func (w *researchExecution) rotationRecord(event v5.ManagementEvent, status, reason string, exchanges []management.ResearchExchange, receipt management.Receipt) {
	w.journal.write("rotation_phases", map[string]any{
		"event_id": event.ID, "status": status, "reason": reason, "exchanges": exchanges,
		"timestamp_unix_nano": time.Now().UnixNano(), "epoch": w.client.ResearchSnapshot().Epoch,
		"receipt": receipt,
	})
	var receipts []management.Receipt
	if receipt.Sequence > 0 {
		receipts = append(receipts, receipt)
	}
	if err := writeManagementEvent(w.log, event, status, reason, receipts...); err != nil {
		w.journal.mu.Lock()
		w.journal.failure = errors.Join(w.journal.failure, err)
		w.journal.mu.Unlock()
	}
}
