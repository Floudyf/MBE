// Package management implements the permissioned V6 management control plane.
//
// A request is certified at one global sequence. Voting members independently
// validate the certified predecessor, operation, membership and state digest
// before recording one proposal in their durable journal. A quorum is strictly
// greater than two thirds of the active committee.
//
// Rotation uses an old-committee certificate at the final slot of the epoch.
// Incoming members verify and replay the predecessor log and durably record the
// authorized handoff before signing readiness. The full transition requires a
// separate incoming quorum. Operations at the following sequence use the new
// committee. The same global vote rule fences competing operations at the
// handoff slot, including when the two committees are disjoint.
//
// Verification assumes a pinned genesis, fewer than one third Byzantine
// members per active committee, and unique keys held by durable nodes whose
// journals cannot be rolled back. A loopback client relays the requests and
// evidence. It holds no candidate signing keys. Liveness requires an available
// quorum at each stage, a cooperating proposer, and recovery by retrying the
// same outstanding request. Competing proposals can stall the sequence.
package management
