// G5-5A — master peer-set construction must include topology slot
// members observed by heartbeat even when they don't have a bound
// authority publication. Architect ratification 2026-04-27 (round
// 54): Option A (observation fallback in collectPeers / resolvePeers).
//
// These tests pin the contract on `resolvePeers` (the pure helper
// extracted from `collectPeers`) so they exercise the full policy
// without constructing a real Host.

package master

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// stubPub satisfies the peerLookup interface.
type stubPub struct {
	state map[[2]string]adapter.AssignmentInfo
}

func (s *stubPub) LastPublished(volumeID, replicaID string) (adapter.AssignmentInfo, bool) {
	info, ok := s.state[[2]string{volumeID, replicaID}]
	return info, ok
}

// stubObs satisfies the peerObservation interface.
type stubObs struct {
	state map[[2]string]authority.SlotFact
}

func (s *stubObs) SlotFactOnServer(serverID, volumeID, replicaID string) (authority.SlotFact, bool) {
	slot, ok := s.state[[2]string{volumeID, replicaID}]
	return slot, ok && serverID == "s-"+replicaID
}

func (s *stubObs) LastReportOnServer(serverID, volumeID, replicaID string) (authority.SlotFact, bool) {
	return s.SlotFactOnServer(serverID, volumeID, replicaID)
}

// placedR1R2 places each of two replicas on its own server.
var placedR1R2 = []lifecycle.PlacementSlotIntent{{ServerID: "s-r1", ReplicaID: "r1"}, {ServerID: "s-r2", ReplicaID: "r2"}}

// TestResolvePeers_R1Bound_R2ObservedOnly_R2InPeersWithHeartbeatAddr
// is the headline G5-5A pin per architect binding 2026-04-27:
//
//	"with r1 bound and r2 only heartbeat-observed as a supporting
//	 slot member, the assignment fact delivered to r1 includes r2 in
//	 peers with its heartbeat-reported DataAddr"
func TestResolvePeers_R1Bound_R2ObservedOnly_R2InPeersWithHeartbeatAddr(t *testing.T) {
	pub := &stubPub{state: map[[2]string]adapter.AssignmentInfo{
		{"v1", "r1"}: {VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "10.0.0.1:9220", CtrlAddr: "10.0.0.1:9210"},
	}}
	obs := &stubObs{state: map[[2]string]authority.SlotFact{
		{"v1", "r2"}: {VolumeID: "v1", ReplicaID: "r2", DataAddr: "10.0.0.2:9221", CtrlAddr: "10.0.0.2:9211"},
	}}

	peers := resolvePeers(placedR1R2, adapter.AssignmentInfo{ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}, "v1", pub, obs)

	if len(peers) != 1 {
		t.Fatalf("expected exactly 1 peer (r2); got %d: %+v", len(peers), peers)
	}
	got := peers[0]
	if got.ReplicaId != "r2" {
		t.Errorf("ReplicaId: got %q want r2", got.ReplicaId)
	}
	if got.DataAddr != "10.0.0.2:9221" {
		t.Errorf("DataAddr: got %q want 10.0.0.2:9221 (heartbeat-reported)", got.DataAddr)
	}
	if got.CtrlAddr != "10.0.0.2:9211" {
		t.Errorf("CtrlAddr: got %q want 10.0.0.2:9211", got.CtrlAddr)
	}
	// Per architect ratification round 54: observation-derived peers
	// inherit the SUBSCRIBING primary's (Epoch, EV) — not zero —
	// because the live-ship lineage carries primary's authority,
	// which is how the supporting replica validates incoming frames.
	// Stubbed subscriber in this test is r1@1/EV=1.
	if got.Epoch != 1 {
		t.Errorf("Epoch: got %d want 1 (subscribing primary's epoch)", got.Epoch)
	}
	if got.EndpointVersion != 1 {
		t.Errorf("EndpointVersion: got %d want 1 (subscribing primary's EV)", got.EndpointVersion)
	}
}

// TestResolvePeers_BothBound — both slots have published authority
// lines. r2 contributes via path 1 with its address from authority
// state, but its lineage is STAMPED with the subscribing primary's
// Epoch/EV (architect round 54 finding 2: lineage is always
// subscriber's, even on path 1, because live-ship frames travel
// under primary's authority — using r2's old/historical authority
// values would break the apply gate at the replica).
func TestResolvePeers_BothBound(t *testing.T) {
	pub := &stubPub{state: map[[2]string]adapter.AssignmentInfo{
		{"v1", "r1"}: {VolumeID: "v1", ReplicaID: "r1", Epoch: 5, EndpointVersion: 2, DataAddr: "10.0.0.1:9220"},
		{"v1", "r2"}: {ServerID: "s-r2", VolumeID: "v1", ReplicaID: "r2", Epoch: 4, EndpointVersion: 1, DataAddr: "10.0.0.2:9221"},
	}}
	obs := &stubObs{state: map[[2]string]authority.SlotFact{}}
	subscriber := adapter.AssignmentInfo{ReplicaID: "r1", Epoch: 5, EndpointVersion: 2}
	peers := resolvePeers(placedR1R2, subscriber, "v1", pub, obs)
	if len(peers) != 1 {
		t.Fatalf("expected 1 peer (r2, self r1 excluded); got %d", len(peers))
	}
	got := peers[0]
	if got.ReplicaId != "r2" {
		t.Errorf("ReplicaId: got %q want r2", got.ReplicaId)
	}
	if got.DataAddr != "10.0.0.2:9221" {
		t.Errorf("DataAddr: got %q want 10.0.0.2:9221 (path-1 authority addr)", got.DataAddr)
	}
	if got.Epoch != 5 || got.EndpointVersion != 2 {
		t.Errorf("Epoch/EV: got %d/%d want 5/2 (subscriber's lineage, NOT peer's old 4/1)",
			got.Epoch, got.EndpointVersion)
	}
}

// TestResolvePeers_NeitherBoundNorObserved — supporting replica that
// hasn't heartbeat in yet. Skipped fail-closed (caller never tries
// to dial an empty addr).
func TestResolvePeers_NeitherBoundNorObserved(t *testing.T) {
	pub := &stubPub{state: map[[2]string]adapter.AssignmentInfo{
		{"v1", "r1"}: {VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1},
	}}
	obs := &stubObs{state: map[[2]string]authority.SlotFact{}}
	peers := resolvePeers(placedR1R2, adapter.AssignmentInfo{ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}, "v1", pub, obs)
	if len(peers) != 0 {
		t.Fatalf("expected empty peers when r2 unbound + unobserved; got %+v", peers)
	}
}

// TestResolvePeers_NilObservationStore — observation store may be
// nil at construction time. Must fall back to path-1 only.
func TestResolvePeers_NilObservationStore(t *testing.T) {
	pub := &stubPub{state: map[[2]string]adapter.AssignmentInfo{
		{"v1", "r1"}: {VolumeID: "v1", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "10.0.0.1:9220"},
	}}
	peers := resolvePeers(placedR1R2, adapter.AssignmentInfo{ReplicaID: "r1", Epoch: 1, EndpointVersion: 1}, "v1", pub, nil)
	// Self r1 excluded; r2 path-2 fails (nil obs); peers empty.
	if len(peers) != 0 {
		t.Fatalf("expected empty peers with nil obs; got %+v", peers)
	}
}

// A replica that is published and reports: it has the address of the report.
// The peer's Epoch and EndpointVersion are still the subscriber's.
func TestResolvePeers_TheFreshReportOfThePlacedServerComesFirst(t *testing.T) {
	pub := &stubPub{state: map[[2]string]adapter.AssignmentInfo{
		{"v1", "r1"}: {VolumeID: "v1", ReplicaID: "r1", Epoch: 7, EndpointVersion: 3, DataAddr: "AUTH:1"},
		{"v1", "r2"}: {VolumeID: "v1", ReplicaID: "r2", Epoch: 4, EndpointVersion: 1, DataAddr: "AUTH:2"},
	}}
	obs := &stubObs{state: map[[2]string]authority.SlotFact{
		{"v1", "r2"}: {VolumeID: "v1", ReplicaID: "r2", DataAddr: "OBS:2"},
	}}
	subscriber := adapter.AssignmentInfo{ReplicaID: "r1", Epoch: 7, EndpointVersion: 3}
	peers := resolvePeers(placedR1R2, subscriber, "v1", pub, obs)
	if len(peers) != 1 {
		t.Fatalf("expected 1 peer; got %d", len(peers))
	}
	if peers[0].DataAddr != "OBS:2" {
		t.Errorf("DataAddr: got %q want OBS:2, where the replica is now", peers[0].DataAddr)
	}
	if peers[0].Epoch != 7 || peers[0].EndpointVersion != 3 {
		t.Errorf("Epoch/EV: got %d/%d want 7/3 (subscriber's lineage even on path 1)",
			peers[0].Epoch, peers[0].EndpointVersion)
	}
}

// A published line names a peer only if it went to the server on which the
// replica is placed: to another server it was another copy, and of a line
// without a recorded server the address has to be known as this server's.
func TestResolvePeers_APublishedLineCountsOnlyForItsServer(t *testing.T) {
	none := authority.SlotFact{}
	for name, c := range map[string]struct {
		line   adapter.AssignmentInfo
		placed lifecycle.PlacementSlotIntent
		last   authority.SlotFact
		named  bool
	}{
		"recorded, this server":             {adapter.AssignmentInfo{ServerID: "s-r2"}, lifecycle.PlacementSlotIntent{}, none, true},
		"recorded, another server":          {adapter.AssignmentInfo{ServerID: "s-r9"}, lifecycle.PlacementSlotIntent{DataAddr: "d", CtrlAddr: "c"}, none, false},
		"moved to an unknown server":        {adapter.AssignmentInfo{OwnerFromMove: true}, lifecycle.PlacementSlotIntent{DataAddr: "d", CtrlAddr: "c"}, none, false},
		"none recorded, placed address":     {adapter.AssignmentInfo{}, lifecycle.PlacementSlotIntent{DataAddr: "d", CtrlAddr: "c"}, none, true},
		"none recorded, last report":        {adapter.AssignmentInfo{}, lifecycle.PlacementSlotIntent{}, authority.SlotFact{DataAddr: "d", CtrlAddr: "c"}, true},
		"none recorded, other last report":  {adapter.AssignmentInfo{}, lifecycle.PlacementSlotIntent{}, authority.SlotFact{DataAddr: "d", CtrlAddr: "x"}, false},
		"none recorded, no address at hand": {adapter.AssignmentInfo{}, lifecycle.PlacementSlotIntent{}, none, false},
	} {
		t.Run(name, func(t *testing.T) {
			c.line.VolumeID, c.line.ReplicaID, c.line.DataAddr, c.line.CtrlAddr = "v1", "r2", "d", "c"
			c.placed.ServerID, c.placed.ReplicaID = "s-r2", "r2"
			pub := &stubPub{state: map[[2]string]adapter.AssignmentInfo{{"v1", "r2"}: c.line}}
			peers := resolvePeers([]lifecycle.PlacementSlotIntent{placedR1R2[0], c.placed}, adapter.AssignmentInfo{ReplicaID: "r1", Epoch: 5}, "v1", pub, ranOut{c.last})
			if named := len(peers) == 1; named != c.named {
				t.Fatalf("peers %+v; want r2 named: %t", peers, c.named)
			}
		})
	}
}

// ranOut holds one report, which does not count any more.
type ranOut struct{ last authority.SlotFact }

func (ranOut) SlotFactOnServer(string, string, string) (authority.SlotFact, bool) {
	return authority.SlotFact{}, false
}

func (r ranOut) LastReportOnServer(string, string, string) (authority.SlotFact, bool) {
	return r.last, r.last.DataAddr != ""
}
