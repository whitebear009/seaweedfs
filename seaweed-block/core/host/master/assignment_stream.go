package master

import (
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// lineSender sends one subscriber its volume's newest line. Every message of
// the stream goes through send.
type lineSender struct {
	s      *services
	self   string // the subscriber's replica
	stream control.AssignmentService_SubscribeAssignmentsServer
	line   *adapter.AssignmentInfo // the newest
	sent   *control.AssignmentFact // the last message
	waits  bool                    // line is withheld
}

// send builds the newest line's message anew and sends it, unless it is the
// last one again or names the subscriber primary with too few peers. The
// message and the questions asked of it come from one reading of the placement.
//
// INV-AUTH-LINE-NAMES-ENOUGH-PEERS-001: a primary asks for the answers of the
// peers that its line names, not of the volume's replicas. A replica without
// a fresh report is not named, so the line waits here until enough are. Every
// other replica gets it at once: the primary before learns from it that it is
// replaced.
func (l *lineSender) send() error {
	if l.line == nil {
		return nil
	}
	h := l.s.host
	placed := h.placedSlots(l.line.VolumeID)
	fact := l.s.assignmentFact(*l.line, placed)
	// Only the newest line is sent, as of this look; its successor is on its
	// way to this stream. One made after the look can overtake nothing: a
	// line under way may be older than the newest when it arrives. It names
	// enough placed peers, and a process takes no line older than it knows.
	if now, ok := h.boot.Publisher.VolumeAuthorityLine(fact.VolumeId); ok &&
		(now.Epoch > fact.Epoch || now.Epoch == fact.Epoch && now.EndpointVersion > fact.EndpointVersion) {
		return nil
	}
	// Within one line a message only adds: a replica that it no longer named
	// would take itself for excluded. All that were sent are placed, and a
	// volume with a line keeps its replicas.
	if l.sent != nil && l.sent.PeerSetGeneration == fact.PeerSetGeneration && l.sent.ReplicaId == fact.ReplicaId {
		fact.Peers = addPeers(l.sent.Peers, fact.Peers)
	}
	holds := slices.ContainsFunc(placed, func(slot lifecycle.PlacementSlotIntent) bool { return slot.ReplicaID == fact.ReplicaId })
	if l.self == fact.ReplicaId && !(holds && enoughPeers(fact.AckProfile, len(placed)-1, len(fact.Peers))) {
		if !l.waits {
			h.log.Printf("blockmaster: volume=%s replica=%s epoch=%d endpoint_version=%d: the line waits: it names %d of the %d replicas in its placement (the primary is one of them: %t), too few for ack_profile=%q",
				fact.VolumeId, fact.ReplicaId, fact.Epoch, fact.EndpointVersion, len(fact.Peers), len(placed), holds, fact.AckProfile)
			h.events.append(ops.ClusterEvent{VolumeID: fact.VolumeId, ReplicaID: fact.ReplicaId, Type: "volume_blocked", Severity: "warning",
				Reason: ops.ReasonTooFewReplicasReported, Message: "the primary gets its line when enough other replicas report"})
		}
		l.waits = true
		return nil
	}
	if l.waits {
		h.log.Printf("blockmaster: volume=%s replica=%s epoch=%d endpoint_version=%d: the line that waited is sent", fact.VolumeId, fact.ReplicaId, fact.Epoch, fact.EndpointVersion)
	}
	l.waits = false
	if proto.Equal(l.sent, fact) {
		return nil
	}
	l.sent = fact
	return l.stream.Send(fact)
}

// addPeers is had, each as now describes it, and then the others of now.
func addPeers(had, now []*control.ReplicaDescriptor) []*control.ReplicaDescriptor {
	out := slices.Clone(had)
	for _, p := range now {
		if i := slices.IndexFunc(out, func(o *control.ReplicaDescriptor) bool { return o.ReplicaId == p.ReplicaId }); i >= 0 {
			out[i] = p
		} else {
			out = append(out, p)
		}
	}
	return out
}

// enoughPeers reports whether a primary that is given named of its volume's
// others asks for as many answers as the volume's ack profile needs: with
// sync_quorum it asks (peers+1)/2 of them.
func enoughPeers(ackProfile string, others, named int) bool {
	switch ackProfile {
	case "sync_quorum":
		return (named+1)/2 >= (others+1)/2
	case "sync_all":
		return named >= others
	case "best_effort":
		return true
	}
	return others == 0 // the primary refuses a profile that it does not know only when it has peers
}
