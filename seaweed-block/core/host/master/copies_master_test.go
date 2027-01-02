package master

import (
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// copiesMaster is a master with a volume ("v") on replicas r1, r2, ... of the
// servers s1, s2, ..., its line bound to r1, and no heartbeat yet.
type copiesMaster struct {
	*Host
	t      *testing.T
	volume string
}

// of is the same master, asked for another volume.
func (m copiesMaster) of(volume string) copiesMaster { m.volume = volume; return m }

func newCopiesMaster(t *testing.T, profile string, copies int, window time.Duration) copiesMaster {
	t.Helper()
	m := newUnboundMaster(t, profile, copies, window)
	m.place([]int{1, 2, 3, 4, 5}[:copies]...)
	m.ask(authority.IntentBind, 1, 0)
	waitAuthorityReplica(t, m.Publisher(), "v", "r1")
	return m
}

// newUnboundMaster is newCopiesMaster before the placement and the line.
func newUnboundMaster(t *testing.T, profile string, copies int, window time.Duration) copiesMaster {
	t.Helper()
	m := copiesMaster{startLoopbackMaster(t, Config{Freshness: authority.FreshnessConfig{FreshnessWindow: window}}), t, "v"}
	t.Cleanup(func() { closeTestMaster(t, m.Host) })
	m.SetPromotionEvidenceProvider(staticPromotionProbe{result: PromotionProbeResult{AckProfile: profile}})
	ensureProductVolume(t, m.Host, "v", copies)
	return m
}

func addrs(replica, move int) (string, string) {
	return fmt.Sprintf("127.0.0.1:2%d%d01", move, replica), fmt.Sprintf("127.0.0.1:2%d%d02", move, replica)
}

func planFor(replicas ...int) lifecycle.PlacementPlan { return planOf("v", replicas...) }

func planOf(volume string, replicas ...int) lifecycle.PlacementPlan {
	plan := lifecycle.PlacementPlan{VolumeID: volume, DesiredRF: len(replicas)}
	for _, i := range replicas {
		data, ctrl := addrs(i, 0)
		plan.Candidates = append(plan.Candidates, lifecycle.PlacementCandidate{VolumeID: volume, ServerID: fmt.Sprintf("s%d", i), ReplicaID: fmt.Sprintf("r%d", i),
			Source: lifecycle.PlacementSourceExistingReplica, DataAddr: data, CtrlAddr: ctrl})
	}
	return plan
}

func (m copiesMaster) place(replicas ...int) {
	m.t.Helper()
	if _, err := m.Lifecycle().Placements.ApplyPlan(planOf(m.volume, replicas...)); err != nil {
		m.t.Fatal(err)
	}
}

func (m copiesMaster) ask(intent authority.AskIntent, replica, move int) {
	m.t.Helper()
	data, ctrl := addrs(replica, move)
	if err := m.Controller().SubmitAssignmentAsk(authority.AssignmentAsk{VolumeID: m.volume, ReplicaID: fmt.Sprintf("r%d", replica), DataAddr: data, CtrlAddr: ctrl, Intent: intent,
		Evidence: adapter.PrimaryEvidence{Kind: adapter.PrimaryKindForced}}); err != nil {
		m.t.Fatal(err)
	}
}

// report is a heartbeat of each replica from its own server.
func (m copiesMaster) report(replicas ...int) {
	m.t.Helper()
	for _, i := range replicas {
		m.reportAt(i, time.Now())
	}
}

func (m copiesMaster) reportAt(i int, sentAt time.Time) {
	m.t.Helper()
	data, ctrl := addrs(i, 0)
	m.heartbeat(i, i, data, ctrl, sentAt)
}

// reportFrom is a heartbeat of server that names replica.
func (m copiesMaster) reportFrom(server, replica int, data, ctrl string) {
	m.t.Helper()
	m.heartbeat(server, replica, data, ctrl, time.Now())
}

func (m copiesMaster) heartbeat(server, i int, data, ctrl string, sentAt time.Time) {
	m.t.Helper()
	if err := m.ingestHeartbeatRecordingHealth(authority.HeartbeatMessage{ServerID: fmt.Sprintf("s%d", server), SentAt: sentAt, Reachable: true, Eligible: true,
		Slots: []authority.HeartbeatSlot{{VolumeID: m.volume, ReplicaID: fmt.Sprintf("r%d", i), DataAddr: data, CtrlAddr: ctrl, Reachable: true, Eligible: true}}}); err != nil {
		m.t.Fatal(err)
	}
}
