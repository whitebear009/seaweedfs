package master

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// A volume with a line keeps its replicas: its primary goes on with those
// that its line named, and one that is put in their place would be counted
// for what it does not hold.
func TestTheReplicasOfAVolumeWithALineStay(t *testing.T) {
	otherName := planFor(1, 2, 3)
	otherName.Candidates[2].ReplicaID = "r9"
	swapped := planFor(1, 2, 3)
	swapped.Candidates[1].ReplicaID, swapped.Candidates[2].ReplicaID = "r3", "r2"
	for name, c := range map[string]struct {
		copies  int
		plan    lifecycle.PlacementPlan
		refused bool
	}{
		"another server":           {3, planFor(1, 2, 4), true},
		"another replica name":     {3, otherName, true},
		"names change servers":     {3, swapped, true},
		"one replica more":         {2, planFor(1, 2, 3), true},
		"one replica less":         {3, planFor(1, 2), true},
		"one becomes two":          {1, planFor(1, 2), true},
		"two become one":           {2, planFor(1), true},
		"the same":                 {3, planFor(1, 2, 3), false},
		"the same in other order":  {3, planFor(3, 1, 2), false},
		"one copy, another server": {1, planFor(2), false}, // a move
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			m := newCopiesMaster(t, "sync_quorum", c.copies, time.Minute)
			store := m.Lifecycle().Placements
			before, _ := store.GetPlacement("v")
			apply := func(p lifecycle.PlacementPlan) error { _, err := store.ApplyPlan(p); return err }
			for how, write := range map[string]func(lifecycle.PlacementPlan) error{
				"reconcile": apply, "import": func(p lifecycle.PlacementPlan) error { return store.ImportPlans([]lifecycle.PlacementPlan{p}) },
			} {
				err := write(c.plan)
				if !c.refused {
					if err != nil {
						t.Errorf("%s: %v", how, err)
					}
					continue
				}
				if err == nil || !strings.Contains(err.Error(), "volume v ") {
					t.Errorf("%s: error %v; want a refusal that names the volume", how, err)
				}
				if now, _ := store.GetPlacement("v"); !reflect.DeepEqual(now, before) {
					t.Errorf("%s: the placement is now %+v", how, now)
				}
			}
		})
	}
}

func TestReplicasAreFreeUntilTheLine(t *testing.T) {
	t.Parallel()
	m := newUnboundMaster(t, "sync_quorum", 3, time.Minute)
	m.place(1, 2, 3)
	m.place(1, 2, 4)
}

// No record of the replicas is no permission to write new ones.
func TestALineWithoutAPlacementIsGivenNone(t *testing.T) {
	t.Parallel()
	m := newCopiesMaster(t, "sync_quorum", 3, time.Minute)
	if err := m.Lifecycle().Placements.DeletePlacement("v"); err != nil {
		t.Fatal(err)
	}
	if err := m.Lifecycle().Placements.ImportPlans([]lifecycle.PlacementPlan{planFor(1, 2, 3)}); err == nil {
		t.Fatal("replicas are written for a line whose own are not known")
	}
}

// The record of a server is gone and another has room: the running loop
// plans anew.
func TestAMissingServerRecordMovesNoReplica(t *testing.T) {
	t.Parallel()
	m := newCopiesMaster(t, "sync_quorum", 3, time.Minute)
	nodes := []lifecycle.NodeRegistration{}
	for _, i := range []int{1, 2, 4} {
		nodes = append(nodes, lifecycle.NodeRegistration{ServerID: fmt.Sprintf("s%d", i), Addr: fmt.Sprintf("127.0.0.1:91%02d", i),
			Pools: []lifecycle.StoragePool{{PoolID: "p", TotalBytes: 1 << 30, FreeBytes: 1 << 30, BlockSize: 4096}}})
	}
	before, _ := m.Lifecycle().Placements.GetPlacement("v")
	results := lifecycle.ReconcilePlacement(m.Lifecycle().Volumes.ListVolumes(), nodes, m.Lifecycle().Placements)
	if now, _ := m.Lifecycle().Placements.GetPlacement("v"); !reflect.DeepEqual(now, before) {
		t.Fatalf("the placement is now %+v", now)
	}
	if len(results) != 1 || results[0].Err == nil {
		t.Fatalf("results %+v; want the volume's error", results)
	}
}

// The topology that a start is given counts before the placement, so it is
// compared with it, before anything is written.
func TestAStartWithOtherReplicasIsRefused(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		third   string
		refused bool
	}{"another server": {"s4", true}, "the same": {"s3", false}} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir()}
			m := copiesMaster{startLoopbackMaster(t, cfg), t, "v"}
			ensureProductVolume(t, m.Host, "v", 3)
			m.place(1, 2, 3)
			m.ask(authority.IntentBind, 1, 0)
			waitAuthorityReplica(t, m.Publisher(), "v", "r1")
			closeTestMaster(t, m.Host)
			cfg.Listen = m.Addr()
			cfg.Topology = authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "v", Slots: []authority.ExpectedSlot{
				{ReplicaID: "r1", ServerID: "s1"}, {ReplicaID: "r2", ServerID: "s2"}, {ReplicaID: "r3", ServerID: c.third}}}}}
			h, err := New(cfg)
			if err == nil {
				h.Start()
				closeTestMaster(t, h)
			}
			if refused := err != nil && strings.Contains(err.Error(), "volume v "); refused != c.refused {
				t.Fatalf("start: %v; refused should be %t", err, c.refused)
			}
		})
	}
}

// startAgain is a start of m over the same stores, with what cfg changes.
func (m copiesMaster) startAgain(cfg Config) copiesMaster {
	m.t.Helper()
	h, err := New(cfg)
	if err != nil {
		m.t.Fatal(err)
	}
	h.Start()
	m.t.Cleanup(func() { closeTestMaster(m.t, h) })
	h.SetPromotionEvidenceProvider(staticPromotionProbe{result: PromotionProbeResult{AckProfile: "sync_quorum"}})
	m.Host = h
	return m
}

// An authority record that cannot be read may be a line. Its volume is given
// only the replicas that are recorded; the volume beside it is not held up.
func TestAnUnreadableLineKeepsItsVolumesReplicas(t *testing.T) {
	t.Parallel()
	for name, recorded := range map[string]bool{"replicas recorded": true, "no record": false} {
		t.Run(name, func(t *testing.T) {
			cfg := Config{AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir()}
			m := copiesMaster{startLoopbackMaster(t, cfg), t, "v"}
			ensureProductVolume(t, m.Host, "v", 3)
			m.place(1, 2, 3)
			m.ask(authority.IntentBind, 1, 0)
			waitAuthorityReplica(t, m.Publisher(), "v", "r1")
			if !recorded {
				if err := m.Lifecycle().Placements.DeletePlacement("v"); err != nil {
					t.Fatal(err)
				}
			}
			closeTestMaster(t, m.Host)
			if err := os.WriteFile(filepath.Join(cfg.AuthorityStoreDir, "v.v3auth.json"), []byte("{"), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg.Listen = m.Addr()
			m = m.startAgain(cfg)
			store := m.Lifecycle().Placements
			for what, c := range map[string]struct {
				plan lifecycle.PlacementPlan
				ok   bool
			}{"three copies": {planFor(1, 2, 3), recorded}, "one copy": {planFor(1), false}, "another server": {planFor(1, 2, 4), false}} {
				_, applied := store.ApplyPlan(c.plan)
				for how, err := range map[string]error{"plan": applied, "import": store.ImportPlans([]lifecycle.PlacementPlan{c.plan})} {
					if c.ok && err != nil || !c.ok && (err == nil || !strings.Contains(err.Error(), "volume v ")) {
						t.Errorf("%s, %s: %v; should be written: %t", what, how, err, c.ok)
					}
				}
			}
			if _, placed := store.GetPlacement("v"); placed != recorded {
				t.Errorf("v has a placement: %t, want %t", placed, recorded)
			}
			primary := m.subscribe(1)

			beside := m.of("w")
			ensureProductVolume(t, m.Host, "w", 3)
			beside.place(1, 2, 3)
			beside.ask(authority.IntentBind, 1, 0)
			waitAuthorityReplica(t, m.Publisher(), "w", "r1")
			beside.report(1, 2, 3)
			beside.subscribe(1).last("r1@1/1 r2 r3")
			primary.silent("the line of v cannot be read")
		})
	}
}

// With a topology file alone there is no record of the replicas. The file is
// taken as it is and the start says so; the line of before goes on.
func TestATopologyFileAloneIsTakenAsItIs(t *testing.T) {
	t.Parallel()
	cfg := Config{AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir()}
	m := copiesMaster{startLoopbackMaster(t, cfg), t, "v"}
	ensureProductVolume(t, m.Host, "v", 3)
	m.place(1, 2, 3)
	m.ask(authority.IntentBind, 1, 0)
	waitAuthorityReplica(t, m.Publisher(), "v", "r1")
	closeTestMaster(t, m.Host)
	slots := []authority.ExpectedSlot{{ReplicaID: "r1", ServerID: "s1"}, {ReplicaID: "r2", ServerID: "s2"}, {ReplicaID: "r3", ServerID: "s3"}}
	var said strings.Builder
	m = m.startAgain(Config{AuthorityStoreDir: cfg.AuthorityStoreDir, Listen: m.Addr(), Logger: log.New(&said, "", 0),
		Topology: authority.AcceptedTopology{Volumes: []authority.VolumeExpected{{VolumeID: "v", Slots: slots}, {VolumeID: "one", Slots: slots[:1]}}}})
	primary := m.subscribe(1)
	primary.silent("no other replica has reported")
	m.report(2)
	primary.last("r1@1/1 r2")
	closeTestMaster(t, m.Host)
	if n := strings.Count(said.String(), "do not change them"); n != 1 || !strings.Contains(said.String(), "volume=v: its replicas are taken from the topology file") {
		t.Errorf("said %d times that the replicas must stay, want once, for v:\n%s", n, said.String())
	}
}
