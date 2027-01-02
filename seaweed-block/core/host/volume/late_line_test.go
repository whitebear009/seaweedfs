package volume

import (
	"bytes"
	"context"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/replication"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// A line under way can be older than the newest one when it arrives. Here the
// lines go to three volume hosts by hand, in any order: A makes r1 the primary,
// B, the next one, makes r2 the primary. The hosts, their role calls, stores,
// listeners and replication are the real ones.

const lateBlock = 4096

// wire is the way to one replica: a TCP relay that can hold what is asked or
// what the replica answers, on the connections that are open at that moment.
// A later one, as the next primary's, passes.
type wire struct {
	ln            net.Listener
	mu            sync.Mutex
	changed       *sync.Cond
	asks, answers bool // held
	upTo          int  // the connections that the hold covers
	waiting       int  // pieces that are held now
	conns         []net.Conn
}

func newWire(t *testing.T, to string) *wire {
	w := &wire{ln: waits.Listen(t)}
	w.changed = sync.NewCond(&w.mu)
	go func() {
		for {
			c, err := w.ln.Accept()
			if err != nil {
				return
			}
			u, err := net.Dial("tcp", to)
			if err != nil {
				_ = c.Close()
				continue
			}
			w.mu.Lock()
			w.conns = append(w.conns, c, u)
			n := len(w.conns)
			w.mu.Unlock()
			go w.carry(u, c, &w.asks, n)
			go w.carry(c, u, &w.answers, n)
		}
	}()
	t.Cleanup(w.cut)
	return w
}

func (w *wire) carry(to, from net.Conn, held *bool, conn int) {
	defer to.Close()
	defer from.Close()
	buf := make([]byte, 64<<10)
	for {
		n, err := from.Read(buf)
		if n > 0 {
			w.mu.Lock()
			for *held && conn <= w.upTo {
				w.waiting++
				w.changed.Wait()
				w.waiting--
			}
			w.mu.Unlock()
			if _, err := to.Write(buf[:n]); err != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (w *wire) hold(asks, answers bool) {
	w.mu.Lock()
	w.asks, w.answers, w.upTo = asks, answers, len(w.conns)
	w.changed.Broadcast()
	w.mu.Unlock()
}

func (w *wire) holdsOne(context.Context) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.waiting > 0, nil
}

func (w *wire) cut() {
	_ = w.ln.Close()
	w.hold(false, false)
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, c := range w.conns {
		_ = c.Close()
	}
}

// lateCopy is one replica of the volume.
type lateCopy struct {
	*transport.ReplicaListener
	id      string
	host    *Host
	store   *storage.WALStore
	table   *transport.EpochTable
	backend *durable.StorageBackend
	proj    *mutableProjector
	wire    *wire
}

// FenceAsPrimary notes the epoch's row after the fence, as the ingress of
// cmd/blockvolume does.
func (c *lateCopy) FenceAsPrimary(epoch uint64) error {
	if err := c.ReplicaListener.FenceAsPrimary(epoch); err != nil {
		return err
	}
	return c.table.Note(epoch, c.store.NextLSN())
}

type lateVolume struct {
	t      *testing.T
	ctx    context.Context
	copies []*lateCopy // r1, r2, r3
}

// newLateVolume is a volume of three replicas that hold the same entries of
// epoch 1 and have been given no line since they started.
func newLateVolume(t *testing.T, mode replication.DurabilityMode) *lateVolume {
	t.Helper()
	ctx, cancel := waits.Deadline(t, t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	v := &lateVolume{t: t, ctx: ctx}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []string{"r1", "r2", "r3"} {
		c := &lateCopy{id: id, proj: &mutableProjector{}}
		var err error
		c.store, err = storage.CreateWALStore(filepath.Join(t.TempDir(), "v1.wal"), 8, lateBlock)
		must(err)
		t.Cleanup(func() { _ = c.store.Close() })
		for lba := uint32(0); lba < 8; lba++ {
			must(c.store.ApplyEntry(lba, filled('a'), uint64(lba)+1))
		}
		_, err = c.store.Sync()
		must(err)
		c.table, err = transport.LoadEpochTable("", "v1")
		must(err)
		must(c.table.Replace([]transport.EpochRow{{Epoch: 1, FirstLSN: 1}}))
		c.ReplicaListener, err = transport.NewReplicaListenerWithFloorAndApplyHook(closedLoopbackAddr(t), c.store, "v1", "", replication.NewReplicaApplyGate(c.store))
		must(err)
		c.SetEpochTable(c.table)
		c.Serve()
		t.Cleanup(c.StopHard)
		c.wire = newWire(t, c.Addr())
		addr := c.wire.ln.Addr().String()
		c.host, err = New(Config{MasterAddr: "127.0.0.1:1", ServerID: "s-" + id, VolumeID: "v1", ReplicaID: id, DataAddr: addr, CtrlAddr: addr})
		must(err)
		t.Cleanup(func() { _ = c.host.Close() })
		must(c.host.SetSelfFence(c))
		rv := replication.NewReplicationVolume("v1", c.store)
		rv.UseLegacyExecutors()
		rv.SetEpochTable(c.table)
		rv.SetDurabilityMode(mode)
		t.Cleanup(func() { _ = rv.Close() })
		must(c.host.SetReplicationVolume(rv))
		c.host.view = NewAdapterProjectionView(c.proj, "v1", id, c.host)
		c.backend = durable.NewStorageBackend(c.store, c.host.view, frontend.Identity{VolumeID: "v1", ReplicaID: id})
		must(c.backend.SetWriteObserver(rv))
		c.backend.SetOperational(true, "test")
		v.copies = append(v.copies, c)
	}
	return v
}

func filled(b byte) []byte { return bytes.Repeat([]byte{b}, lateBlock) }

// give delivers the line of primary at epoch to one host. It carries all
// three replicas, as a line that names enough peers does.
func (v *lateVolume) give(to *lateCopy, primary string, epoch uint64) {
	f := &control.AssignmentFact{VolumeId: "v1", ReplicaId: primary, Epoch: epoch, EndpointVersion: 1, PeerSetGeneration: epoch, PrimaryKind: control.PrimaryKind_PRIMARY_KIND_FORCED}
	for _, c := range v.copies {
		addr := c.wire.ln.Addr().String()
		if c.id == primary {
			f.ServerId, f.DataAddr, f.CtrlAddr = "s-"+c.id, addr, addr
			continue
		}
		store := storage.StoreIDOf(c.store)
		f.Peers = append(f.Peers, &control.ReplicaDescriptor{StoreId: store[:], ReplicaId: c.id, Epoch: epoch, EndpointVersion: 1, DataAddr: addr, CtrlAddr: addr})
	}
	to.host.applyFact(f)
	// What the host's engine shows after an adoption: healthy at the line it
	// took. The view over it is the real one.
	if now := to.host.LastOtherLine(); primary == to.id && (now == nil || now.Epoch < epoch) {
		to.proj.p = engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: epoch, EndpointVersion: 1}
		to.backend.SetIdentity(frontend.Identity{VolumeID: "v1", ReplicaID: to.id, Epoch: epoch, EndpointVersion: 1})
	}
}

func (v *lateVolume) giveAll(primary string, epoch uint64, to ...*lateCopy) {
	for _, c := range to {
		v.give(c, primary, epoch)
	}
}

// B is taken by r2 and r3 before A reaches r1, or right after r1 took A.
const lineA, lineB = 2, 3

// A was chosen for r1, and before it was sent B was made for r2. r1 takes A:
// it is the newest line that r1 knows. It answers no flush, for the two
// peers that A names refuse it, and B ends its role.
func TestALineThatArrivesAfterItsSuccessorWasTakenAnswersNoFlush(t *testing.T) {
	v := newLateVolume(t, replication.DurabilitySyncQuorum)
	r1, r2, r3 := v.copies[0], v.copies[1], v.copies[2]
	v.giveAll("r2", lineB, r2, r3)
	v.give(r1, "r1", lineA)
	if err := r1.backend.AdmitsIO(); err != nil {
		t.Fatalf("fixture: r1 did not take the line that it was given: %v", err)
	}
	// The write is in r1's log only. No flush over it is answered.
	_, _ = r1.backend.Write(v.ctx, 5*lateBlock, filled('x'))
	if err := r1.backend.Sync(v.ctx); err == nil {
		t.Error("r1 answered a flush under the older line; its peers had taken the newer one")
	}
	for _, c := range []*lateCopy{r2, r3} {
		if got := v.block(c, 5); got != 'a' {
			t.Errorf("%s holds %q of the primary before it", c.id, got)
		}
		if c.DurableFloor() < lineB {
			t.Errorf("%s promised epoch %d, want %d", c.id, c.DurableFloor(), lineB)
		}
	}
	v.give(r1, "r2", lineB)
	v.endedOn(r1)
}

// B reaches r1 first. A is older than what r1 knows: r1 takes no role of it
// and writes nothing.
func TestALineThatArrivesAfterItsSuccessorIsNotTaken(t *testing.T) {
	v := newLateVolume(t, replication.DurabilitySyncQuorum)
	r1 := v.copies[0]
	v.giveAll("r2", lineB, v.copies...)
	next, rows := r1.store.NextLSN(), len(r1.table.Rows())
	v.give(r1, "r1", lineA)
	// As if the engine had followed it all the same.
	r1.proj.p = engine.ReplicaProjection{Mode: engine.ModeHealthy, Epoch: lineA, EndpointVersion: 1}
	r1.backend.SetIdentity(frontend.Identity{VolumeID: "v1", ReplicaID: "r1", Epoch: lineA, EndpointVersion: 1})
	if got := r1.host.getReplication().(*replication.ReplicationVolume).PeerCount(); got != 0 {
		t.Errorf("r1 took %d peers of the older line", got)
	}
	if r1.store.NextLSN() != next || len(r1.table.Rows()) != rows {
		t.Errorf("r1 wrote: next LSN %d, want %d; %d epoch rows, want %d", r1.store.NextLSN(), next, len(r1.table.Rows()), rows)
	}
	v.endedOn(r1)
}

// endedOn checks that c serves no more: it takes no write and answers no flush.
func (v *lateVolume) endedOn(c *lateCopy) {
	v.t.Helper()
	if c.backend.AdmitsIO() == nil {
		v.t.Errorf("%s still serves as the primary after the newer line", c.id)
	}
	if _, err := c.backend.Write(v.ctx, 6*lateBlock, filled('y')); err == nil {
		v.t.Errorf("%s took a write after the newer line", c.id)
	}
	if err := c.backend.Sync(v.ctx); err == nil {
		v.t.Errorf("%s answered a flush after the newer line", c.id)
	}
}

func (v *lateVolume) block(c *lateCopy, lba uint32) byte {
	v.t.Helper()
	b, err := c.store.Read(lba)
	if err != nil {
		v.t.Fatal(err)
	}
	return b[0]
}

// serving is the volume with r1 as the primary of A, a flush answered by all.
func serving(t *testing.T, mode replication.DurabilityMode) *lateVolume {
	t.Helper()
	v := newLateVolume(t, mode)
	v.giveAll("r1", lineA, v.copies[1], v.copies[2], v.copies[0])
	r1 := v.copies[0]
	if err := r1.backend.Sync(v.ctx); err != nil {
		t.Fatalf("fixture: r1 answers no flush while it is the primary: %v", err)
	}
	return v
}

// A flush of r1 is under way when its peers take B. It is answered only if
// the peers it needs had answered before that, and then the next primary has
// the write.
func TestAFlushUnderWayWhenThePeersTakeTheNextLine(t *testing.T) {
	for _, tc := range []struct {
		name          string
		mode          replication.DurabilityMode
		r2            bool // r2's question is held too
		asks, answers bool // of r3: its question, its answer is held
		want          bool
	}{
		{"all: the last answer was given before and comes after", replication.DurabilitySyncAll, false, false, true, true},
		{"all: the last question comes after", replication.DurabilitySyncAll, false, true, false, false},
		{"quorum: one answer was given before", replication.DurabilitySyncQuorum, false, true, false, true},
		{"quorum: both questions come after", replication.DurabilitySyncQuorum, true, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := serving(t, tc.mode)
			r1, r2, r3 := v.copies[0], v.copies[1], v.copies[2]
			if _, err := r1.backend.Write(v.ctx, 5*lateBlock, filled('x')); err != nil {
				t.Fatal(err)
			}
			for _, c := range []*lateCopy{r2, r3} {
				if err := waits.Poll(v.ctx, c.id+" holds the write", 5*time.Millisecond, func(context.Context) (bool, error) {
					return c.store.NextLSN() == r1.store.NextLSN(), nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			r2.wire.hold(tc.r2, false)
			r3.wire.hold(tc.asks, tc.answers)
			flushed := make(chan error, 1)
			go func() { flushed <- r1.backend.Sync(v.ctx) }()
			if err := waits.Poll(v.ctx, "r3's part of the flush is held", 5*time.Millisecond, r3.wire.holdsOne); err != nil {
				t.Fatal(err)
			}
			early := tc.mode == replication.DurabilitySyncQuorum && !tc.r2
			if early { // one answer is enough
				err, werr := waits.Recv(v.ctx, "the flush that has its answer", flushed)
				if werr != nil {
					t.Fatal(werr)
				}
				flushed <- err
			}
			v.giveAll("r2", lineB, r3, r2)
			r2.wire.hold(false, false)
			r3.wire.hold(false, false)
			err, werr := waits.Recv(v.ctx, "the flush ends", flushed)
			if werr != nil {
				t.Fatal(werr)
			}
			if (err == nil) != tc.want {
				t.Fatalf("the flush ended with %v; answered: want %v", err, tc.want)
			}
			if got := v.block(r2, 5); err == nil && got != 'x' {
				t.Fatalf("the flush was answered and the next primary holds %q", got)
			}
		})
	}
}

// Nothing was written since the last flush. The next flush asks the peers all
// the same: after they took B it is refused, r1 does not answer it alone.
func TestAFlushWithNothingNewAsksThePeers(t *testing.T) {
	v := serving(t, replication.DurabilitySyncQuorum)
	r1, r2, r3 := v.copies[0], v.copies[1], v.copies[2]
	if err := r1.backend.Sync(v.ctx); err != nil {
		t.Fatalf("fixture: a flush with nothing new is not answered under r1's own line: %v", err)
	}
	v.giveAll("r2", lineB, r2, r3)
	if err := r1.backend.Sync(v.ctx); err == nil {
		t.Fatal("r1 answered a flush with nothing new after its peers had taken the next line")
	}
}
