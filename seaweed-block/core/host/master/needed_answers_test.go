package master

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// quiet is how long a stream must send nothing to count as silent.
const quiet = time.Second

// line is what one subscriber is sent.
type line struct {
	t    *testing.T
	who  string
	sent chan string
}

func (m copiesMaster) subscribe(replica int) line {
	m.t.Helper()
	conn, err := grpc.NewClient(m.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		m.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	m.t.Cleanup(func() { cancel(); _ = conn.Close() })
	l := line{m.t, fmt.Sprintf("r%d", replica), make(chan string, 64)}
	stream, err := control.NewAssignmentServiceClient(conn).SubscribeAssignments(ctx, &control.SubscribeRequest{VolumeId: m.volume, ReplicaId: l.who, ServerId: fmt.Sprintf("s%d", replica)})
	if err != nil {
		m.t.Fatal(err)
	}
	go func() {
		for {
			fact, err := stream.Recv()
			if err != nil {
				return
			}
			got := fmt.Sprintf("%s@%d/%d", fact.ReplicaId, fact.Epoch, fact.EndpointVersion)
			for _, p := range fact.Peers {
				got += " " + p.ReplicaId
				if p.ReplicaId == "r2" && p.DataAddr != "127.0.0.1:20201" { // where s2 has it
					got += " at " + p.DataAddr
				}
			}
			l.sent <- got
		}
	}()
	return l
}

func (l line) gets(want string) {
	l.t.Helper()
	select {
	case got := <-l.sent:
		if got != want {
			l.t.Fatalf("%s is sent the line %q, want %q", l.who, got, want)
		}
	case <-time.After(5 * time.Second):
		l.t.Fatalf("%s is not sent the line %q", l.who, want)
	}
}

// last reads until want is sent, and fails if another line than one of the
// same generation comes before it.
func (l line) last(want string) {
	l.t.Helper()
	for end := time.After(5 * time.Second); ; {
		select {
		case got := <-l.sent:
			if got == want {
				return
			}
			if len(got) < 6 || got[:6] != want[:6] {
				l.t.Fatalf("%s is sent the line %q before %q", l.who, got, want)
			}
		case <-end:
			l.t.Fatalf("%s is not sent the line %q", l.who, want)
		}
	}
}

func (l line) silent(why string) {
	l.t.Helper()
	select {
	case got := <-l.sent:
		l.t.Fatalf("%s is sent the line %q: %s", l.who, got, why)
	case <-time.After(quiet):
	}
}

// The reports of the other replicas ran out between the mint of a line and
// its message. A primary asks for the answers of the peers that it is given,
// so with too few of them it acknowledges what too few replicas hold: with
// none, what it holds alone. It gets the line when enough are named, at the
// same generation; every other replica gets it at once.
func TestAPrimaryGetsNoLineThatNamesTooFewPeers(t *testing.T) {
	for _, c := range []struct {
		profile string
		copies  int
		few     []int // reported, and too few
		enough  []int // reported after them
		want    string
	}{
		{"sync_quorum", 3, nil, []int{3}, "r1@1/1 r3"},
		{"sync_all", 3, []int{2}, []int{3}, "r1@1/1 r2 r3"},
		{"sync_quorum", 2, nil, []int{2}, "r1@1/1 r2"},
		{"sync_all", 2, nil, []int{2}, "r1@1/1 r2"},
		{"sync-quorum", 5, []int{2, 3}, []int{4}, "r1@1/1 r2 r3 r4"},
		{"", 3, []int{2, 3}, nil, ""},
		{"quorum", 3, []int{2, 3}, nil, ""},
	} {
		t.Run(fmt.Sprintf("%s of %d", c.profile, c.copies), func(t *testing.T) {
			t.Parallel()
			m := newCopiesMaster(t, c.profile, c.copies, time.Minute)
			m.report(c.few...)
			primary, other := m.subscribe(1), m.subscribe(2)
			at := "r1@1/1"
			for _, i := range c.few {
				at += fmt.Sprintf(" r%d", i)
			}
			other.gets(at)
			primary.silent("it names too few peers")
			blocked := 0
			for _, e := range m.events.list("v") {
				if e.Type == "volume_blocked" && e.Reason == "too_few_replicas_reported" {
					blocked++
				}
			}
			if blocked != 1 {
				t.Errorf("the volume is shown as blocked %d times, want once", blocked)
			}
			if c.want == "" {
				return
			}
			m.report(c.enough...)
			primary.gets(c.want)
			m.subscribe(1).gets(c.want) // a stream that comes anew: the same line
			other.gets(c.want)
		})
	}
}

func TestALineThatNeedsNoPeerIsSentAtOnce(t *testing.T) {
	for _, c := range []struct {
		profile string
		copies  int
	}{{"sync_quorum", 1}, {"sync_all", 1}, {"", 1}, {"best_effort", 1}, {"best_effort", 3}} {
		t.Run(fmt.Sprintf("%s of %d", c.profile, c.copies), func(t *testing.T) {
			t.Parallel()
			newCopiesMaster(t, c.profile, c.copies, time.Minute).subscribe(1).gets("r1@1/1")
		})
	}
}

// A replica that reports and is in no placement is no peer: it would be
// counted as one, and a dead one would stop sync_all for good.
func TestAReplicaOutsideThePlacementIsNoPeer(t *testing.T) {
	t.Parallel()
	m := newCopiesMaster(t, "sync_all", 3, time.Minute)
	m.report(9, 2)
	primary := m.subscribe(1)
	primary.silent("r9 is not in the placement")
	m.report(3)
	primary.gets("r1@1/1 r2 r3")
}

func TestOnlyTheNewestWaitingLineIsSent(t *testing.T) {
	t.Parallel()
	m := newCopiesMaster(t, "sync_quorum", 3, time.Minute)
	primary, other := m.subscribe(1), m.subscribe(2)
	other.gets("r1@1/1")
	m.ask(authority.IntentRefreshEndpoint, 1, 1)
	other.gets("r1@1/2")
	primary.silent("it names no peer")
	m.report(2, 3)
	primary.last("r1@1/2 r2 r3")
}

// A line of a new endpoint waits too, and within a line that was sent no
// message takes a peer away: a replica that it no longer names takes itself
// for excluded.
func TestReportsThatRunOutAfterALineWasSent(t *testing.T) {
	t.Parallel()
	m := newCopiesMaster(t, "sync_quorum", 3, 2*time.Second)
	m.report(2, 3)
	primary, other := m.subscribe(1), m.subscribe(2)
	primary.gets("r1@1/1 r2 r3")
	other.gets("r1@1/1 r2 r3")
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	if err := waits.Poll(ctx, "both reports run out", 20*time.Millisecond, func(context.Context) (bool, error) {
		return len(m.obs.Store().ReplicaIDsForVolume("v")) == 0, nil
	}); err != nil {
		t.Fatal(err)
	}
	m.attest.wake("v")
	primary.silent("it names fewer peers than the one before")
	other.silent("it names fewer peers than the one before")
	m.ask(authority.IntentRefreshEndpoint, 1, 1)
	other.gets("r1@1/2")
	primary.silent("it names no peer")
	m.report(2)
	primary.gets("r1@1/2 r2")
}

// What a report lacks at first does not hold the line for good.
func TestAReportThatNamesNoAddressAtFirst(t *testing.T) {
	t.Parallel()
	m := newCopiesMaster(t, "sync_quorum", 2, time.Minute)
	m.reportFrom(2, 2, "", "")
	primary, other := m.subscribe(1), m.subscribe(2)
	other.gets("r1@1/1")
	primary.silent("it names no peer")
	m.report(2)
	primary.gets("r1@1/1 r2")
	other.gets("r1@1/1 r2")
}

// A report under a placed replica's name from a server on which it is not
// placed, also a later one than its own, gives no address and no vote.
func TestAReportFromAnotherServerIsNotTheReplica(t *testing.T) {
	t.Run("the replica is silent", func(t *testing.T) {
		t.Parallel()
		m := newCopiesMaster(t, "sync_quorum", 3, time.Minute)
		m.reportFrom(9, 2, "127.0.0.1:29901", "127.0.0.1:29902")
		primary, other := m.subscribe(1), m.subscribe(3)
		other.gets("r1@1/1")
		primary.silent("r2 on s9 is not the replica")
		m.report(2)
		primary.gets("r1@1/1 r2")
	})
	t.Run("the other report is later", func(t *testing.T) {
		t.Parallel()
		m := newCopiesMaster(t, "sync_quorum", 3, time.Minute)
		m.report(2)
		m.heartbeat(9, 2, "127.0.0.1:29901", "127.0.0.1:29902", time.Now().Add(time.Second))
		m.subscribe(1).gets("r1@1/1 r2")
	})
}

// A primary that is not one of the volume's placed replicas gets no line.
func TestAHolderOutsideThePlacementGetsNoLine(t *testing.T) {
	t.Parallel()
	m := newUnboundMaster(t, "sync_quorum", 3, time.Minute)
	m.place(2, 3, 4)
	m.ask(authority.IntentBind, 1, 0)
	waitAuthorityReplica(t, m.Publisher(), "v", "r1")
	m.report(1, 2, 3, 4)
	m.subscribe(2).gets("r1@1/1 r2 r3 r4")
	m.subscribe(1).silent("r1 is not in the placement")
}
