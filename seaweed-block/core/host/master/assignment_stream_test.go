package master

import (
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
)

type sentLines struct {
	control.AssignmentService_SubscribeAssignmentsServer
	sent []string
}

func (s *sentLines) Send(fact *control.AssignmentFact) error {
	s.sent = append(s.sent, fmt.Sprintf("%s@%d/%d", fact.ReplicaId, fact.Epoch, fact.EndpointVersion))
	return nil
}

// The wake of a line that waits meets a newer one that is published and not
// yet delivered to the stream: the old one is not sent any more.
func TestALineThatWaitedIsNotSentAfterItsSuccessor(t *testing.T) {
	t.Parallel()
	m := newCopiesMaster(t, "sync_quorum", 3, time.Minute)
	old, ok := m.Publisher().LastPublished("v", "r1")
	if !ok {
		t.Fatal("no line of r1")
	}
	stream := &sentLines{}
	l := &lineSender{s: newServices(m.Host), self: "r1", stream: stream, line: &old}
	if err := l.send(); err != nil || !l.waits {
		t.Fatalf("the line that names no peer does not wait: %v", err)
	}
	m.report(1, 2, 3)
	m.ask(authority.IntentReassign, 2, 0)
	waitAuthorityReplica(t, m.Publisher(), "v", "r2")
	if err := l.send(); err != nil || len(stream.sent) != 0 {
		t.Fatalf("sent %v after the line of r2 (%v)", stream.sent, err)
	}
}
