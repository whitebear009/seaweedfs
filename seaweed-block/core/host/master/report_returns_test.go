package master

import (
	"sync/atomic"
	"testing"
	"time"
)

// A replica's report runs out while its next one is on its way in. A message
// built in between leaves the replica out, so the next report wakes the
// streams whenever the old one had run out at the moment it was replaced,
// however often the clock was read before.
func TestAReportThatReplacesOneThatRanOutWakesTheStreams(t *testing.T) {
	t.Parallel()
	const window = time.Minute
	ranOut := 0
	for before := int32(0); before < 4; before++ {
		m := newCopiesMaster(t, "sync_quorum", 3, window)
		m.report(2)
		sent := time.Now() // not before that report was sent
		var readings atomic.Int32
		m.obs.SetNowForTest(func() time.Time {
			if readings.Add(1) <= before {
				return sent
			}
			return sent.Add(window + time.Second)
		})
		woken := m.attest.watch("v")
		m.reportAt(2, sent.Add(10*time.Second))
		if !m.obs.Store().Snapshot().LastIngest().After(sent.Add(window)) {
			continue // it was replaced while it counted
		}
		ranOut++
		select {
		case <-woken:
		default:
			t.Errorf("the clock was read %d times before the report ran out: no stream is woken", before)
		}
	}
	if ranOut == 0 {
		t.Fatal("no report ran out before it was replaced")
	}
}
