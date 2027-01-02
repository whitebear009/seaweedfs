package lifecycle

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// ErrMembersFixed refuses other replicas for a volume that has a line.
var ErrMembersFixed = errors.New("lifecycle: the replicas of a volume with an authority line do not change")

// LineState is what the authority store knows of a volume's line.
type LineState int

const (
	NoLine      LineState = iota
	LineUnknown           // its record could not be read
	HasLine
)

// SetLineState installs the reader of a volume's line before serving. It is
// called under the writer mutex: it takes no lock that is held around a
// write to this store, and does not reenter it.
func (s *PlacementIntentStore) SetLineState(read func(volumeID string) LineState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lineState = read
}

// CheckMembers refuses what ApplyPlan and ImportPlans would refuse of plans
// for their replicas (INV-PLACEMENT-MEMBERS-FIXED-001). It writes nothing.
func (s *PlacementIntentStore) CheckMembers(plans []PlacementPlan) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, plan := range plans {
		intent, err := placementIntentFromPlan(plan)
		if err != nil {
			return fmt.Errorf("lifecycle: placement intent %s: %w", plan.VolumeID, err)
		}
		if err := s.checkMembersLocked(intent); err != nil {
			return err
		}
	}
	return nil
}

func (s *PlacementIntentStore) checkMembersLocked(next PlacementIntent) error {
	if s.lineState == nil {
		return nil
	}
	line := s.lineState(next.VolumeID)
	if line == NoLine {
		return nil
	}
	old, known := s.records[next.VolumeID]
	if !known {
		if line == LineUnknown {
			return fmt.Errorf("volume %s has an authority record that cannot be read and no record of its replicas: %w", next.VolumeID, ErrMembersFixed)
		}
		if len(next.Slots) == 1 {
			return nil // it counts no other
		}
		return fmt.Errorf("volume %s has an authority line and no record of its replicas: %w", next.VolumeID, ErrMembersFixed)
	}
	if len(old.Slots) == 1 && len(next.Slots) == 1 {
		return nil // one copy is moved, it counts no other
	}
	if was, now := members(old), members(next); !slices.Equal(was, now) {
		return fmt.Errorf("volume %s is on %s, not on %s: %w", next.VolumeID, strings.Join(was, ", "), strings.Join(now, ", "), ErrMembersFixed)
	}
	return nil
}

// members is every replica with its server, in one order.
func members(p PlacementIntent) []string {
	out := make([]string, 0, len(p.Slots))
	for _, slot := range p.Slots {
		out = append(out, fmt.Sprintf("%q/%q", slot.ServerID, slot.ReplicaID))
	}
	slices.Sort(out)
	return out
}
