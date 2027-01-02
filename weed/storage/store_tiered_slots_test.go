package storage

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

func addTestVolumes(t *testing.T, s *Store, vids ...needle.VolumeId) {
	t.Helper()
	for _, vid := range vids {
		if err := s.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
			t.Fatalf("volume %d: %v", vid, err)
		}
	}
}

// The master gives a server another volume for each one whose .dat is in a remote tier. The
// server has to take it.
func TestTieredVolumesLeaveTheirSlots(t *testing.T) {
	s, location, _ := newHeadroomStore(t, 1024*testMiB, 0)
	location.MaxVolumeCount = 2
	requireFree := func(volumes int32) {
		t.Helper()
		if free := ecFreeShardCount(location, 10); free != volumes*10 {
			t.Errorf("there is room for %d shards, want %d", free, volumes*10)
		}
		if found := s.FindFreeLocation(nil) != nil; found != (volumes > 0) {
			t.Errorf("FindFreeLocation found a location: %v, with %d free slots", found, volumes)
		}
		if found := s.hasFreeDiskLocation(location); found != (volumes > 0) {
			t.Errorf("another volume fits: %v, with %d free slots", found, volumes)
		}
	}
	addTestVolumes(t, s, 1, 2)
	requireFree(0)

	s.findVolume(1).hasRemoteFile.Store(true)
	requireFree(1)
	addTestVolumes(t, s, 3)
	requireFree(0)

	location.MaxVolumeCount = 0 // no limit: the disk with the fewest local volumes goes first
	if free := ecFreeShardCount(location, 10); free != 1<<30-2*10 {
		t.Errorf("without a limit, there is room for %d shards", free)
	}
	location.MaxVolumeCount = 2

	// a copy gets the slot of the volume that it replaces, if that has one
	if s.FindFreeLocation(nil, 2) == nil {
		t.Error("the slot of a local volume is not that of its replacement")
	}
	if s.FindFreeLocation(nil, 1) != nil {
		t.Error("a volume in a remote tier has a slot to give")
	}
}

// Without -max, the limit is what the disk has room for. The master adds the volumes in a
// remote tier to it, so they must not be in there already.
func TestLimitByDiskSizeIsWithoutTieredVolumes(t *testing.T) {
	const volumeSize = 1024 * testMiB // a file system can take some MiB for an empty file
	s, location, _ := newHeadroomStore(t, 9*volumeSize+volumeSize/2, 0)
	location.MaxVolumeCount = 3
	addTestVolumes(t, s, 1, 2, 3)
	s.SetVolumeSizeLimit(volumeSize)

	for _, tiered := range []needle.VolumeId{0, 1, 2} {
		if tiered > 0 {
			v := s.findVolume(tiered)
			v.hasRemoteFile.Store(true)
			v.noWriteOrDelete = true
		}
		s.MaybeAdjustVolumeMax()
		if location.MaxVolumeCount != 9 {
			t.Errorf("with %d volumes in a remote tier, there is room for %d, want 9", tiered, location.MaxVolumeCount)
		}
	}
}
