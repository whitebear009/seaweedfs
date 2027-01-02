package weed_server

import (
	"context"
	"math/rand"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ec.decode mounts the shards again and deletes the decoded volume if a step
// after the decode fails. The shards then serve reads and decode once more.
func TestVolumeEcShardsToVolumeKeepsTheLayoutOfTheShards(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		dataShards, parityShards int
		onlyInSidecar            bool // the .vif does not record the layout
	}{
		{"10+4", 10, 4, false},
		{"4+2", 4, 2, false},
		{"4+2 in the .ecsum only", 4, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
				[]string{dir}, []int32{100}, []util.MinFreeSpace{{}}, "",
				storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
			done := make(chan struct{})
			go func() {
				for {
					select {
					case <-store.NewVolumesChan:
					case <-store.NewEcShardsChan:
					case <-store.DeletedVolumesChan:
					case <-store.DeletedEcShardsChan:
					case <-store.StateUpdateChan:
					case <-done:
						return
					}
				}
			}()
			t.Cleanup(func() {
				store.Close()
				close(done)
			})
			st, err := storage.NewState(t.TempDir())
			require.NoError(t, err)
			store.State = st
			vs := &VolumeServer{store: store, needleMapKind: storage.NeedleMapInMemory}

			vid, collection := needle.VolumeId(43), ""
			v, err := storage.NewVolume(dir, dir, collection, vid, storage.NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			require.NoError(t, err)
			v.Close()
			require.NoError(t, store.MountVolume(vid, &collection))
			data := map[uint64][]byte{}
			for id := uint64(1); id <= 20; id++ {
				data[id] = make([]byte, 300_000)
				rand.New(rand.NewSource(int64(id))).Read(data[id])
				n := &needle.Needle{Id: types.Uint64ToNeedleId(id), Cookie: 0x1234, Data: data[id], Checksum: needle.NewCRC(data[id])}
				_, err = store.WriteVolumeNeedle(vid, n, false, true)
				require.NoError(t, err)
			}
			require.NoError(t, store.UnmountVolume(vid))

			base := storage.VolumeFileName(dir, collection, int(vid))
			datStat, err := os.Stat(base + ".dat")
			require.NoError(t, err)
			ecCtx := erasure_coding.NewDefaultECContext(collection, vid)
			ecCtx.DataShards, ecCtx.ParityShards = tc.dataShards, tc.parityShards
			prot, err := erasure_coding.WriteEcFiles(base, ecCtx)
			require.NoError(t, err)
			sidecar := erasure_coding.BitrotSidecarPath(base, 0)
			require.NoError(t, erasure_coding.SaveBitrotSidecar(sidecar, prot))
			require.NoError(t, erasure_coding.WriteSortedFileFromIdx(base, ".ecx"))
			require.NoError(t, os.WriteFile(base+".ecj", nil, 0o644))
			encoded := &volume_server_pb.VolumeInfo{
				Version:     uint32(needle.GetCurrentVersion()),
				DatFileSize: datStat.Size(),
			}
			if !tc.onlyInSidecar {
				encoded.EcShardConfig = prot.EcShardConfig
			}
			require.NoError(t, volume_info.SaveVolumeInfo(base+".vif", encoded))
			require.NoError(t, os.Remove(base+".dat"))
			require.NoError(t, os.Remove(base+".idx"))
			mountShards := func() {
				for shardId := range ecCtx.Total() {
					require.NoError(t, store.MountEcShards(collection, vid, erasure_coding.ShardId(shardId), ""))
				}
			}
			mountShards()
			// the decoded .dat ends before the last needle
			require.NoError(t, mustFindEcVolume(t, store, vid).DeleteNeedleFromEcx(20))
			delete(data, 20)

			for attempt := range 2 {
				_, err = vs.VolumeEcShardsToVolume(context.Background(), &volume_server_pb.VolumeEcShardsToVolumeRequest{VolumeId: uint32(vid), Collection: collection})
				require.NoError(t, err, "decode %d", attempt)
				require.NoError(t, store.MountVolume(vid, &collection))
				for id := range data {
					n := &needle.Needle{Id: types.Uint64ToNeedleId(id), Cookie: 0x1234}
					_, err := store.ReadVolumeNeedle(vid, n, nil, nil)
					require.NoError(t, err, "needle %d", id)
					require.Equal(t, needle.NewCRC(data[id]), needle.NewCRC(n.Data), "needle %d", id)
				}

				for shardId := range ecCtx.Total() {
					require.NoError(t, store.UnmountEcShards(vid, erasure_coding.ShardId(shardId), 0))
				}
				mountShards()
				require.NoError(t, store.DeleteVolume(vid, false, false, true))

				ev := mustFindEcVolume(t, store, vid)
				require.Equal(t, ecCtx.String(), ev.ECContext.String())
				require.Equal(t, ecCtx.BlockSize, ev.ECContext.BlockSize)
				require.Equal(t, encoded.DatFileSize, ev.DatFileSize())
				for id := range data {
					n := &needle.Needle{Id: types.Uint64ToNeedleId(id), Cookie: 0x1234}
					_, err := store.ReadEcShardNeedle(vid, n, nil)
					require.NoError(t, err, "needle %d", id)
					require.Equal(t, needle.NewCRC(data[id]), needle.NewCRC(n.Data), "needle %d", id)
				}
				require.FileExists(t, sidecar)
			}

			_, err = vs.VolumeEcShardsToVolume(context.Background(), &volume_server_pb.VolumeEcShardsToVolumeRequest{VolumeId: uint32(vid), Collection: collection})
			require.NoError(t, err)
			for shardId := range ecCtx.Total() {
				require.NoError(t, store.UnmountEcShards(vid, erasure_coding.ShardId(shardId), 0))
				_, err = vs.VolumeEcShardsDelete(context.Background(), &volume_server_pb.VolumeEcShardsDeleteRequest{VolumeId: uint32(vid), Collection: collection, ShardIds: []uint32{uint32(shardId)}})
				require.NoError(t, err)
			}
			require.NoFileExists(t, sidecar)
		})
	}
}

func mustFindEcVolume(t *testing.T, store *storage.Store, vid needle.VolumeId) *erasure_coding.EcVolume {
	t.Helper()
	ev, found := store.FindEcVolume(vid)
	require.True(t, found)
	return ev
}
