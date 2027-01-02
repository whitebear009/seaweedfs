package filer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

func TestLongPathNeedsItsDirectory(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	ctx := context.Background()
	dir := util.FullPath("/deep" + strings.Repeat("/a", maxPathForNewParents/2))
	create := func(entry *Entry, skipParents bool) error {
		return f.CreateEntry(ctx, entry, nil, false, false, nil, skipParents, f.MaxFilenameLength)
	}
	file := func(name string) *Entry { return &Entry{FullPath: dir.Child(name), Attr: Attr{Mode: 0o644}} }

	require.ErrorIs(t, create(file("child"), false), filer_pb.ErrEntryNameTooLong)
	_, err := f.ReplaceFileForRename(ctx, file("child"), f.MaxFilenameLength)
	require.ErrorIs(t, err, filer_pb.ErrEntryNameTooLong)
	require.ErrorIs(t, f.EnsureParentDirectories(ctx, file("child"), false), filer_pb.ErrEntryNameTooLong)
	for _, p := range []util.FullPath{file("child").FullPath, dir, "/deep"} {
		_, err := stub.FindEntry(ctx, p)
		require.ErrorIs(t, err, filer_pb.ErrNotFound, "nothing is left of a refused create")
	}

	// a directory made step by step, as a mount does, takes files
	require.NoError(t, create(&Entry{FullPath: dir, Attr: Attr{Mode: os.ModeDir | 0o755}}, true))
	require.NoError(t, create(file("child"), false))
	_, err = f.ReplaceFileForRename(ctx, file("child"), f.MaxFilenameLength)
	require.NoError(t, err)
}

// The caller takes ErrEntryNameTooLong to mean that nothing was stored.
func TestLongPathWithoutItsDirectoryIsNotWrittenOver(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	ctx := context.Background()
	p := util.FullPath("/deep" + strings.Repeat("/a", maxPathForNewParents/2)).Child("child")
	require.NoError(t, stub.InsertEntry(ctx, &Entry{FullPath: p, Attr: Attr{Mode: 0o644}, Content: []byte("old")}))

	err := f.CreateEntry(ctx, &Entry{FullPath: p, Attr: Attr{Mode: 0o644}, Content: []byte("new")}, nil, false, false, nil, false, f.MaxFilenameLength)
	require.ErrorIs(t, err, filer_pb.ErrEntryNameTooLong)
	stored, err := stub.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Equal(t, "old", string(stored.Content))
}

func TestLongestPathWithNewParents(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	ctx := context.Background()
	p := util.FullPath("/deep" + strings.Repeat("/a", (maxPathForNewParents-len("/deep"))/2))
	require.NoError(t, f.CreateEntry(ctx, &Entry{FullPath: p, Attr: Attr{Mode: 0o644}}, nil, false, false, nil, false, f.MaxFilenameLength))
	_, err := stub.FindEntry(ctx, "/deep/a/a")
	require.NoError(t, err)
}

type refusesDirectoriesStore struct {
	*stubFilerStore
}

func (s refusesDirectoriesStore) InsertEntry(ctx context.Context, entry *Entry) error {
	if entry.IsDirectory() {
		return errors.New("the store is busy")
	}
	return s.stubFilerStore.InsertEntry(ctx, entry)
}

// The write over the entry is stored, and its directory cannot be made.
func TestStoredWriteIsAnnouncedWithoutItsDirectory(t *testing.T) {
	for _, suppressed := range []bool{false, true} {
		t.Run(fmt.Sprintf("suppressed=%v", suppressed), func(t *testing.T) {
			f, stub := newTestFilerWithStubStore(t)
			f.Store = NewFilerStoreWrapper(refusesDirectoriesStore{stub})
			file := func(fileId string) *Entry {
				return &Entry{FullPath: "/dir/f", Attr: Attr{Mode: 0o644}, Chunks: []*filer_pb.FileChunk{{FileId: fileId, Size: 1, ModifiedTsNs: 1}}}
			}
			require.NoError(t, stub.InsertEntry(context.Background(), file("3,01637037d6")))

			ctx, sink := WithMetadataEventSink(context.Background())
			if suppressed {
				ctx = WithReplacedChunksKept(WithSuppressedMetadataEvents(ctx))
			}
			require.ErrorContains(t, f.CreateEntry(ctx, file("4,01637037d6"), nil, false, false, nil, false, f.MaxFilenameLength), "busy")

			require.Empty(t, f.metaLogInflight.stamped, "a stamp is left in flight")
			if suppressed {
				require.Nil(t, sink.Last())
				require.Empty(t, f.pendingDeletions)
				return
			}
			require.NotNil(t, sink.Last(), "the change is not announced")
			event := sink.Last().GetEventNotification()
			require.Equal(t, "3,01637037d6", event.GetOldEntry().GetChunks()[0].GetFileIdString())
			require.Equal(t, "4,01637037d6", event.GetNewEntry().GetChunks()[0].GetFileIdString())
			require.Contains(t, f.pendingDeletions, "3,01637037d6")
			require.Len(t, f.pendingDeletions, 1)
		})
	}
}
