package page_writer

import (
	"io"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

const holdTestChunkSize = 2 * 1024 * 1024

// uploadHeld seals a chunk at each index while a read holds them, and returns
// once their uploads are done.
func uploadHeld(t *testing.T, up *UploadPipeline, indexes ...LogicChunkIndex) []*gatedChunk {
	t.Helper()
	chunks := make([]*gatedChunk, len(indexes))
	up.chunksLock.Lock()
	for i, index := range indexes {
		chunks[i] = newGatedChunk()
		close(chunks[i].gate)
		up.moveToSealed(chunks[i], index)
	}
	up.chunksLock.Unlock()
	up.FlushAll()
	for i, c := range chunks {
		if c.freeCount.Load() != 0 {
			t.Fatalf("chunk %d was freed during the read", i)
		}
	}
	return chunks
}

// executorIdle checks that all n slots of the executor are free. A mount
// shares one executor between all of its files.
func executorIdle(t *testing.T, executor *util.LimitedConcurrentExecutor, n int) {
	t.Helper()
	started, release := make(chan struct{}, n), make(chan struct{})
	defer close(release)
	for i := 0; i < n; i++ {
		go executor.Execute(func() {
			started <- struct{}{}
			<-release
		})
	}
	for i := 0; i < n; i++ {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatalf("only %d of the executor's %d slots are free", i, n)
		}
	}
}

// A chunk whose upload finishes while reads hold it stays until the last of
// them ends, whether or not that one got to its dirty pages, and is gone then.
// The upload keeps no executor slot meanwhile.
func TestStoredChunkGoesWithTheLastRead(t *testing.T) {
	for name, readsDirtyPages := range map[string]bool{
		"read that ended before its dirty-page pass": false,
		"read that reached its dirty-page pass":      true,
	} {
		t.Run(name, func(t *testing.T) {
			executor := util.NewLimitedConcurrentExecutor(1)
			up := NewUploadPipeline(executor, holdTestChunkSize, nil, 16, "", nil)

			up.LockForRead(0, 4096)
			up.LockForRead(0, 4096)
			chunk := uploadHeld(t, up, 0)[0]
			executorIdle(t, executor, 1)
			up.UnlockForRead(0, 4096)
			if chunk.freeCount.Load() != 0 {
				t.Fatal("the chunk was freed before the last read ended")
			}
			if readsDirtyPages {
				up.MaybeReadDataAt(make([]byte, 4096), 0, 0)
			}
			up.UnlockForRead(0, 4096)
			if sealedAt0(up) != 0 || chunk.freeCount.Load() != 1 {
				t.Errorf("%d chunks are left, and it was freed %d times", sealedAt0(up), chunk.freeCount.Load())
			}
		})
	}
}

// A read across a chunk boundary holds both chunks.
func TestReadAcrossChunksReleasesBoth(t *testing.T) {
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(2), holdTestChunkSize, nil, 16, "", nil)
	start, stop := int64(holdTestChunkSize-4096), int64(holdTestChunkSize+4096)
	up.LockForRead(start, stop)
	chunks := uploadHeld(t, up, 0, 1)
	up.UnlockForRead(start, stop)
	for i, c := range chunks {
		if got := c.freeCount.Load(); got != 1 {
			t.Errorf("chunk %d was freed %d times after the read, want 1", i, got)
		}
	}
}

// A flush may move what it has stored to another place in the file. A read
// after it must not find the bytes where they were written.
func TestNothingStoredIsReadAfterAFlush(t *testing.T) {
	save := func(reader io.Reader, _ int64, _ int64, _ int64, cleanupFn func()) {
		io.Copy(io.Discard, reader)
		cleanupFn()
	}
	up := NewUploadPipeline(util.NewLimitedConcurrentExecutor(4), holdTestChunkSize, save, 16, t.TempDir(), nil)
	defer up.Shutdown()
	for i := range 2000 {
		if _, err := up.SaveDataAt([]byte("written"), 0, true, int64(i+1)); err != nil {
			t.Fatal(err)
		}
		up.FlushAll()
		if maxStop, err := up.MaybeReadDataAt(make([]byte, 7), 0, 0); err != nil || maxStop != 0 {
			t.Fatalf("flush %d: a read finds the pages up to %d (%v)", i, maxStop, err)
		}
	}
}
