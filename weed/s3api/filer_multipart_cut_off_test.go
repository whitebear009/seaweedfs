package s3api

import (
	"context"
	"fmt"
	"maps"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (c storeChange) String() string {
	switch {
	case c.children:
		return "delete the rows of " + string(c.path)
	case c.value == nil:
		return "delete " + string(c.path)
	}
	return "write " + string(c.path)
}

// restore has the store hold the rows after commits, and no others.
func (f *faultLevelDBStore) restore(t *testing.T, commits [][]storeChange) {
	t.Helper()
	ctx := context.Background()
	for _, change := range slices.Concat(f.commits...) {
		if err := f.LevelDB2Store.DeleteEntry(ctx, change.path); err != nil {
			t.Fatal(err)
		}
	}
	rows := map[util.FullPath][]byte{}
	for _, change := range slices.Concat(commits...) {
		switch {
		case change.children:
			maps.DeleteFunc(rows, func(path util.FullPath, _ []byte) bool {
				dir, _ := path.DirAndName()
				return dir == string(change.path)
			})
		case change.value == nil:
			delete(rows, change.path)
		default:
			rows[change.path] = change.value
		}
	}
	for path, value := range rows {
		entry := &filer.Entry{FullPath: path}
		if err := entry.DecodeAttributesAndChunks(value); err != nil {
			t.Fatal(err)
		}
		if err := f.LevelDB2Store.InsertEntry(ctx, entry); err != nil {
			t.Fatal(err)
		}
	}
	f.commits = slices.Clone(commits)
}

const supersededPartFid = "3,00637037d6"

// cutOffCompletion has the upload u1 of bkt/a.bin, and the commits of a filer that completed it.
type cutOffCompletion struct {
	t         *testing.T
	s3a       *S3ApiServer
	store     *faultLevelDBStore
	volume    *fakeVolumeServer
	versions  util.FullPath // the directory
	upload    util.FullPath
	staged    [][]storeChange // the upload
	commits   [][]storeChange
	untouched int // how many of commits are from before the completion
	parts     *CompleteMultipartUpload
}

func newCutOffCompletion(t *testing.T, versioning string) *cutOffCompletion {
	s3a, store, volume := newRealOwnerCompleteTestServerOf(t, "bkt", versioning)
	c := &cutOffCompletion{t: t, s3a: s3a, store: store, volume: volume,
		versions: "/buckets/bkt/a.bin" + s3_constants.VersionsFolder, upload: "/buckets/bkt/.uploads/u1"}
	c.insert(&filer.Entry{
		FullPath: c.upload.Child("0001_old.part"),
		Attr:     filer.Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(5, 0), Crtime: time.Unix(5, 0)},
		Chunks:   []*filer_pb.FileChunk{{FileId: supersededPartFid, Size: 11, ModifiedTsNs: 5}},
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")},
	})
	c.staged = slices.Clone(store.commits)
	_, c.parts = completionOfU1()
	return c
}

// run completes the upload over what was there before, and then runs check on what is stored
// when the filer is killed after each of its commits.
func (c *cutOffCompletion) run(t *testing.T, before []*filer.Entry, check func(t *testing.T)) {
	c.t = t
	c.store.restore(t, c.staged)
	c.insert(before...)
	c.untouched = len(c.store.commits)
	if _, code := c.complete(); code != s3err.ErrNone {
		t.Fatalf("completion = %v", code)
	}
	c.commits = slices.Clone(c.store.commits)
	for n := c.untouched; n <= len(c.commits); n++ {
		var done []string
		for _, changes := range c.commits[c.untouched:n] {
			done = append(done, fmt.Sprint(changes))
		}
		t.Run(fmt.Sprintf("after %d commits", n-c.untouched), func(t *testing.T) {
			c.t = t
			defer func() {
				if t.Failed() {
					t.Logf("stored before: %s", strings.Join(done, ", "))
				}
			}()
			c.store.restore(t, c.commits[:n])
			check(t)
		})
	}
}

func (c *cutOffCompletion) insert(entries ...*filer.Entry) {
	c.t.Helper()
	for _, entry := range entries {
		if err := c.store.InsertEntry(context.Background(), entry); err != nil {
			c.t.Fatal(err)
		}
	}
}

func (c *cutOffCompletion) complete() (*CompleteMultipartUploadResult, s3err.ErrorCode) {
	return c.completeWith(c.parts)
}

func (c *cutOffCompletion) completeWith(parts *CompleteMultipartUpload) (*CompleteMultipartUploadResult, s3err.ErrorCode) {
	input, _ := completionOfU1()
	input.Bucket = aws.String("bkt")
	return c.s3a.completeMultipartUpload(httptest.NewRequest("POST", "/bkt/a.bin?uploadId=u1", nil), input, parts)
}

func (c *cutOffCompletion) find(path util.FullPath) *filer.Entry {
	c.t.Helper()
	entry, err := c.store.FindEntry(context.Background(), path)
	if err != nil && err != filer_pb.ErrNotFound {
		c.t.Fatal(err)
	}
	return entry
}

// latest returns the name of the file that the directory of the versions names.
func (c *cutOffCompletion) latest() string {
	c.t.Helper()
	folder := c.find(c.versions)
	if folder == nil {
		return ""
	}
	return string(folder.Extended[s3_constants.ExtLatestVersionFileNameKey])
}

// ofUpload returns the versions that are stored, and which of them are the upload's.
func (c *cutOffCompletion) ofUpload() (all, ofUpload []string) {
	c.t.Helper()
	if _, err := c.store.ListDirectoryEntries(context.Background(), c.versions, "", false, 100, func(entry *filer.Entry) (bool, error) {
		all = append(all, entry.Name())
		if string(entry.Extended[s3_constants.SeaweedFSUploadId]) == "u1" {
			ofUpload = append(ofUpload, entry.Name())
		}
		return true, nil
	}); err != nil {
		c.t.Fatal(err)
	}
	return all, ofUpload
}

// storedVersionOf returns a version of a.bin, and the directory that names it as the latest.
func storedVersionOf(id string) []*filer.Entry {
	now := time.Now()
	return []*filer.Entry{{
		FullPath: "/buckets/bkt/a.bin" + s3_constants.VersionsFolder,
		Attr:     filer.Attr{Mode: os.ModeDir | 0755, Mtime: now, Crtime: now},
		Extended: map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte(id), s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + id)},
	}, {
		FullPath: util.FullPath("/buckets/bkt/a.bin" + s3_constants.VersionsFolder + "/v_" + id),
		Attr:     filer.Attr{Mode: 0644, Mtime: now, Crtime: now},
		Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)},
	}}
}

// storedNullVersionOf returns what a PUT leaves while versioning is suspended.
func storedNullVersionOf(mtime time.Time, commitTsNs int64) []*filer.Entry {
	return []*filer.Entry{{
		FullPath: "/buckets/bkt/a.bin" + s3_constants.VersionsFolder,
		Attr:     filer.Attr{Mode: os.ModeDir | 0755, Mtime: mtime, Crtime: mtime},
		Extended: map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")},
	}, {
		FullPath:   "/buckets/bkt/a.bin",
		Attr:       filer.Attr{Mode: 0644, Mtime: mtime, Crtime: mtime},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
		CommitTsNs: commitTsNs,
	}}
}

// storedNullMarkerOf returns what a DELETE leaves while versioning is suspended.
func storedNullMarkerOf(mtime time.Time, commitTsNs int64) []*filer.Entry {
	return []*filer.Entry{{
		FullPath: "/buckets/bkt/a.bin" + s3_constants.VersionsFolder,
		Attr:     filer.Attr{Mode: os.ModeDir | 0755, Mtime: mtime, Crtime: mtime},
		Extended: map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte("null"), s3_constants.ExtLatestVersionFileNameKey: []byte("v_null"),
			s3_constants.ExtLatestVersionIsDeleteMarker: []byte("true")},
	}, {
		FullPath:   "/buckets/bkt/a.bin" + s3_constants.VersionsFolder + "/v_null",
		Attr:       filer.Attr{Mode: 0644, Mtime: mtime, Crtime: mtime},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true")},
		CommitTsNs: commitTsNs,
	}}
}

// A filer that is killed while it completes an upload leaves what it has committed until then.
// The client asks again, and the object is there, whatever that is.
func TestCompletionThatWasCutOffIsFinished(t *testing.T) {
	object := []*filer.Entry{{FullPath: "/buckets/bkt/a.bin", Attr: filer.Attr{Mode: 0644, Mtime: time.Now(), Crtime: time.Now()}}}
	version, versionOfOldFormat := storedVersionOf(generateVersionId(true)), storedVersionOf(generateVersionId(false))
	nullVersion, nullMarker := storedNullVersionOf(time.Now().Add(-time.Minute), 1), storedNullMarkerOf(time.Now().Add(-time.Minute), 1)
	for versioning, before := range map[string]map[string][]*filer.Entry{
		"": {"no object": nil, "object": object},
		s3_constants.VersioningEnabled: {"no object": nil, "object": object, "version": version, "version of old format": versionOfOldFormat,
			"null version": nullVersion, "delete marker as null version": nullMarker},
		s3_constants.VersioningSuspended: {"no object": nil, "object": object, "version": version},
	} {
		t.Run(fmt.Sprintf("versioning %q", versioning), func(t *testing.T) {
			c := newCutOffCompletion(t, versioning)
			for name, before := range before {
				t.Run("over "+name, func(t *testing.T) {
					c.run(t, before, func(t *testing.T) { checkCutOffCompletion(t, c, versioning) })
				})
			}
			if slices.Contains(c.volume.deleted(), requestedPartFid) {
				t.Errorf("the data of the object is deleted: %v", c.volume.deleted())
			}
		})
	}
}

func checkCutOffCompletion(t *testing.T, c *cutOffCompletion, versioning string) {
	latestBefore := c.latest()
	output, code := c.complete()
	if code != s3err.ErrNone {
		t.Fatalf("the completion that is sent again = %v", s3err.GetAPIError(code).Code)
	}
	current, err := c.s3a.resolveObjectEntry("bkt", "a.bin", "")
	if err != nil || string(current.Extended[s3_constants.SeaweedFSUploadId]) != "u1" || len(current.GetChunks()) != 1 || current.Chunks[0].GetFileIdString() != requestedPartFid {
		t.Fatalf("the object is %v, %v", current, err)
	}
	if c.find(c.upload) != nil {
		t.Error("the upload is still there")
	}
	if versioning != s3_constants.VersioningEnabled {
		return
	}
	if got := aws.StringValue(output.VersionId); got == "" || got != versionIdFromEntry(current) {
		t.Errorf("answered version %q, the latest one is %q", got, versionIdFromEntry(current))
	}
	if got := c.latest(); got != current.Name {
		t.Errorf("the directory of the versions names %q, want %q", got, current.Name)
	}
	if all, ofUpload := c.ofUpload(); !slices.Equal(ofUpload, []string{current.Name}) {
		t.Errorf("the versions are %v, of the upload %v; want one of it", all, ofUpload)
	}
	if latestBefore != "" && latestBefore != current.Name && len(c.find(c.versions.Child(latestBefore)).Extended[s3_constants.ExtNoncurrentSinceNsKey]) == 0 {
		t.Error("the version that was the latest does not tell since when it is not")
	}
}

// What was written or deleted after the completion was cut off stays the latest. The upload is
// finished all the same as long as it is there.
func TestCompletionThatWasCutOffKeepsWhatCameLater(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	newVersion := func(inverted bool) func(*filer.Entry) []*filer.Entry {
		return func(*filer.Entry) []*filer.Entry { return storedVersionOf(generateVersionId(inverted)) }
	}
	for name, tc := range map[string]struct {
		inverted bool
		later    func(cutOff *filer.Entry) []*filer.Entry
	}{
		"version":               {true, newVersion(true)},
		"version of old format": {false, newVersion(false)},
		"null version": {true, func(cutOff *filer.Entry) []*filer.Entry {
			return storedNullVersionOf(cutOff.Mtime.Add(time.Second), cutOff.CommitTsNs-1)
		}},
		"null version in the same second": {true, func(cutOff *filer.Entry) []*filer.Entry {
			return storedNullVersionOf(cutOff.Mtime, cutOff.CommitTsNs+1)
		}},
		"delete marker as null version": {true, func(cutOff *filer.Entry) []*filer.Entry {
			return storedNullMarkerOf(cutOff.Mtime.Add(time.Second), cutOff.CommitTsNs-1)
		}},
		"delete marker as null version in the same second": {true, func(cutOff *filer.Entry) []*filer.Entry {
			return storedNullMarkerOf(cutOff.Mtime, cutOff.CommitTsNs+1)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			c.run(t, storedVersionOf(generateVersionId(tc.inverted)), func(t *testing.T) {
				_, cutOff := c.ofUpload()
				if len(cutOff) == 0 {
					return
				}
				hadUpload := c.find(c.upload) != nil
				c.insert(tc.later(c.find(c.versions.Child(cutOff[0])))...)
				latest, folder := c.latest(), c.find(c.versions)

				output, code := c.complete()
				if c.find(c.upload) != nil {
					t.Error("the upload is still there")
				}
				if _, ofUpload := c.ofUpload(); !slices.Equal(ofUpload, cutOff) {
					t.Errorf("the versions of the upload are %v, want %v", ofUpload, cutOff)
				}
				if got := c.latest(); got != latest || !maps.EqualFunc(c.find(c.versions).Extended, folder.Extended, slices.Equal) {
					t.Errorf("the latest version is %q, want the later one %q", got, latest)
				}
				if !hadUpload {
					if code != s3err.ErrNoSuchUpload {
						t.Errorf("completion = %v, want NoSuchUpload", code)
					}
				} else if code != s3err.ErrNone || "v_"+aws.StringValue(output.VersionId) != cutOff[0] {
					t.Errorf("completion = %v, %v; want version %q", code, output, cutOff[0])
				}
			})
		})
	}
}

// A completion that was answered is sent again after a null version replaced its version within
// the same second. The version got its later stamp when it was marked noncurrent.
func TestCompletionSentAgainKeepsNullVersionThatReplacedIt(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	for name, write := range map[string]func(t *testing.T, mtime int64){
		"null version": func(t *testing.T, mtime int64) {
			null := &filer_pb.Entry{Name: "a.bin", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Mtime: mtime, Crtime: mtime},
				Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}}
			if _, err := patchAnswer(c.s3a.objectTxnOnFiler(t.Context(), c.s3a.objectWriteOwner("bkt", "a.bin"), &filer_pb.ObjectTransactionRequest{
				LockKey:   "/buckets/bkt/a.bin",
				RouteKey:  c.s3a.objectRouteKey("bkt", "a.bin"),
				Mutations: append([]*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_PUT, Directory: "/buckets/bkt", Entry: null}}, c.s3a.suspendedNullFinalize("bkt", "a.bin")...),
			})); err != nil {
				t.Fatal(err)
			}
		},
		"delete marker": func(t *testing.T, mtime int64) {
			if _, code, settled := c.s3a.routedSuspendedDelete(t.Context(), c.s3a.objectWriteOwner("bkt", "a.bin"), "bkt", "a.bin", false, false, nil); code != s3err.ErrNone || !settled {
				t.Fatalf("delete = %v, settled %v", code, settled)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			c.t = t
			c.store.restore(t, c.staged)
			if _, code := c.complete(); code != s3err.ErrNone {
				t.Fatalf("completion = %v", code)
			}
			_, ofUpload := c.ofUpload()
			write(t, c.find(c.versions.Child(ofUpload[0])).Mtime.Unix())
			folder := c.find(c.versions)
			if c.latest() == ofUpload[0] || len(c.find(c.versions.Child(ofUpload[0])).Extended[s3_constants.ExtNoncurrentSinceNsKey]) == 0 {
				t.Fatalf("the version was not replaced: %v", folder.Extended)
			}

			if _, code := c.complete(); code != s3err.ErrNoSuchUpload {
				t.Errorf("completion = %v, want NoSuchUpload", code)
			}
			if got := c.find(c.versions); !maps.EqualFunc(got.Extended, folder.Extended, slices.Equal) {
				t.Errorf("the null version is not the latest any more: %v", got.Extended)
			}
		})
	}
}

// Something is written to the key while the completion that was cut off is finished.
func TestCompletionThatWasCutOffKeepsWhatComesMeanwhile(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	for lookup := 1; lookup <= 3; lookup++ { // of the directory of the versions, before the transaction
		t.Run(fmt.Sprintf("at lookup %d", lookup), func(t *testing.T) {
			c.run(t, storedVersionOf(generateVersionId(true)), func(t *testing.T) {
				_, cutOff := c.ofUpload()
				if len(cutOff) == 0 || c.find(c.upload) == nil {
					return
				}
				version, lookups := c.find(c.versions.Child(cutOff[0])), 0
				c.store.afterFind = func(path util.FullPath) {
					if path != c.versions {
						return
					}
					if lookups++; lookups == lookup {
						c.insert(storedNullVersionOf(version.Mtime.Add(time.Second), version.CommitTsNs+1)...)
					}
				}
				defer func() { c.store.afterFind = nil }()

				output, code := c.complete()
				if lookups < lookup {
					t.Fatalf("the directory was looked up %d times", lookups)
				}
				if code != s3err.ErrNone || "v_"+aws.StringValue(output.VersionId) != cutOff[0] {
					t.Errorf("completion = %v, %v; want version %q", code, output, cutOff[0])
				}
				if folder := c.find(c.versions); string(folder.Extended[s3_constants.ExtNullVersionIsLatestKey]) != "true" {
					t.Errorf("the null version is not the latest any more: %v", folder.Extended)
				}
			})
		})
	}
}

// A request that names other parts is not the one that was cut off, and is not answered with
// the object of that.
func TestCompletionWithOtherPartsIsNotTheOneThatWasCutOff(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	sameAsPart1 := &filer.Entry{FullPath: c.upload.Child("0002_same.part"), Attr: filer.Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(10, 0), Crtime: time.Unix(10, 0)},
		Chunks: []*filer_pb.FileChunk{{FileId: "4,06637037d6", Size: 11, ModifiedTsNs: 10}}, Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("5eb63bbbe01eeed093cb22bb8f5acdc3")}}
	for name, parts := range map[string][]CompletedPart{
		"another part":                       {{PartNumber: 2, ETag: `"0f343b0931126a20f133d67c2b018a3b"`}},
		"another part with the same content": {{PartNumber: 2, ETag: `"5eb63bbbe01eeed093cb22bb8f5acdc3"`}},
		"one more part":                      {c.parts.Parts[0], {PartNumber: 2, ETag: `"0f343b0931126a20f133d67c2b018a3b"`}},
	} {
		t.Run(name, func(t *testing.T) {
			c.run(t, append(storedVersionOf(generateVersionId(true)), sameAsPart1), func(t *testing.T) {
				_, cutOff := c.ofUpload()
				latest := c.latest()
				if len(cutOff) == 0 || latest == cutOff[0] {
					return
				}
				output, code := c.completeWith(&CompleteMultipartUpload{Parts: parts})
				if want := s3err.ErrNoSuchUpload; code != want && !(len(parts) > 1 && code == s3err.ErrEntityTooSmall) {
					t.Errorf("completion = %v, %v; want %v", code, output, want)
				}
				if _, ofUpload := c.ofUpload(); !slices.Equal(ofUpload, cutOff) || c.latest() != latest {
					t.Errorf("the versions of the upload are %v, want %v; the latest is %q, want %q", ofUpload, cutOff, c.latest(), latest)
				}
			})
		})
	}
}

// A request can name more than one attempt of a part. The newest one is used, wherever it is
// in the list.
func TestCompletionOfSeveralAttemptsThatWasCutOffIsFinished(t *testing.T) {
	const olderETag = "6f5902ac237024bdd0c176cb93063dc4"
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	older := &filer.Entry{FullPath: c.upload.Child("0001_other.part"), Attr: filer.Attr{Mode: 0644, FileSize: 11, Mtime: time.Unix(6, 0), Crtime: time.Unix(6, 0)},
		Chunks: []*filer_pb.FileChunk{{FileId: "3,07637037d6", Size: 11, ModifiedTsNs: 6}}, Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(olderETag)}}
	newest := c.parts.Parts[0]
	for name, parts := range map[string][]CompletedPart{
		"newest first": {newest, {PartNumber: 1, ETag: olderETag}},
		"newest last":  {{PartNumber: 1, ETag: olderETag}, newest},
	} {
		t.Run(name, func(t *testing.T) {
			c.parts = &CompleteMultipartUpload{Parts: parts}
			c.run(t, append(storedVersionOf(generateVersionId(true)), older), func(t *testing.T) {
				checkCutOffCompletion(t, c, s3_constants.VersioningEnabled)
			})
		})
	}
}

// An attempt that fails takes its version back, but not one that another attempt has finished.
func TestVersionIsTakenBackOnlyWithItsUpload(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	c.run(t, nil, func(t *testing.T) {
		_, stored := c.ofUpload()
		if len(stored) == 0 {
			return
		}
		hadUpload := c.find(c.upload) != nil
		err := c.s3a.rollbackRoutedVersion(c.s3a.objectWriteOwner("bkt", "a.bin"), "bkt", "a.bin", "u1", string(c.versions), stored[0])
		_, left := c.ofUpload()
		if hadUpload && (err != nil || len(left) != 0) {
			t.Errorf("with the upload there: %v, versions %v", err, left)
		}
		if !hadUpload && (err == nil || !slices.Equal(left, stored)) {
			t.Errorf("without the upload: %v, versions %v, want %v", err, left, stored)
		}
	})
}

// The attempt that stored a version takes it back while another one looks at it: that one
// completes the upload with a version of its own.
func TestCompletionWhoseVersionIsTakenBackStartsAnew(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	c.run(t, storedVersionOf(generateVersionId(true)), func(t *testing.T) {
		_, stored := c.ofUpload()
		if len(stored) == 0 || c.find(c.upload.Child("0001.part")) == nil {
			return
		}
		takenBack := false
		c.store.afterFind = func(path util.FullPath) {
			if path == c.versions.Child(stored[0]) && !takenBack {
				takenBack = true
				if err := c.store.DeleteEntry(context.Background(), path); err != nil {
					t.Error(err)
				}
			}
		}
		defer func() { c.store.afterFind = nil }()

		output, code := c.complete()
		if !takenBack {
			t.Fatal("the completion did not look for the stored version")
		}
		if code != s3err.ErrNone {
			t.Fatalf("completion = %v", s3err.GetAPIError(code).Code)
		}
		if _, ofUpload := c.ofUpload(); !slices.Equal(ofUpload, []string{c.latest()}) || ofUpload[0] == stored[0] || ofUpload[0] != "v_"+aws.StringValue(output.VersionId) {
			t.Errorf("answered version %q, the versions of the upload are %v, the latest is %q", aws.StringValue(output.VersionId), ofUpload, c.latest())
		}
	})
}

// What the object does not use of the upload is deleted when a later attempt finishes it.
func TestCompletionThatWasCutOffFreesUnusedParts(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	c.run(t, storedVersionOf(generateVersionId(true)), func(t *testing.T) {
		if _, cutOff := c.ofUpload(); len(cutOff) == 0 || c.find(c.upload.Child("0001_old.part")) == nil {
			return
		}
		waitForDeleted(t, c.volume, supersededPartFid, unrequestedPartFid) // by the first attempt
		c.volume.mu.Lock()
		c.volume.deletedFids = nil
		c.volume.mu.Unlock()
		if _, code := c.complete(); code != s3err.ErrNone {
			t.Fatalf("completion = %v", code)
		}
		waitForDeleted(t, c.volume, supersededPartFid, unrequestedPartFid)
		if slices.Contains(c.volume.deleted(), requestedPartFid) {
			t.Errorf("the data of the object is deleted: %v", c.volume.deleted())
		}
	})
}

// An attempt finds the version of an earlier one, and fails while it removes the upload. The
// earlier one does not take the version back after that, with parts gone.
func TestVersionStaysOnceAnotherAttemptFinishesIt(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	c.run(t, storedVersionOf(generateVersionId(true)), func(t *testing.T) {
		_, cutOff := c.ofUpload()
		if len(cutOff) == 0 || c.find(c.upload.Child("0001.part")) == nil {
			return
		}
		c.store.deletedBeforeFailure = c.upload.Child("0001.part")
		c.store.setFaults(c.upload, "")
		defer c.store.setFaults("", "")
		if _, code := c.complete(); code != s3err.ErrInternalError {
			t.Fatalf("completion = %v, want InternalError", code)
		}
		if err := c.s3a.rollbackRoutedVersion(c.s3a.objectWriteOwner("bkt", "a.bin"), "bkt", "a.bin", "u1", string(c.versions), cutOff[0]); err == nil {
			t.Error("the version was taken back")
		}
		c.store.setFaults("", "")
		if _, code := c.complete(); code != s3err.ErrNone {
			t.Fatalf("completion = %v", s3err.GetAPIError(code).Code)
		}
		if _, ofUpload := c.ofUpload(); !slices.Equal(ofUpload, cutOff) || c.latest() != cutOff[0] {
			t.Errorf("the versions of the upload are %v, the latest is %q, want %v", ofUpload, c.latest(), cutOff)
		}
	})
}

// The entries of the parts can go in more than one batch. If an attempt fails in between, its
// version is all that is left of the upload: it stays, and the next attempt finishes it.
func TestCompletionThatFailsBetweenItsPartsIsFinished(t *testing.T) {
	c := newCutOffCompletion(t, s3_constants.VersioningEnabled)
	c.insert(storedVersionOf(generateVersionId(true))...)
	older := c.latest()
	c.store.deletedBeforeFailure = c.upload.Child("0001.part")
	c.store.setFaults(c.upload, "")
	if _, code := c.complete(); code != s3err.ErrInternalError {
		t.Fatalf("completion = %v, want InternalError", code)
	}
	if got := c.latest(); got != older {
		t.Errorf("the latest version is %q after the failure, want %q", got, older)
	}

	c.store.setFaults("", "")
	output, code := c.complete()
	if code != s3err.ErrNone {
		t.Fatalf("completion after the failure = %v", s3err.GetAPIError(code).Code)
	}
	if _, ofUpload := c.ofUpload(); len(ofUpload) != 1 || ofUpload[0] != c.latest() || ofUpload[0] != "v_"+aws.StringValue(output.VersionId) {
		t.Errorf("answered version %q, the versions of the upload are %v, the latest is %q", aws.StringValue(output.VersionId), ofUpload, c.latest())
	}
	if c.find(c.upload) != nil {
		t.Error("the upload is still there")
	}
	waitForDeleted(t, c.volume, supersededPartFid, unrequestedPartFid)
	if slices.Contains(c.volume.deleted(), requestedPartFid) {
		t.Errorf("the data of the object is deleted: %v", c.volume.deleted())
	}
}
