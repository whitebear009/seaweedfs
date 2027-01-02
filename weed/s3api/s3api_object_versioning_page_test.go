package s3api

import (
	"cmp"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// versionFolders is a filer with a few folders. It lists those with versions in order.
type versionFolders struct {
	folders map[string][]*filer_pb.Entry
	order   func(a, b string) int
	sorted  map[string]bool // the folders that are in this order by now
	listed  map[string]int  // the entries handed over from each folder
	lists   int             // the listings of all folders
}

func (f *versionFolders) list(dir, prefix, startFrom string, inclusive bool, limit uint32) (entries []*filer_pb.Entry, isLast bool, err error) {
	f.lists++
	order := byName
	if strings.HasSuffix(dir, s3_constants.VersionsFolder) {
		order = f.order
	}
	if !f.sorted[dir] {
		slices.SortFunc(f.folders[dir], func(a, b *filer_pb.Entry) int { return order(a.Name, b.Name) })
		f.sorted[dir] = true
	}
	for _, entry := range f.folders[dir] {
		after := order(entry.Name, startFrom)
		if !strings.HasPrefix(entry.Name, prefix) || startFrom != "" && (after < 0 || after == 0 && !inclusive) {
			continue
		}
		if uint32(len(entries)) == limit {
			return entries, false, nil
		}
		f.listed[dir]++
		entries = append(entries, entry)
	}
	return entries, uint32(len(entries)) < limit, nil
}

func (f *versionFolders) getEntry(dir, name string) (*filer_pb.Entry, error) {
	for _, entry := range f.folders[dir] {
		if entry.Name == name {
			return entry, nil
		}
	}
	return nil, filer_pb.ErrNotFound
}

// pages lists the bucket b in pages of maxKeys, and tells the version, whether it is the
// latest one, and if it is a delete marker. after is called with the number of each page.
func (f *versionFolders) pages(t *testing.T, maxKeys int, after func(page int)) (got []string) {
	t.Helper()
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}
	keyMarker, versionIdMarker := "", ""
	for page := 0; ; page++ {
		var allVersions []interface{}
		vc := &versionCollector{
			s3a: s3a, list: f.list, getEntry: f.getEntry, bucket: "b", keyMarker: keyMarker, versionIdMarker: versionIdMarker, maxCollect: maxKeys + 1,
			allVersions: &allVersions, processedObjects: map[string]bool{}, seenVersionIds: map[string]bool{}, commonPrefixes: map[string]bool{},
		}
		require.NoError(t, vc.collectVersions("/buckets/b", ""))
		items, nextKey, nextVersion, truncated := s3a.truncateAndSetMarkers(s3a.buildSortedCombinedList(allVersions, vc.commonPrefixes), maxKeys)
		for _, item := range items {
			switch v := item.versionData.(type) {
			case *VersionEntry:
				got = append(got, fmt.Sprintf("%s %v", itemId(item), v.IsLatest))
			case *DeleteMarkerEntry:
				got = append(got, fmt.Sprintf("%s %v marker", itemId(item), v.IsLatest))
			}
		}
		if after != nil {
			after(page)
		}
		if !truncated {
			return got
		}
		keyMarker, versionIdMarker = nextKey, nextVersion
		require.Less(t, page, 1000, "the listing does not end")
	}
}

func byName(a, b string) int { return cmp.Compare(a, b) }

// byLastLetters stands for a filer that does not list by name, as Elasticsearch.
func byLastLetters(a, b string) int {
	for i := 1; i <= min(len(a), len(b)); i++ {
		if c := cmp.Compare(a[len(a)-i], b[len(b)-i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(len(a), len(b))
}

// newVersionId is the id of a version made at second s, in the new format or the old one.
func newVersionId(s int, inverted bool) string {
	ns := int64(1_700_000_000+s) * 1_000_000_000
	if inverted {
		ns = 1<<63 - 1 - ns
	}
	return fmt.Sprintf("%016x%016x", ns, s)
}

// The pages of a listing have the same versions as one page for all of them, in the same
// order, whatever the ids, the order of the filer, and what the folder names as the latest.
func TestPagesOfVersionsHaveThemAll(t *testing.T) {
	rnd := rand.New(rand.NewPCG(1, 2))
	for round := range 120 {
		f := &versionFolders{folders: map[string][]*filer_pb.Entry{}, order: byName, sorted: map[string]bool{}, listed: map[string]int{}}
		if round%4 == 3 {
			f.order = byLastLetters
		}
		var what []string
		for _, key := range []string{"a", "a.copy", "b"} {
			folder := versionedDir(key, "")
			dir := "/buckets/b/" + folder.Name
			format, count := rnd.IntN(6), rnd.IntN(70)
			var ids []string // from the oldest on
			for s := range count {
				ids = append(ids, newVersionId(s*3, format < 4 || format == 5 && s%2 == 0))
				f.folders[dir] = append(f.folders[dir], versionFile(ids[s], rnd.IntN(5) == 0))
			}
			if rnd.IntN(4) == 0 {
				marker := versionFile("null", true)
				marker.Attributes.Mtime = int64(rnd.IntN(2)) << 40 // before or after the others
				f.folders[dir] = append(f.folders[dir], marker)
			}
			if rnd.IntN(4) == 0 { // objects of the keys "<key>.versions/0" and "<key>.versions/x"
				f.folders[dir] = append(f.folders[dir], &filer_pb.Entry{Name: "0", Attributes: &filer_pb.FuseAttributes{}}, &filer_pb.Entry{Name: "x", Attributes: &filer_pb.FuseAttributes{}})
			}
			pointer := rnd.IntN(8)
			name := func(id string) {
				folder.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(id)
				folder.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_" + id)
			}
			switch {
			case pointer == 0: // none
				delete(folder.Extended, s3_constants.ExtLatestVersionIdKey)
			case pointer == 1:
				delete(folder.Extended, s3_constants.ExtLatestVersionIdKey)
				folder.Extended[s3_constants.ExtNullVersionIsLatestKey] = []byte("true")
			case pointer == 2 && count > 0:
				name(ids[rnd.IntN(count)])
			case pointer == 3:
				name(newVersionId(10_000, true)) // is gone
			case count > 0:
				name(ids[count-1])
			}
			f.folders["/buckets/b"] = append(f.folders["/buckets/b"], folder)
			object := rnd.IntN(3)
			if object > 0 {
				null := &filer_pb.Entry{Name: key, Attributes: &filer_pb.FuseAttributes{Mtime: int64(rnd.IntN(2)) << 40}}
				if object == 2 {
					null.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}
				}
				f.folders["/buckets/b"] = append(f.folders["/buckets/b"], null)
			}
			what = append(what, fmt.Sprintf("%s: format %d, %d versions, pointer %d, object %d", key, format, count, pointer, object))
		}
		want := f.pages(t, 1000, nil)
		for _, maxKeys := range []int{1, 2, 7, 40, 100} {
			require.Equal(t, want, f.pages(t, maxKeys, nil), "round %d, pages of %d: %v", round, maxKeys, what)
		}
	}
}

// A delete in a suspended bucket leaves a marker in the place of the object that was there
// before versioning. If that one is still stored, it is not listed.
func TestNullMarkerStandsForTheObjectBefore(t *testing.T) {
	id, folder := newVersionId(1, true), versionedDir("a", "null")
	folder.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_null")
	folder.Extended[s3_constants.ExtLatestVersionIsDeleteMarker] = []byte("true")
	f := &versionFolders{folders: map[string][]*filer_pb.Entry{
		"/buckets/b":            {{Name: "a", Attributes: &filer_pb.FuseAttributes{}}, folder},
		"/buckets/b/a.versions": {versionFile(id, false), versionFile("null", true)},
	}, order: byName, sorted: map[string]bool{}, listed: map[string]int{}}
	for _, maxKeys := range []int{1, 100} {
		require.Equal(t, []string{"a:" + id + " false", "a:null true marker"}, f.pages(t, maxKeys, nil))
	}
}

// Each page reads as many versions as it has, and not all of the object.
func TestAPageOfVersionsReadsNoOthers(t *testing.T) {
	folder := versionedDir("a", newVersionId(2999, true))
	dir := "/buckets/b/" + folder.Name
	f := &versionFolders{folders: map[string][]*filer_pb.Entry{"/buckets/b": {folder}}, order: byName, sorted: map[string]bool{}, listed: map[string]int{}}
	for s := range 3000 {
		f.folders[dir] = append(f.folders[dir], versionFile(newVersionId(s, true), false))
	}
	for _, maxKeys := range []int{100, 1000} {
		clear(f.listed)
		got := f.pages(t, maxKeys, func(page int) {
			if n := f.listed[dir]; n > maxKeys+1+fewestFilesListed { // one more tells that there is another page
				t.Errorf("page %d of %d versions read %d", page, maxKeys, n)
			}
			clear(f.listed)
		})
		if len(got) != 3000 || !strings.HasSuffix(got[0], " true") || strings.HasSuffix(got[1], " true") {
			t.Errorf("%d versions, and the first two are %v", len(got), got[:2])
		}
	}

	// The pages after a key without a version id start behind all of its versions.
	var allVersions []interface{}
	vc := &versionCollector{
		s3a: &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}}, list: f.list, getEntry: f.getEntry, bucket: "b", keyMarker: "a", maxCollect: 101,
		allVersions: &allVersions, processedObjects: map[string]bool{}, seenVersionIds: map[string]bool{}, commonPrefixes: map[string]bool{},
	}
	require.NoError(t, vc.collectVersions("/buckets/b", ""))
	if len(allVersions) != 0 || f.listed[dir] != 0 {
		t.Errorf("behind the key: %d versions, and %d were read: %v", len(allVersions), f.listed[dir], slices.Collect(maps.Keys(f.listed)))
	}
}

// A page that has to read all versions does not do it in listings as small as itself.
func TestASmallPageReadsAllVersionsInLargeListings(t *testing.T) {
	folder := versionedDir("a", newVersionId(2999, false))
	dir := "/buckets/b/" + folder.Name
	f := &versionFolders{folders: map[string][]*filer_pb.Entry{"/buckets/b": {folder}}, order: byName, sorted: map[string]bool{}, listed: map[string]int{}}
	for s := range 3000 {
		f.folders[dir] = append(f.folders[dir], versionFile(newVersionId(s, false), false))
	}
	got := f.pages(t, 500, func(page int) {
		if f.listed[dir] != 3000 || f.lists > 6 {
			t.Errorf("page %d read %d versions in %d listings", page, f.listed[dir], f.lists)
		}
		clear(f.listed)
		f.lists = 0
	})
	require.Len(t, got, 3000)
}
