package mount

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// TestCounterexample_Mount_P0_3_HandleRemoteDownloadEventRevertsMetaCache
// Proves that a handle-based remote download (downloadRemoteEntry) leaves no
// remoteDownloads mark, so when its async CacheRemoteObjectToLocalCluster event
// arrives after a subsequent truncation/flush, ApplyEvent overwrites metaCache
// back to the stale pre-truncate size.
func TestCounterexample_Mount_P0_3_HandleRemoteDownloadEventRevertsMetaCache(t *testing.T) {
	defer func() { cacheRemoteObject = defaultCacheRemoteObject }()
	wfs := testWFS(t)
	remote := &filer_pb.RemoteEntry{StorageName: "s3", RemoteMtime: 100, RemoteSize: 100}
	orig := &filer_pb.Entry{
		Name:        "r",
		RemoteEntry: remote,
		Attributes:  &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 100, Mtime: 50},
	}
	cached := &filer_pb.Entry{
		Name:        "r",
		RemoteEntry: &filer_pb.RemoteEntry{StorageName: "s3", RemoteMtime: 100, RemoteSize: 100, LastLocalSyncTsNs: 999},
		Chunks:      []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: 100, ModifiedTsNs: 1000}},
		Attributes:  &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 100, Mtime: 50},
	}
	cacheRemoteObject = func(*WFS, *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
		return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: proto.Clone(cached).(*filer_pb.Entry)}, nil
	}

	fh := wfs.testOpen("/d/r", orig)
	if err := fh.cacheRemoteBeforeChange(); err != nil {
		t.Fatal(err)
	}
	// Truncate handle to 10 bytes and simulate doFlush updating metaCache.
	setSize(t, wfs, fh, 10)
	flushed := &filer_pb.Entry{
		Name:       "r",
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: 10, ModifiedTsNs: 1000}},
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10, Mtime: 60},
	}
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/d", flushed)); err != nil {
		t.Fatal(err)
	}

	// Now the async CacheRemoteObjectToLocalCluster event (signatures=nil) arrives.
	ev := &filer_pb.SubscribeMetadataResponse{
		Directory: "/d",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      orig,
			NewEntry:      cached,
			NewParentPath: "/d",
		},
	}
	if err := wfs.metaCache.ApplyEvent(ev, wfs.signature); err != nil {
		t.Fatal(err)
	}

	got, err := wfs.metaCache.FindEntry(context.Background(), util.FullPath("/d/r"))
	if err != nil {
		t.Fatal(err)
	}
	if got.FileSize != 10 {
		t.Fatalf("COUNTEREXAMPLE [Mount P0-3]: async remote-download event reverted metaCache FileSize from 10 back to %d", got.FileSize)
	}
}

var defaultCacheRemoteObject = cacheRemoteObject

// TestCounterexample_Mount_P1_1_AcquireFileHandleRevertsLiveEntry
// Proves that a concurrent Open calling AcquireFileHandle with a stale entry
// pointer overwrites a live handle's refetched/mutated entry and clears hiddenCut.
func TestCounterexample_Mount_P1_1_AcquireFileHandleRevertsLiveEntry(t *testing.T) {
	wfs := testWFS(t)
	staleEntry := hiddenEntry("a", 5)
	fh := wfs.testOpen("/d/a", hiddenEntry("a", 5))

	// First open truncates hidden file to 2 bytes (sets hiddenCut = 2).
	setSize(t, wfs, fh, 2)
	if fh.hiddenCut.Load() != 2 {
		t.Fatalf("precondition: hiddenCut=%d, want 2", fh.hiddenCut.Load())
	}

	// Second concurrent Open had read staleEntry from metaCache before the truncate.
	wfs.fhMap.AcquireFileHandle(wfs, fh.inode, staleEntry)

	if fh.hiddenCut.Load() != 2 || fh.GetEntry().Attributes.FileSize != 2 {
		t.Fatalf("COUNTEREXAMPLE [Mount P1-1]: concurrent AcquireFileHandle reverted live handle to FileSize=%d hiddenCut=%d",
			fh.GetEntry().Attributes.FileSize, fh.hiddenCut.Load())
	}
}

// TestCounterexample_Mount_P1_3_HiddenInlineExtendCorruptsContentAndMD5
// Proves that extending a hidden inline file (5 -> 10 bytes) and refetching
// after license renewal leaves len(Content)=5 < FileSize=10 with MD5 of 5 bytes
// (causing HTTP GET / S3 GetObject to skip Content and serve 10 zero bytes!).
func TestCounterexample_Mount_P1_3_HiddenInlineExtendCorruptsContentAndMD5(t *testing.T) {
	wfs := testWFS(t)
	fh := wfs.testOpen("/d/a", hiddenEntry("a", 5))

	// Extend from 5 to 10 bytes while hidden.
	setSize(t, wfs, fh, 10)

	fresh := &filer_pb.Entry{
		Name:       "a",
		Content:    []byte("hello"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5},
	}
	if _, err := fh.takeRefetchedEntry(fh.readFailure.Load(), fresh, nil); err != nil {
		t.Fatal(err)
	}
	e := fh.entry.GetEntry()
	wantBytes := []byte("hello\x00\x00\x00\x00\x00")
	wantMD5 := md5.Sum(wantBytes)
	if uint64(len(e.Content)) != e.Attributes.FileSize || !bytes.Equal(e.Attributes.Md5, wantMD5[:]) {
		t.Fatalf("COUNTEREXAMPLE [Mount P1-3]: extended hidden inline file has len(Content)=%d != FileSize=%d and Md5=%x != want %x",
			len(e.Content), e.Attributes.FileSize, e.Attributes.Md5, wantMD5)
	}
}

// TestCounterexample_Mount_P1_6_InvalidateHandleKeepsDirtyMetadata
// Proves that invalidateHandle replaces fh.entry and destroys dirtyPages without
// clearing fh.dirtyMetadata, leaving stale dirty state on the handle.
func TestCounterexample_Mount_P1_6_InvalidateHandleKeepsDirtyMetadata(t *testing.T) {
	wfs := testWFS(t)
	fh := wfs.testOpen("/d/a", &filer_pb.Entry{
		Name:       "a",
		Content:    []byte("old"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3},
	})
	fh.dirtyMetadata = true

	// External update puts a new entry into metaCache and calls invalidateHandle.
	ext := &filer_pb.Entry{
		Name:       "a",
		Content:    []byte("new-from-peer"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 13},
	}
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/d", ext)); err != nil {
		t.Fatal(err)
	}
	wfs.invalidateHandle(util.FullPath("/d/a"), fh.GetEntry().GetEntry())

	if fh.dirtyMetadata {
		t.Fatalf("COUNTEREXAMPLE [Mount P1-6]: invalidateHandle replaced handle entry but left fh.dirtyMetadata=true")
	}
}

// TestCounterexample_Mount_P3_1_TakeRefetchedEntryNilAttributesPanic
// Proves that takeRefetchedEntry panics on a fresh entry with nil Attributes.
func TestCounterexample_Mount_P3_1_TakeRefetchedEntryNilAttributesPanic(t *testing.T) {
	wfs := testWFS(t)
	fh := wfs.testOpen("/d/a", hiddenEntry("a", 5))
	fresh := &filer_pb.Entry{Name: "a", Content: []byte("hello"), Attributes: nil}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("COUNTEREXAMPLE [Mount P3-1]: takeRefetchedEntry panicked on nil Attributes: %v", r)
		}
	}()
	_, _ = fh.takeRefetchedEntry(fh.readFailure.Load(), fresh, nil)
}

// TestCounterexample_Mount_PropFound_VisibleInlineTruncateExtendShortRead
// Discovered automatically by Phase 3 TestProperty_MountHiddenInlineStateMachine!
// Proves that shrinking a visible inline file (10 -> 4) then extending it back
// (4 -> 10) causes readDataByFileHandle to return a 4-byte short read instead
// of 10 zero-padded bytes.
func TestCounterexample_Mount_PropFound_VisibleInlineTruncateExtendShortRead(t *testing.T) {
	wfs := testWFS(t)
	fh := wfs.testOpen("/d/vis", &filer_pb.Entry{
		Name:       "vis",
		Content:    []byte("0123456789"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10},
	})
	setSize(t, wfs, fh, 4)
	setSize(t, wfs, fh, 10)
	buf := make([]byte, 10)
	n, err := readDataByFileHandle(buf, fh, 0)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte("0123\x00\x00\x00\x00\x00\x00")
	if !bytes.Equal(buf[:n], want) {
		t.Fatalf("COUNTEREXAMPLE [Mount Prop-1]: visible inline shrink+extend returned short read %q (n=%d), want %q (n=10)",
			buf[:n], n, want)
	}
}

// TestCounterexample_Mount_PropFound_LseekVsAddUploadedChunkDataRace
// Discovered automatically by Phase 3 property test under `go test -race`!
// Both addUploadedChunk and WFS.Lseek hold fh.entryLock.RLock(); addUploadedChunk
// mutates entry.Chunks under LockedEntry.Lock() while Lseek calls
// filer.FileSize(fh.GetEntry().GetEntry()) -> entry.GetChunks() WITHOUT LockedEntry.RLock()!
// Run with `go test -race -tags counterexample -run TestCounterexample_Mount_PropFound_LseekVsAddUploadedChunkDataRace ./mount`.
func TestCounterexample_Mount_PropFound_LseekVsAddUploadedChunkDataRace(t *testing.T) {
	wfs := testWFS(t)
	fh := wfs.testOpen("/d/race", &filer_pb.Entry{
		Name:       "race",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10000},
	})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			fh.addUploadedChunk(&filer_pb.FileChunk{
				FileId:       fmt.Sprintf("1,%02x", i+1),
				Offset:       int64(i * 100),
				Size:         100,
				ModifiedTsNs: time.Now().UnixNano(),
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			out := &fuse.LseekOut{}
			_ = wfs.Lseek(nil, &fuse.LseekIn{
				InHeader: fuse.InHeader{NodeId: fh.inode},
				Fh:       uint64(fh.fh),
				Offset:   uint64((i % 10) * 100),
				Whence:   3,
			}, out)
		}
	}()
	wg.Wait()
}
