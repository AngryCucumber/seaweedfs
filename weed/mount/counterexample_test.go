package mount

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

type stubMountFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volHost   string
	updateErr error
}

func (s *stubMountFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{
		FileId:   "1,01020304",
		Location: &filer_pb.Location{Url: s.volHost, PublicUrl: s.volHost},
	}, nil
}

func (s *stubMountFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *stubMountFiler) UpdateEntry(context.Context, *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if s.updateErr != nil {
		return nil, s.updateErr
	}
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (s *stubMountFiler) ListEntries(*filer_pb.ListEntriesRequest, filer_pb.SeaweedFiler_ListEntriesServer) error {
	return nil
}

func (s *stubMountFiler) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{
		"1": {Locations: []*filer_pb.Location{{Url: s.volHost, PublicUrl: s.volHost}}},
	}}, nil
}

// TestRegression_P1_MountExtendInlinePastLimitDoesNotCorruptContentAndMD5 covers P1-REG-6:
// Extending a visible inline file beyond maxInlineExtendBytes (1 MiB) must promote
// the inline bytes to a chunk (clearing Content & MD5) when storage is reachable,
// or fail with EIO without leaving len(Content) < FileSize + stale MD5.
func TestRegression_P1_MountExtendInlinePastLimitDoesNotCorruptContentAndMD5(t *testing.T) {
	util_http.InitGlobalHttpClient()

	// Case 1: Storage unreachable -> SetAttr must return EIO and leave FileSize=5 intact.
	wfsFail := testWFS(t)
	sum := md5.Sum([]byte("hello"))
	fhFail := wfsFail.testOpen("/d/big_fail", &filer_pb.Entry{
		Name:       "big_fail",
		Content:    []byte("hello"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Md5: sum[:]},
	})
	var out fuse.AttrOut
	st := wfsFail.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: fhFail.inode},
			Valid:    fuse.FATTR_SIZE,
			Size:     maxInlineExtendBytes + 1,
		},
	}, &out)
	if st == fuse.OK {
		t.Fatal("P1-REG-6 regression: SetAttr past maxInlineExtendBytes returned OK despite failed inline promotion")
	}
	if got := fhFail.GetEntry().Attributes.FileSize; got != 5 {
		t.Fatalf("P1-REG-6 regression: failed SetAttr mutated FileSize to %d (want 5)", got)
	}

	// Case 2: Storage reachable -> inline bytes promoted to chunk, Content & MD5 cleared, FileSize=1048577.
	volSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"size":5}`))
	}))
	defer volSrv.Close()
	volHost := strings.TrimPrefix(volSrv.URL, "http://")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubMountFiler{volHost: volHost})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	wfsOK := testWFS(t)
	wfsOK.option.FilerAddresses = []pb.ServerAddress{pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port)}
	wfsOK.option.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

	fhOK := wfsOK.testOpen("/d/big_ok", &filer_pb.Entry{
		Name:       "big_ok",
		Content:    []byte("hello"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Md5: sum[:]},
	})
	st = wfsOK.SetAttr(nil, &fuse.SetAttrIn{
		SetAttrInCommon: fuse.SetAttrInCommon{
			InHeader: fuse.InHeader{NodeId: fhOK.inode},
			Valid:    fuse.FATTR_SIZE,
			Size:     maxInlineExtendBytes + 1,
		},
	}, &out)
	if st != fuse.OK {
		t.Fatalf("SetAttr promote inline to chunk failed: %v", st)
	}
	e := fhOK.GetEntry().GetEntry()
	if len(e.Content) != 0 || len(e.Attributes.Md5) != 0 || len(e.Chunks) != 1 || e.Attributes.FileSize != maxInlineExtendBytes+1 {
		t.Fatalf("P1-REG-6 regression: unexpected promoted entry: content=%d md5=%x chunks=%d size=%d",
			len(e.Content), e.Attributes.Md5, len(e.Chunks), e.Attributes.FileSize)
	}
}

// TestRegression_P1_MountAcquireFileHandleVsInvalidateNoRaceAndNoHiddenRegression covers P1-REG-7:
// 1. Concurrent AcquireFileHandle and invalidateHandle must be race-free under -race.
// 2. Concurrent Open passing a stale ContentHidden=true entry must never regress a
//    cleanly flushed unhidden handle back to ContentHidden=true.
func TestRegression_P1_MountAcquireFileHandleVsInvalidateNoRaceAndNoHiddenRegression(t *testing.T) {
	wfs := testWFS(t)
	clean := &filer_pb.Entry{
		Name:          "a",
		Content:       []byte("fresh"),
		ContentHidden: false,
		Attributes:    &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5},
	}
	fh := wfs.testOpen("/d/a", clean)

	// Stale Open carrying ContentHidden=true must not regress the clean unhidden handle.
	wfs.fhMap.AcquireFileHandle(wfs, fh.inode, hiddenEntry("a", 5))
	if fh.GetEntry().ContentHidden || string(fh.GetEntry().Content) != "fresh" {
		t.Fatalf("P1-REG-7 regression: concurrent Open regressed clean handle to ContentHidden=%v Content=%q",
			fh.GetEntry().ContentHidden, fh.GetEntry().Content)
	}

	// Race stress between AcquireFileHandle and invalidateHandle.
	ext := &filer_pb.Entry{
		Name:       "a",
		Content:    []byte("updated"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 7},
	}
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/d", ext)); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			wfs.fhMap.AcquireFileHandle(wfs, fh.inode, &filer_pb.Entry{
				Name:       "a",
				Content:    []byte("open"),
				Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4},
			})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			wfs.invalidateHandle(util.FullPath("/d/a"), clean)
		}
	}()
	wg.Wait()
}

// TestRegression_P1_MountMixedInlineAndChunkReadReadsChunks covers P1-REG-8:
// Reading across the boundary of an entry having both inline Content ("hello")
// and Chunks ("WORLD" at offset 5) must return "helloWORLD", not zero-pad over chunks.
func TestRegression_P1_MountMixedInlineAndChunkReadReadsChunks(t *testing.T) {
	util_http.InitGlobalHttpClient()

	volSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("WORLD"))
	}))
	defer volSrv.Close()
	volHost := strings.TrimPrefix(volSrv.URL, "http://")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubMountFiler{volHost: volHost})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	wfs := testWFS(t)
	wfs.option.FilerAddresses = []pb.ServerAddress{pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port)}
	wfs.option.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

	fh := wfs.testOpen("/d/mixed", &filer_pb.Entry{
		Name:       "mixed",
		Content:    []byte("hello"),
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,01020304", Offset: 5, Size: 5}},
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10},
	})

	buf := make([]byte, 10)
	n, err := readDataByFileHandle(buf, fh, 0)
	if err != nil {
		t.Fatalf("read mixed inline+chunk entry: %v", err)
	}
	if string(buf[:n]) != "helloWORLD" {
		t.Fatalf("P1-REG-8 regression: mixed inline+chunk read got %q (n=%d), want \"helloWORLD\"", buf[:n], n)
	}
}

// TestRegression_P1_MountRemoveXAttrFailurePreservesMemoryAndNoXAttrRace covers P1-REG-9:
// 1. RemoveXAttr failing on saveEntry must NOT delete the xattr from the live handle.
// 2. Concurrent SetXAttr, GetXAttr, and ListXAttr must be race-free under -race.
func TestRegression_P1_MountRemoveXAttrFailurePreservesMemoryAndNoXAttrRace(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubMountFiler{updateErr: fmt.Errorf("injected EIO")})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	wfs := testWFS(t)
	wfs.option.FilerAddresses = []pb.ServerAddress{pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port)}
	wfs.option.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

	fh := wfs.testOpen("/d/xa", &filer_pb.Entry{
		Name:       "xa",
		Extended:   map[string][]byte{XATTR_PREFIX + "user.k": []byte("val")},
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 0},
	})

	// Filer UpdateEntry fails -> RemoveXAttr must return non-OK AND keep xattr in memory.
	st := wfs.RemoveXAttr(nil, &fuse.InHeader{NodeId: fh.inode}, "user.k")
	if st == fuse.OK {
		t.Fatal("precondition: expected RemoveXAttr to fail when filer returns error")
	}
	dst := make([]byte, 16)
	sz, gst := wfs.GetXAttr(nil, &fuse.InHeader{NodeId: fh.inode}, "user.k", dst)
	if gst != fuse.OK || string(dst[:sz]) != "val" {
		t.Fatalf("P1-REG-9 regression: failed RemoveXAttr corrupted in-memory xattr: status=%v val=%q", gst, dst[:sz])
	}

	// Concurrent SetXAttr vs GetXAttr/ListXAttr under -race.
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fh.inode}}, fmt.Sprintf("user.k%d", i%5), []byte("v"))
		}
	}()
	go func() {
		defer wg.Done()
		buf := make([]byte, 64)
		for i := 0; i < 100; i++ {
			wfs.GetXAttr(nil, &fuse.InHeader{NodeId: fh.inode}, "user.k", buf)
		}
	}()
	go func() {
		defer wg.Done()
		buf := make([]byte, 256)
		for i := 0; i < 100; i++ {
			wfs.ListXAttr(nil, &fuse.InHeader{NodeId: fh.inode}, buf)
		}
	}()
	wg.Wait()
}

// TestRegression_P1_MountDoFlushVsLookupNoDataRace covers P1-REM-9:
// Concurrent doFlush and Lookup on an open handle must have zero -race data races.
func TestRegression_P1_MountDoFlushVsLookupNoDataRace(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubMountFiler{})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	wfs := testWFS(t)
	wfs.option.FilerAddresses = []pb.ServerAddress{pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port)}
	wfs.option.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())

	if err := wfs.metaCache.InsertEntry(context.Background(), &filer.Entry{
		FullPath: util.FullPath("/d"),
		Attr:     filer.Attr{Mode: 0755 | 0040000},
	}); err != nil {
		t.Fatal(err)
	}
	dirInode := wfs.inodeToPath.Lookup(util.FullPath("/d"), 1, true, false, 0, true)

	fh := wfs.testOpen("/d/fl", &filer_pb.Entry{
		Name:       "fl",
		Content:    []byte("abc"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3},
	})
	if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/d", fh.GetEntry().GetEntry())); err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 30; i++ {
			fh.entryLock.Lock()
			fh.dirtyMetadata = true
			fh.entryLock.Unlock()
			wfs.doFlush(fh, 1000, 1000)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 50; i++ {
			var out fuse.EntryOut
			wfs.Lookup(nil, &fuse.InHeader{NodeId: dirInode}, "fl", &out)
		}
	}()
	wg.Wait()
}

type comboMountFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu            sync.Mutex
	volHost       string
	nextFid       atomic.Int64
	lastCreated   *filer_pb.Entry
	onCreateEntry func(*filer_pb.CreateEntryRequest)
}

func (s *comboMountFilerServer) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	id := s.nextFid.Add(1)
	return &filer_pb.AssignVolumeResponse{
		FileId:   fmt.Sprintf("1,%08x", id),
		Location: &filer_pb.Location{Url: s.volHost, PublicUrl: s.volHost},
	}, nil
}

func (s *comboMountFilerServer) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	s.lastCreated = proto.Clone(req.Entry).(*filer_pb.Entry)
	cb := s.onCreateEntry
	s.mu.Unlock()
	if cb != nil {
		cb(req)
	}
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *comboMountFilerServer) UpdateEntry(context.Context, *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (s *comboMountFilerServer) ListEntries(*filer_pb.ListEntriesRequest, filer_pb.SeaweedFiler_ListEntriesServer) error {
	return nil
}

func (s *comboMountFilerServer) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{
		"1": {Locations: []*filer_pb.Location{{Url: s.volHost, PublicUrl: s.volHost}}},
	}}, nil
}

func startComboMountServer(t *testing.T, volHandler http.HandlerFunc) (*WFS, *comboMountFilerServer) {
	t.Helper()
	util_http.InitGlobalHttpClient()
	var volHost string
	if volHandler != nil {
		volSrv := httptest.NewServer(volHandler)
		t.Cleanup(volSrv.Close)
		volHost = strings.TrimPrefix(volSrv.URL, "http://")
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mf := &comboMountFilerServer{volHost: volHost}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, mf)
	go gSrv.Serve(lis)
	t.Cleanup(gSrv.Stop)

	wfs := testWFS(t)
	wfs.concurrentWriters = util.NewLimitedConcurrentExecutor(4)
	wfs.option.FilerAddresses = []pb.ServerAddress{pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port)}
	wfs.option.GrpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	return wfs, mf
}

// TestComboRegression_MountSetAttrDoFlushAndDataRaces covers ALL 5 mount combo cracks:
//   - P1 #4: SetAttr truncating mixed inline+chunked file to len(Content) < size <= 1 MiB must not zero-pad Content over chunks
//   - P1 #5: doFlush must not double-map FilerToLocal UID/GID when inserting into metaCache
//   - P1 #6: doFlush must preserve chunks appended concurrently by addUploadedChunk
//   - P1 #9: Race-free concurrent GetAttr, Lookup, Read, Write, CopyFileRange, SetAttr, doFlush, AcquireFileHandle, addUploadedChunk
func TestComboRegression_MountSetAttrDoFlushAndDataRaces(t *testing.T) {
	t.Run("SetAttrMixedInlineAndChunkedTruncate", func(t *testing.T) {
		wfs, _ := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/1,00000001" {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("WORLD"))
				return
			}
			w.WriteHeader(http.StatusNotFound)
		})
		fh := wfs.testOpen("/d/mixed_trunc", &filer_pb.Entry{
			Name:    "mixed_trunc",
			Content: []byte("HELLO"),
			Chunks: []*filer_pb.FileChunk{
				{FileId: "1,00000001", Offset: 5, Size: 5, ModifiedTsNs: 100},
			},
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10},
		})
		var out fuse.AttrOut
		if st := wfs.SetAttr(nil, &fuse.SetAttrIn{
			SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh.inode}, Valid: fuse.FATTR_SIZE, Size: 8},
		}, &out); st != fuse.OK {
			t.Fatalf("SetAttr(size=8) failed: %v", st)
		}
		buf := make([]byte, 16)
		n, err := readDataByFileHandle(buf, fh, 0)
		if err != nil {
			t.Fatalf("read after truncate: %v", err)
		}
		if string(buf[:n]) != "HELLOWOR" {
			t.Fatalf("P1 #4 regression: mixed inline+chunked truncate read %q, want \"HELLOWOR\"", string(buf[:n]))
		}
	})

	t.Run("DoFlushUidGidNoDoubleMap", func(t *testing.T) {
		wfs, mf := startComboMountServer(t, nil)
		mapper, err := meta_cache.NewUidGidMapper("1000:2000,500:1000", "1000:2000,500:1000")
		if err != nil {
			t.Fatal(err)
		}
		wfs.option.UidGidMapper = mapper
		wfs.metaCache = meta_cache.NewMetaCache(t.TempDir(), mapper, "/", func(util.FullPath) {}, func(util.FullPath) bool { return true }, wfs.invalidateHandle, wfs.ownMetaEvent)
		t.Cleanup(wfs.metaCache.Shutdown)

		fh := wfs.testOpen("/d/uidfile", &filer_pb.Entry{
			Name:       "uidfile",
			Content:    []byte("abc"),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3, Uid: 1000, Gid: 1000},
		})
		fh.entryLock.Lock()
		fh.dirtyMetadata = true
		fh.entryLock.Unlock()

		if st := wfs.doFlush(fh, 1000, 1000); st != fuse.OK {
			t.Fatalf("doFlush failed: %v", st)
		}
		mf.mu.Lock()
		sentUid := mf.lastCreated.Attributes.Uid
		mf.mu.Unlock()
		if sentUid != 2000 {
			t.Fatalf("filer received UID %d, want 2000", sentUid)
		}
		cached, err := wfs.metaCache.FindEntry(context.Background(), util.FullPath("/d/uidfile"))
		if err != nil {
			t.Fatal(err)
		}
		if cached.Uid != 1000 || cached.Gid != 1000 {
			t.Fatalf("P1 #5 regression: metaCache double-mapped UID/GID to %d/%d, want 1000/1000", cached.Uid, cached.Gid)
		}
	})

	t.Run("DoFlushPreservesConcurrentUploadedChunks", func(t *testing.T) {
		wfs, _ := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"size":4}`))
		})
		fh := wfs.testOpen("/d/racechunk", &filer_pb.Entry{
			Name: "racechunk",
			Chunks: []*filer_pb.FileChunk{
				{FileId: "1,00000001", Offset: 0, Size: 10, ModifiedTsNs: 100},
			},
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10},
		})
		for iter := 0; iter < 40; iter++ {
			fh.entryLock.Lock()
			fh.entry.UpdateEntry(func(e *filer_pb.Entry) {
				e.Chunks = []*filer_pb.FileChunk{
					{FileId: "1,00000001", Offset: 0, Size: 10, ModifiedTsNs: 100},
					{FileId: "1,00000002", Offset: 0, Size: 10, ModifiedTsNs: 200},
				}
			})
			fh.dirtyMetadata = true
			fh.entryLock.Unlock()

			newChunk := &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%08x", 0x1000+iter), Offset: 10, Size: 5, ModifiedTsNs: int64(300 + iter)}
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = wfs.doFlush(fh, 0, 0)
			}()
			go func() {
				defer wg.Done()
				for j := 0; j < iter%7; j++ {
					time.Sleep(time.Microsecond)
				}
				fh.addUploadedChunk(newChunk)
			}()
			wg.Wait()

			fh.entryLock.RLock()
			found := false
			for _, c := range fh.GetEntry().GetChunks() {
				if c.FileId == newChunk.FileId {
					found = true
					break
				}
			}
			fh.entryLock.RUnlock()
			if !found {
				t.Fatalf("P1 #6 regression: iter=%d chunk %s dropped by concurrent doFlush", iter, newChunk.FileId)
			}
		}
	})

	t.Run("ConcurrentCoreOpsRaceFree", func(t *testing.T) {
		wfs, _ := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost || r.Method == http.MethodPut {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"size":4}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("1234567890"))
		})
		dirIno := wfs.inodeToPath.Lookup("/d", 0, true, false, 0, true)
		entryA := &filer_pb.Entry{
			Name:       "stress_a",
			Content:    []byte("hello"),
			Chunks:     []*filer_pb.FileChunk{{FileId: "1,00000001", Offset: 5, Size: 5, ModifiedTsNs: 100}},
			Extended:   map[string][]byte{XATTR_PREFIX + "k1": []byte("v1")},
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10},
		}
		entryB := &filer_pb.Entry{
			Name:       "stress_b",
			Content:    []byte("world"),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5},
		}
		fhA := wfs.testOpen("/d/stress_a", proto.Clone(entryA).(*filer_pb.Entry))
		fhB := wfs.testOpen("/d/stress_b", proto.Clone(entryB).(*filer_pb.Entry))
		entryA.Attributes.Inode = fhA.inode
		entryB.Attributes.Inode = fhB.inode
		_ = wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/d", entryA))
		_ = wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/d", entryB))

		var wg sync.WaitGroup
		stop := make(chan struct{})
		run := func(fn func()) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
						fn()
					}
				}
			}()
		}
		run(func() {
			var out fuse.AttrOut
			wfs.GetAttr(nil, &fuse.GetAttrIn{InHeader: fuse.InHeader{NodeId: fhA.inode}}, &out)
		})
		run(func() {
			var out fuse.EntryOut
			wfs.Lookup(nil, &fuse.InHeader{NodeId: dirIno}, "stress_a", &out)
		})
		run(func() {
			buf := make([]byte, 8)
			_, _ = wfs.Read(nil, &fuse.ReadIn{Fh: uint64(fhA.fh), Offset: 0, Size: 8}, buf)
		})
		run(func() {
			_, _ = wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fhA.fh), Offset: 0, Size: 4}, []byte("abcd"))
		})
		run(func() {
			_ = wfs.doFlush(fhA, 0, 0)
		})
		run(func() {
			_, _ = wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
				FhIn: uint64(fhB.fh), OffIn: 0, FhOut: uint64(fhA.fh), OffOut: 0, Len: 4,
			})
		})
		run(func() {
			_ = wfs.fhMap.AcquireFileHandle(wfs, fhB.inode, proto.Clone(entryB).(*filer_pb.Entry))
			h := wfs.fhMap.AcquireFileHandle(wfs, fhA.inode, hiddenEntry("stress_a", 5))
			h.entryLock.RLock()
			if cur := h.GetEntry().GetEntry(); cur != nil && cur.ContentHidden {
				t.Errorf("AcquireFileHandle regressed unhidden handle back to ContentHidden=true")
			}
			h.entryLock.RUnlock()
		})
		run(func() {
			wfs.invalidateHandle("/d/stress_a", proto.Clone(entryA).(*filer_pb.Entry))
		})
		run(func() {
			_ = wfs.SetXAttr(nil, &fuse.SetXAttrIn{InHeader: fuse.InHeader{NodeId: fhA.inode}}, "k2", []byte("val"))
			_ = wfs.RemoveXAttr(nil, &fuse.InHeader{NodeId: fhA.inode}, "k2")
			dest := make([]byte, 64)
			_, _ = wfs.GetXAttr(nil, &fuse.InHeader{NodeId: fhA.inode}, "k2", dest)
			_, _ = wfs.ListXAttr(nil, &fuse.InHeader{NodeId: fhA.inode}, dest)
		})
		run(func() {
			var out fuse.AttrOut
			wfs.SetAttr(nil, &fuse.SetAttrIn{
				SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fhA.inode}, Valid: fuse.FATTR_MODE, Mode: 0640},
			}, &out)
		})
		var chunkSeq atomic.Int64
		run(func() {
			i := chunkSeq.Add(1)
			fhA.addUploadedChunk(&filer_pb.FileChunk{
				FileId: fmt.Sprintf("1,%08x", i+100), Offset: 10 + i, Size: 1, ModifiedTsNs: 200 + i,
			})
		})

		time.Sleep(350 * time.Millisecond)
		close(stop)
		wg.Wait()
	})
}

// TestRootFix_MountTruncationLocksAndRaces covers Round-3 Step 5 root fixes:
//   - P1 #14: SetAttr(size=0) discards/drains dirtyPages and SetAttr(0<size<cur) flushes before cutting chunks
//   - P1 #15: ChunkedDirtyPages.FlushData clears lastErr so transient upload failure does not brick handle
//   - P1 #16: Opposing concurrent CopyFileRange(A->B) and CopyFileRange(B->A) never AB-BA deadlock
//   - P1 #17: CopyFileRange into inline target preserves prefix/suffix outside [OffOut, OffOut+Len)
//   - P1 #18: Late addUploadedChunk during doFlush CreateEntry RPC keeps dirtyMetadata=true
//   - P1 #19: AcquireHandle WORM check is race-free under concurrent SetAttr/doFlush
//   - P1 #20: UploadPipeline.moveToSealed atomic uploaderCount is race-free under -race
//   - P2 #29: Mixed inline+chunked SetAttr clears stale Md5 and inline promotion uses fh.writeTsNs()
func TestRootFix_MountTruncationLocksAndRaces(t *testing.T) {
	// --- P1 #14: SetAttr(0) & partial SetAttr(size < cur) vs dirtyPages ---
	t.Run("P1_14_SetAttrTruncateSynchronizesDirtyPages", func(t *testing.T) {
		var mu sync.Mutex
		stored := make(map[string][]byte)
		wfs, _ := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost || r.Method == http.MethodPut {
				mr, err := r.MultipartReader()
				var body []byte
				if err == nil {
					if part, perr := mr.NextPart(); perr == nil {
						body, _ = io.ReadAll(part)
					}
				}
				mu.Lock()
				stored[r.URL.Path] = body
				mu.Unlock()
				w.WriteHeader(http.StatusCreated)
				_, _ = fmt.Fprintf(w, `{"size":%d}`, len(body))
				return
			}
			mu.Lock()
			body := stored[r.URL.Path]
			mu.Unlock()
			if body == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
		})

		// 14a: Write dirty pages -> SetAttr(0) -> SetAttr(10) -> Read must return 10 zeros!
		fh1 := wfs.testOpen("/d/t0", &filer_pb.Entry{
			Name:       "t0",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 0},
		})
		if n, st := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh1.fh), Offset: 0, Size: 10}, []byte("SECRETBYTE")); st != fuse.OK || n != 10 {
			t.Fatalf("Write failed: n=%d st=%v", n, st)
		}
		var out fuse.AttrOut
		if st := wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh1.inode}, Valid: fuse.FATTR_SIZE, Size: 0}}, &out); st != fuse.OK {
			t.Fatalf("SetAttr(0) failed: %v", st)
		}
		if st := wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh1.inode}, Valid: fuse.FATTR_SIZE, Size: 10}}, &out); st != fuse.OK {
			t.Fatalf("SetAttr(10) failed: %v", st)
		}
		buf := make([]byte, 10)
		rr, st := wfs.Read(nil, &fuse.ReadIn{Fh: uint64(fh1.fh), Offset: 0, Size: 10}, buf)
		if st != fuse.OK {
			t.Fatalf("Read failed: %v", st)
		}
		got, _ := rr.Bytes(buf)
		if !bytes.Equal(got, make([]byte, 10)) {
			t.Fatalf("P1 #14a regression: SetAttr(0)+extend resurrected dirty bytes %q", got)
		}

		// 14b: Write "0123456789" -> SetAttr(5) -> SetAttr(10) -> Read must return "01234\x00\x00\x00\x00\x00"!
		fh2 := wfs.testOpen("/d/t5", &filer_pb.Entry{
			Name:       "t5",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 0},
		})
		if n, st := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh2.fh), Offset: 0, Size: 10}, []byte("0123456789")); st != fuse.OK || n != 10 {
			t.Fatalf("Write failed: n=%d st=%v", n, st)
		}
		if st := wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh2.inode}, Valid: fuse.FATTR_SIZE, Size: 5}}, &out); st != fuse.OK {
			t.Fatalf("SetAttr(5) failed: %v", st)
		}
		if st := wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh2.inode}, Valid: fuse.FATTR_SIZE, Size: 10}}, &out); st != fuse.OK {
			t.Fatalf("SetAttr(10) failed: %v", st)
		}
		buf2 := make([]byte, 10)
		rr2, st := wfs.Read(nil, &fuse.ReadIn{Fh: uint64(fh2.fh), Offset: 0, Size: 10}, buf2)
		if st != fuse.OK {
			t.Fatalf("Read failed: %v", st)
		}
		got2, _ := rr2.Bytes(buf2)
		want2 := []byte("01234\x00\x00\x00\x00\x00")
		if !bytes.Equal(got2, want2) {
			t.Fatalf("P1 #14b regression: partial SetAttr(5)+extend got %q, want %q", got2, want2)
		}
	})

	// --- P1 #15: Transient upload failure does not permanently brick handle ---
	t.Run("P1_15_TransientFlushErrorRecovers", func(t *testing.T) {
		var failUpload atomic.Bool
		failUpload.Store(true)
		wfs, _ := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			if failUpload.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"size":4}`))
		})
		fh := wfs.testOpen("/d/transient", &filer_pb.Entry{
			Name:       "transient",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 0},
		})
		_, _ = wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: 0, Size: 4}, []byte("aaaa"))
		if st := wfs.doFlush(fh, 0, 0); st != fuse.EIO {
			t.Fatalf("expected EIO during transient upload error, got %v", st)
		}
		failUpload.Store(false)
		_, _ = wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: 0, Size: 4}, []byte("bbbb"))
		if st := wfs.doFlush(fh, 0, 0); st != fuse.OK {
			t.Fatalf("P1 #15 regression: handle stayed permanently bricked after transient upload failure: got %v", st)
		}
	})

	// --- P1 #16 & P1 #17: CopyFileRange opposing concurrency (no AB-BA deadlock) + inline preservation ---
	t.Run("P1_16_And_P1_17_CopyFileRangeLockOrderAndInline", func(t *testing.T) {
		wfs, _ := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"size":10}`))
		})
		fhSrc := wfs.testOpen("/d/cfr_src", &filer_pb.Entry{
			Name:       "cfr_src",
			Content:    []byte("XYZ"),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3},
		})
		fhDst := wfs.testOpen("/d/cfr_dst", &filer_pb.Entry{
			Name:       "cfr_dst",
			Content:    []byte("0123456789"),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10},
		})
		// P1 #17: partial CopyFileRange into inline file preserves surrounding bytes.
		written, st := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
			FhIn: uint64(fhSrc.fh), OffIn: 0, FhOut: uint64(fhDst.fh), OffOut: 3, Len: 3,
		})
		if st != fuse.OK || written != 3 {
			t.Fatalf("CopyFileRange failed: written=%d st=%v", written, st)
		}
		buf := make([]byte, 10)
		rr, st := wfs.Read(nil, &fuse.ReadIn{Fh: uint64(fhDst.fh), Offset: 0, Size: 10}, buf)
		if st != fuse.OK {
			t.Fatalf("Read failed: %v", st)
		}
		got, _ := rr.Bytes(buf)
		if string(got) != "012XYZ6789" {
			t.Fatalf("P1 #17 regression: CopyFileRange wiped inline target bytes: got %q, want %q", got, "012XYZ6789")
		}

		// P1 #16: opposing CopyFileRange(A->B) & CopyFileRange(B->A) never AB-BA deadlock!
		fhA := wfs.testOpen("/d/cfr_a", &filer_pb.Entry{Name: "cfr_a", Content: []byte("aaaa"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4}})
		fhB := wfs.testOpen("/d/cfr_b", &filer_pb.Entry{Name: "cfr_b", Content: []byte("bbbb"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4}})
		done := make(chan struct{})
		go func() {
			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				for i := 0; i < 150; i++ {
					_, _ = wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(fhA.fh), FhOut: uint64(fhB.fh), Len: 4})
				}
			}()
			go func() {
				defer wg.Done()
				for i := 0; i < 150; i++ {
					_, _ = wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{FhIn: uint64(fhB.fh), FhOut: uint64(fhA.fh), Len: 4})
				}
			}()
			wg.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("P1 #16 regression: opposing CopyFileRange(A->B) & CopyFileRange(B->A) AB-BA deadlocked")
		}
	})

	// --- P1 #18: Late addUploadedChunk during doFlush CreateEntry RPC keeps dirtyMetadata=true ---
	t.Run("P1_18_LateChunkDuringCreateEntryKeepsDirtyMetadata", func(t *testing.T) {
		wfs, filerSrv := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"size":4}`))
		})
		fh := wfs.testOpen("/d/latechunk", &filer_pb.Entry{
			Name:       "latechunk",
			Chunks:     []*filer_pb.FileChunk{{FileId: "1,00000001", Offset: 0, Size: 4, ModifiedTsNs: 100}},
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4},
		})
		fh.dirtyMetadata = true
		var injectedOnce atomic.Bool
		filerSrv.mu.Lock()
		filerSrv.onCreateEntry = func(req *filer_pb.CreateEntryRequest) {
			if injectedOnce.CompareAndSwap(false, true) {
				// Simulate a late upload finishing while CreateEntry RPC is in flight.
				fh.addUploadedChunk(&filer_pb.FileChunk{FileId: "1,00000002", Offset: 4, Size: 4, ModifiedTsNs: 200})
			}
		}
		filerSrv.mu.Unlock()
		if st := wfs.doFlush(fh, 0, 0); st != fuse.OK {
			t.Fatalf("first doFlush failed: %v", st)
		}
		fh.entryLock.RLock()
		stillDirty := fh.dirtyMetadata
		fh.entryLock.RUnlock()
		if !stillDirty {
			t.Fatal("P1 #18 regression: doFlush cleared dirtyMetadata despite late addUploadedChunk during CreateEntry RPC")
		}
	})

	// --- P1 #19 & P1 #20: AcquireHandle WORM race + UploadPipeline moveToSealed race ---
	t.Run("P1_19_And_P1_20_AcquireHandleAndUploadPipelineRaceFree", func(t *testing.T) {
		wfs, _ := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"size":16}`))
		})
		wfs.option.ChunkSizeLimit = 16 // small chunk to trigger rapid moveToSealed across writers
		fh := wfs.testOpen("/d/wormrace", &filer_pb.Entry{
			Name:       "wormrace",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 0},
		})
		var wg sync.WaitGroup
		stop := make(chan struct{})
		wg.Add(3)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					h, st := wfs.AcquireHandle(fh.inode, fuse.O_ANYWRITE, 0, 0)
					if st == fuse.OK && h != nil {
						wfs.ReleaseHandle(h.fh)
					}
				}
			}
		}()
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					var out fuse.AttrOut
					wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh.inode}, Valid: fuse.FATTR_MODE, Mode: 0644}}, &out)
				}
			}
		}()
		go func() {
			defer wg.Done()
			payload := bytes.Repeat([]byte("Z"), 64)
			for i := 0; i < 30; i++ {
				_, _ = wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: uint64(i * 16), Size: uint32(len(payload))}, payload)
				_ = wfs.doFlush(fh, 0, 0)
			}
			close(stop)
		}()
		wg.Wait()
	})

	// --- P2 #29: Mixed inline+chunked SetAttr clears Md5 and inline promotion uses fh.writeTsNs() ---
	t.Run("P2_29_MixedInlineMd5AndWriteTsNs", func(t *testing.T) {
		wfs, _ := startComboMountServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"size":5}`))
		})
		futureTs := time.Now().Add(time.Hour).UnixNano()
		origMd5 := md5.Sum([]byte("hello"))
		fh := wfs.testOpen("/d/mixed", &filer_pb.Entry{
			Name:       "mixed",
			Content:    []byte("hello"),
			Chunks:     []*filer_pb.FileChunk{{FileId: "1,00000001", Offset: 0, Size: 5, ModifiedTsNs: futureTs}},
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Md5: origMd5[:]},
		})
		var out fuse.AttrOut
		// 29a: Extend within maxInlineExtendBytes on mixed inline+chunked file MUST clear stale Md5.
		if st := wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh.inode}, Valid: fuse.FATTR_SIZE, Size: 10}}, &out); st != fuse.OK {
			t.Fatalf("SetAttr(10) failed: %v", st)
		}
		if len(fh.GetEntry().GetEntry().Attributes.Md5) != 0 {
			t.Fatalf("P2 #29a regression: mixed inline+chunked SetAttr kept stale Md5 %x", fh.GetEntry().GetEntry().Attributes.Md5)
		}
		// 29b: Extend past maxInlineExtendBytes promotes inline content with ModifiedTsNs > futureTs!
		if st := wfs.SetAttr(nil, &fuse.SetAttrIn{SetAttrInCommon: fuse.SetAttrInCommon{InHeader: fuse.InHeader{NodeId: fh.inode}, Valid: fuse.FATTR_SIZE, Size: maxInlineExtendBytes + 1024}}, &out); st != fuse.OK {
			t.Fatalf("SetAttr(extend) failed: %v", st)
		}
		chunks := fh.GetEntry().GetEntry().GetChunks()
		if len(chunks) < 2 || chunks[len(chunks)-1].ModifiedTsNs <= futureTs {
			t.Fatalf("P2 #29b regression: promoted inline chunk ModifiedTsNs=%d not > existing future chunk ts=%d", chunks[len(chunks)-1].ModifiedTsNs, futureTs)
		}
	})
}
