package mount

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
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
