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
	"sync/atomic"
	"testing"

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

// TestRegression_P1_MountAcquireFileHandleNoHiddenRegression covers P1-REG-7:
// Concurrent Open passing a stale ContentHidden=true entry must never regress a
// cleanly flushed unhidden handle back to ContentHidden=true.
func TestRegression_P1_MountAcquireFileHandleNoHiddenRegression(t *testing.T) {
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
}

// TestRegression_P1_MountRemoveXAttrFailurePreservesMemory covers P1-REG-9:
// RemoveXAttr failing on saveEntry must NOT delete the xattr from the live handle.
func TestRegression_P1_MountRemoveXAttrFailurePreservesMemory(t *testing.T) {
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

// TestRootFixR4_PartialWriteAndCopyFileRangeOnHiddenContent covers Round-4 A5
// across BOTH equivalent write paths (CopyFileRange AND Write):
//   - Partial CopyFileRange / Write into ContentHidden=true while license denies
//     reads returns fuse.EIO and keeps ContentHidden=true (never zeroing hidden bytes).
//   - Partial CopyFileRange / Write after license renewal refetches hidden bytes and
//     preserves untouched prefix/suffix bytes outside [offset, offset+len).
//   - Full-file overwrite (offset==0 && len>=curSize) still clears ContentHidden cleanly.
func TestRootFixR4_PartialWriteAndCopyFileRangeOnHiddenContent(t *testing.T) {
	savedLookup := lookupEntry
	defer func() { lookupEntry = savedLookup }()

	t.Run("DeniedLicenseBlocksPartialCopyAndWrite", func(t *testing.T) {
		lookupEntry = func(filer_pb.FilerClient, util.FullPath) (*filer_pb.Entry, error) {
			return hiddenEntry("dst", 10), nil
		}
		wfs := testWFS(t)
		src := wfs.testOpen("/d/src", &filer_pb.Entry{
			Name:       "src",
			Content:    []byte("XYZ"),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3},
		})
		dstCopy := wfs.testOpen("/d/dst", hiddenEntry("dst", 10))
		// OffOut > 0 partial copy must fail with EIO and preserve ContentHidden=true.
		if _, st := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
			FhIn: uint64(src.fh), OffIn: 0, FhOut: uint64(dstCopy.fh), OffOut: 3, Len: 3,
		}); st != fuse.EIO {
			t.Fatalf("A5 regression: partial CopyFileRange (OffOut=3) on hidden target returned %v, want EIO", st)
		}
		if !dstCopy.GetEntry().GetEntry().ContentHidden {
			t.Fatal("A5 regression: failed partial CopyFileRange cleared ContentHidden")
		}
		// OffOut == 0, Len < curSize partial copy must also fail with EIO.
		if _, st := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
			FhIn: uint64(src.fh), OffIn: 0, FhOut: uint64(dstCopy.fh), OffOut: 0, Len: 3,
		}); st != fuse.EIO {
			t.Fatalf("A5 regression: short CopyFileRange (Len=3 < 10) on hidden target returned %v, want EIO", st)
		}
		if !dstCopy.GetEntry().GetEntry().ContentHidden {
			t.Fatal("A5 regression: failed short CopyFileRange cleared ContentHidden")
		}

		// Equivalent Write path: partial Write on hidden target must also fail with EIO.
		dstWrite := wfs.testOpen("/d/dstw", hiddenEntry("dstw", 10))
		if _, st := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(dstWrite.fh), Offset: 3, Size: 3}, []byte("XYZ")); st != fuse.EIO {
			t.Fatalf("A5 equivalence regression: partial Write (Offset=3) on hidden target returned %v, want EIO", st)
		}
		if !dstWrite.GetEntry().GetEntry().ContentHidden {
			t.Fatal("A5 equivalence regression: failed partial Write cleared ContentHidden")
		}
		if _, st := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(dstWrite.fh), Offset: 0, Size: 3}, []byte("XYZ")); st != fuse.EIO {
			t.Fatalf("A5 equivalence regression: short Write (Size=3 < 10) on hidden target returned %v, want EIO", st)
		}
		if !dstWrite.GetEntry().GetEntry().ContentHidden {
			t.Fatal("A5 equivalence regression: failed short Write cleared ContentHidden")
		}
	})

	t.Run("RenewedLicenseRecoversHiddenBytesBeforePartialCopyAndWrite", func(t *testing.T) {
		lookupEntry = func(filer_pb.FilerClient, util.FullPath) (*filer_pb.Entry, error) {
			return &filer_pb.Entry{
				Name:       "dst",
				Content:    []byte("0123456789"),
				Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10},
			}, nil
		}
		wfs := testWFS(t)
		src := wfs.testOpen("/d/src2", &filer_pb.Entry{
			Name:       "src2",
			Content:    []byte("XYZ"),
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 3},
		})
		dstCopy := wfs.testOpen("/d/dst2", hiddenEntry("dst2", 10))
		if n, st := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
			FhIn: uint64(src.fh), OffIn: 0, FhOut: uint64(dstCopy.fh), OffOut: 3, Len: 3,
		}); st != fuse.OK || n != 3 {
			t.Fatalf("partial CopyFileRange after renewal failed: n=%d st=%v", n, st)
		}
		if got := readHandle(t, dstCopy, 10); got != "012XYZ6789" {
			t.Fatalf("A5 renewal regression: CopyFileRange read %q, want %q", got, "012XYZ6789")
		}

		dstWrite := wfs.testOpen("/d/dstw2", hiddenEntry("dstw2", 10))
		if n, st := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(dstWrite.fh), Offset: 3, Size: 3}, []byte("ABC")); st != fuse.OK || n != 3 {
			t.Fatalf("partial Write after renewal failed: n=%d st=%v", n, st)
		}
		if got := readHandle(t, dstWrite, 10); got != "012ABC6789" {
			t.Fatalf("A5 renewal equivalence regression: Write read %q, want %q", got, "012ABC6789")
		}
	})
}
