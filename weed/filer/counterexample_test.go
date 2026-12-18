package filer_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb"
	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestCounterexample_Filer_P1_7_BootstrapUTCMidnightCrashLoop
// Proves that a fresh filer starting at 00:00:30 UTC (so since = now - 1m lands
// on the previous UTC day) fails permanently against a peer whose earliest log
// is today's UTC day.
func TestCounterexample_Filer_P1_7_BootstrapUTCMidnightCrashLoop(t *testing.T) {
	peer, addr := startBootstrapPeer(t)
	peer.mu.Lock()
	peer.logDays = []string{"2026-12-07"} // peer started fresh today after 00:00 UTC
	peer.mu.Unlock()

	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()

	f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8889"), "", "", "", "", 0, nil)
	f.SetStore(store)

	// Fresh filer starts at 2026-12-07 00:00:30 UTC; cut = now - 1m = 2026-12-06 23:59:30 UTC.
	since := time.Date(2026, 12, 7, 0, 0, 30, 0, time.UTC).Add(-filer.LogFlushInterval)
	err := f.MaybeBootstrapFromOnePeer(context.Background(), pb.ServerAddress("127.0.0.1:8889"), []*master_pb.ClusterNodeUpdate{
		{Address: string(addr)},
	}, since)
	if err != nil {
		t.Fatalf("COUNTEREXAMPLE [Filer P1-7]: fresh filer starting at 00:00:30 UTC permanently fails bootstrap against fresh peer: %v", err)
	}
}

// TestCounterexample_DataPath_P1_3_ViewFromChunksNilPanicOnManifestDenied
// Proves that ViewFromChunks panics with nil-pointer dereference when a chunk
// manifest read receives HTTP 403 ErrLicenseDenied.
func TestCounterexample_DataPath_P1_3_ViewFromChunksNilPanicOnManifestDenied(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(license.ReasonHeader, string(license.ReasonExpired))
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	lookup := func(fileId string) ([]string, error) {
		return []string{srv.URL + "/" + fileId}, nil
	}
	chunks := []*filer_pb.FileChunk{
		{FileId: "1,01", Offset: 0, Size: 100, IsChunkManifest: true},
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("COUNTEREXAMPLE [DataPath P1-3]: ViewFromChunks panicked on manifest ErrLicenseDenied: %v", r)
		}
	}()
	// Ensure NonOverlappingVisibleIntervals fails with error (not nil) and ViewFromChunks doesn't panic.
	if _, err := filer.NonOverlappingVisibleIntervals(lookup, chunks, 0, 100); err == nil {
		t.Fatal("precondition: expected manifest error")
	} else if !errors.Is(err, errors.New("")) && err != nil {
		_ = filer.ViewFromChunks(lookup, chunks, 0, 100)
	}
}

// TestRegression_P0_CanRenameBlocksRootAndNormalizesDirBucketsPath covers P0-REG-2
// (root "/" self-move into "/etc" or any child) and DirBucketsPath normalization
// (nested "/custom/buckets" ancestor moves, trailing slash "/buckets/", and empty DirBucketsPath).
func TestRegression_P0_CanRenameBlocksRootAndNormalizesDirBucketsPath(t *testing.T) {
	f := &filer.Filer{DirBucketsPath: "/buckets"}
	if err := f.CanRename(util.FullPath("/"), util.FullPath("/etc"), ""); err == nil {
		t.Fatal("P0-REG-2 regression: CanRename(\"/\", \"/etc\", \"\") allowed moving root directory into /etc")
	}
	if err := f.CanRename(util.FullPath("/"), util.FullPath("/data"), ""); err == nil {
		t.Fatal("P0-REG-2 regression: CanRename(\"/\", \"/data\", \"\") allowed moving root directory")
	}
	if err := f.CanRename(util.FullPath("/"), util.FullPath("/etc"), "buckets"); err == nil {
		t.Fatal("CanRename(\"/\", \"/etc\", \"buckets\") must block moving buckets root")
	}

	// Nested DirBucketsPath: moving ancestor "/custom" would move the entire buckets tree.
	nested := &filer.Filer{DirBucketsPath: "/custom/buckets"}
	if err := nested.CanRename(util.FullPath("/"), util.FullPath("/etc"), "custom"); err == nil {
		t.Fatal("CanRename must block moving ancestor of nested DirBucketsPath (/custom/buckets)")
	}
	if err := nested.CanRename(util.FullPath("/custom/buckets"), util.FullPath("/etc"), "prod"); err == nil {
		t.Fatal("CanRename must block moving bucket out of nested DirBucketsPath")
	}

	// Trailing slash in DirBucketsPath must not break bucket detection.
	trailing := &filer.Filer{DirBucketsPath: "/buckets/"}
	if got := trailing.DetectBucket(util.FullPath("/buckets/prod/a.txt")); got != "prod" {
		t.Fatalf("DetectBucket with trailing slash DirBucketsPath got %q, want %q", got, "prod")
	}
	if err := trailing.CanRename(util.FullPath("/buckets"), util.FullPath("/etc"), "prod"); err == nil {
		t.Fatal("CanRename with trailing slash DirBucketsPath must block moving bucket into /etc")
	}

	// Empty DirBucketsPath must return no bucket and allow normal non-bucket renames.
	empty := &filer.Filer{DirBucketsPath: ""}
	if got := empty.DetectBucket(util.FullPath("/data/a.txt")); got != "" {
		t.Fatalf("DetectBucket with empty DirBucketsPath got %q, want empty", got)
	}
	if err := empty.CanRename(util.FullPath("/dir1"), util.FullPath("/dir2"), "file.txt"); err != nil {
		t.Fatalf("CanRename with empty DirBucketsPath unexpectedly blocked normal rename: %v", err)
	}

	// P2 #10: CanRenameEntry must catch path separators / ".." inside newName.
	if err := f.CanRenameEntry(util.FullPath("/data"), "a.txt", util.FullPath("/buckets"), "prod/a.txt"); err == nil {
		t.Fatal("P2 #10 regression: CanRenameEntry allowed cross-collection move via newName=prod/a.txt")
	}
	if err := f.CanRenameEntry(util.FullPath("/data"), "dir", util.FullPath("/"), "data/dir/sub"); err == nil {
		t.Fatal("P2 #10 regression: CanRenameEntry allowed self-subdir move via newName=data/dir/sub")
	}
	if err := f.CanRenameEntry(util.FullPath("/data"), "a.txt", util.FullPath("/"), ""); err == nil {
		t.Fatal("P2 #10 regression: CanRenameEntry allowed moving onto root directory")
	}

	// Root-fix P0 #1: relative paths must be rejected in CanRename and CanRenameEntry.
	for _, tc := range []struct {
		src, oldName, dst, newName string
	}{
		{"data", "a.txt", "/etc", "a.txt"},
		{"/data", "a.txt", "etc", "exfil.txt"},
		{"/data", "a.txt", ".", "boom"},
		{"/data", "a.txt", "", "boom"},
		{"", "a.txt", "/data", "b.txt"},
	} {
		if err := f.CanRenameEntry(util.FullPath(tc.src), tc.oldName, util.FullPath(tc.dst), tc.newName); err == nil {
			t.Fatalf("P0 #1 regression: CanRenameEntry accepted relative path (%q/%q -> %q/%q)", tc.src, tc.oldName, tc.dst, tc.newName)
		}
		if err := f.CanRename(util.FullPath(tc.src), util.FullPath(tc.dst), tc.oldName); err == nil {
			t.Fatalf("P0 #1 regression: CanRename accepted relative path (%q/%q -> %q)", tc.src, tc.oldName, tc.dst)
		}
	}

	// Root-fix P0 #2: moving onto DirBucketsPath (/buckets/.) must be rejected.
	if err := f.CanRenameEntry(util.FullPath("/data"), "dir", util.FullPath("/buckets"), "."); err == nil {
		t.Fatal("P0 #2 regression: CanRenameEntry allowed moving /data/dir onto /buckets/.")
	}
	if err := f.CanRename(util.FullPath("/data"), util.FullPath("/buckets"), "dir"); err == nil {
		t.Fatal("P0 #2 regression: CanRename allowed moving /data/dir into /buckets")
	}
}

// TestRegression_P0_BootstrapIntraDayCheckParsesRealLogFilenames covers P0-REG-5:
// real metadata log files are named "HH-MM.%08x" (e.g. "14-30.1234abcd").
// checkBootstrapLogCoverage must strip the signature suffix before time.Parse so
// same-day log pruning is actually detected.
func TestRegression_P0_BootstrapIntraDayCheckParsesRealLogFilenames(t *testing.T) {
	peer, addr := startBootstrapPeer(t)
	peer.mu.Lock()
	peer.logDays = []string{"2026-12-08"}
	peer.logFiles = map[string][]string{
		"2026-12-08": {"14-30.1234abcd", "15-00.5678ef01"},
	}
	peer.mu.Unlock()

	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()

	f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8889"), "", "", "", "", 0, nil)
	f.SetStore(store)

	// Cut is 10:00:00Z, but peer's earliest log file on 2026-12-08 is 14-30.1234abcd (4.5h later).
	cut := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	err := f.MaybeBootstrapFromOnePeer(context.Background(), pb.ServerAddress("127.0.0.1:8889"), []*master_pb.ClusterNodeUpdate{
		{Address: string(addr)},
	}, cut)
	if err == nil {
		t.Fatal("P0-REG-5 regression: MaybeBootstrapFromOnePeer accepted pruned same-day logs (earliest 14-30.1234abcd > cut 10:00:00Z)")
	}
}

type staticLookupMasterClient struct {
	fn wdclient.LookupFileIdFunctionType
}

func (s staticLookupMasterClient) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return s.fn
}

// TestRegression_P0_UntruncatedCorruptGzipDoesNotStreamResumeCorruptData covers P0-REM-2:
// When replica 1 serves an untruncated gzip payload whose CRC32 fails after emitting
// corrupt bytes, ReadUrlAsStreamWithHeader must return retryable=false so
// StreamContent / retriedStreamFetchChunkData fails with an error instead of
// resuming from replica 2 past the corrupt prefix and returning err==nil.
func TestRegression_P0_UntruncatedCorruptGzipDoesNotStreamResumeCorruptData(t *testing.T) {
	util_http.InitGlobalHttpClient()

	goodPayload := bytes.Repeat([]byte("GOOD"), 64) // 256 bytes
	badPayload := bytes.Repeat([]byte("BAD!"), 64)  // 256 bytes

	gzipBytes := func(p []byte) []byte {
		var b bytes.Buffer
		gw := gzip.NewWriter(&b)
		_, _ = gw.Write(p)
		_ = gw.Close()
		return b.Bytes()
	}
	goodGzip := gzipBytes(goodPayload)
	corruptGzip := gzipBytes(badPayload)
	// Flip a bit in the trailing CRC32 so gzip emits all 256 bytes of badPayload
	// before returning gzip.ErrChecksum on Read.
	corruptGzip[len(corruptGzip)-6] ^= 0xff

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		if r.URL.Path == "/corrupt" {
			_, _ = w.Write(corruptGzip)
			return
		}
		_, _ = w.Write(goodGzip)
	}))
	defer srv.Close()

	mc := staticLookupMasterClient{
		fn: func(string) ([]string, error) {
			return []string{srv.URL + "/corrupt", srv.URL + "/good"}, nil
		},
	}
	chunks := []*filer_pb.FileChunk{
		{FileId: "1,01", Offset: 0, Size: uint64(len(goodPayload)), IsCompressed: true},
	}

	var out bytes.Buffer
	err := filer.StreamContent(mc, &out, chunks, 0, int64(len(goodPayload)))
	if err == nil {
		t.Fatalf("P0-REM-2 regression: StreamContent returned err==nil after corrupt untruncated gzip replica; out=%q", out.String()[:min(32, out.Len())])
	}
}

// TestRegression_P1_BootstrapLogCoveragePaginatesAndPropagatesIntraDayError covers P1-REM-10:
// 1. checkBootstrapLogCoverage paginates beyond 1000 entries to find day directories.
// 2. Transient intra-day ListEntries errors (e.g. Unavailable) fail closed instead of
//    being silently ignored.
func TestRegression_P1_BootstrapLogCoveragePaginatesAndPropagatesIntraDayError(t *testing.T) {
	// Part 1: >1000 non-date entries precede the earliest day "2026-12-08".
	peer1, addr1 := startBootstrapPeer(t)
	days := make([]string, 0, 1051)
	for i := 0; i < 1050; i++ {
		days = append(days, fmt.Sprintf("0000-junk-%04d", i))
	}
	days = append(days, "2026-12-08")
	peer1.mu.Lock()
	peer1.logDays = days
	peer1.mu.Unlock()

	store1 := &leveldb.LevelDBStore{}
	if err := store1.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	defer store1.Shutdown()
	f1 := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8889"), "", "", "", "", 0, nil)
	f1.SetStore(store1)

	cut := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	if err := f1.MaybeBootstrapFromOnePeer(context.Background(), pb.ServerAddress("127.0.0.1:8889"), []*master_pb.ClusterNodeUpdate{{Address: string(addr1)}}, cut); err == nil {
		t.Fatal("P1-REM-10 regression: checkBootstrapLogCoverage missed day directory past 1000-entry page boundary")
	}

	// Part 2: Intra-day ListEntries returns Unavailable -> must fail bootstrap (not swallow error).
	peer2, addr2 := startBootstrapPeer(t)
	peer2.mu.Lock()
	peer2.logDays = []string{"2026-12-08"}
	peer2.listErr = map[string]error{
		filer.SystemLogDir + "/2026-12-08": status.Error(codes.Unavailable, "peer busy"),
	}
	peer2.mu.Unlock()

	store2 := &leveldb.LevelDBStore{}
	if err := store2.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	defer store2.Shutdown()
	f2 := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8889"), "", "", "", "", 0, nil)
	f2.SetStore(store2)

	sameDayCut := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	if err := f2.MaybeBootstrapFromOnePeer(context.Background(), pb.ServerAddress("127.0.0.1:8889"), []*master_pb.ClusterNodeUpdate{{Address: string(addr2)}}, sameDayCut); err == nil {
		t.Fatal("P1-REM-10 regression: checkBootstrapLogCoverage silently swallowed intra-day Unavailable error")
	}
}

// TestRegression_P1_MetaAggregatorPreservesHiddenEventRollback covers P1-REM-11:
// When a peer sends an out-of-order or same-nanosecond hidden-content event
// (resp.TsNs <= lastTsNs), MetaAggregator must roll lastTsNs back to resp.TsNs-1
// and loopSubscribeToOneFiler must preserve that rollback across reconnects.
func TestRegression_P1_MetaAggregatorPreservesHiddenEventRollback(t *testing.T) {
	peer, addr := startBootstrapPeer(t)
	peer.mu.Lock()
	peer.events = []*filer_pb.SubscribeMetadataResponse{
		{
			Directory: "/d",
			TsNs:      200,
			EventNotification: &filer_pb.EventNotification{
				NewParentPath: "/d",
				NewEntry:      &filer_pb.Entry{Name: "ok.txt", Content: []byte("ok"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 2}},
			},
		},
		{
			Directory: "/d",
			TsNs:      150, // out-of-order (< 200) and hidden!
			EventNotification: &filer_pb.EventNotification{
				NewParentPath: "/d",
				NewEntry:      &filer_pb.Entry{Name: "secret.txt", ContentHidden: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 6}},
			},
		},
	}
	peer.mu.Unlock()

	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()

	f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8889"), "", "", "", "", 0, nil)
	f.SetStore(store)
	ma := filer.NewMetaAggregator(f, pb.ServerAddress("127.0.0.1:8889"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(addr), IsAdd: true}, time.Unix(0, 100))
	defer ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(addr), IsAdd: false}, time.Unix(0, 100))

	// Wait for at least 2 SubscribeLocalMetadata attempts (initial + reconnect after ErrContentHidden).
	deadline := time.Now().Add(5 * time.Second)
	var since []int64
	for time.Now().Before(deadline) {
		peer.mu.Lock()
		since = append([]int64(nil), peer.sinceNs...)
		peer.mu.Unlock()
		if len(since) >= 2 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if len(since) < 2 {
		t.Fatalf("expected >=2 subscribe attempts, got %v", since)
	}
	if since[1] != 149 {
		t.Fatalf("P1-REM-11 regression: reconnect SinceNs=%d (history=%v), want 149 so out-of-order hidden event at 150 is replayed", since[1], since)
	}
}

// TestRegression_P1_ChunkStreamReaderSeekReturnsInitErr covers P1-REM-12:
// ChunkStreamReader.Seek must return initErr (e.g. ErrLicenseDenied from manifest
// resolution) so http.ServeContent never responds with HTTP 200 and 0 bytes.
func TestRegression_P1_ChunkStreamReaderSeekReturnsInitErr(t *testing.T) {
	util_http.InitGlobalHttpClient()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(license.ReasonHeader, string(license.ReasonExpired))
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()

	fc := &staticLookupFilerClient{volHost: srv.URL[len("http://"):]}
	chunks := []*filer_pb.FileChunk{
		{FileId: "1,01", Offset: 0, Size: 100, IsChunkManifest: true},
	}
	reader := filer.NewChunkStreamReader(fc, chunks)
	if _, err := reader.Seek(0, io.SeekEnd); !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("P1-REM-12 regression: ChunkStreamReader.Seek returned err=%v, want ErrLicenseDenied", err)
	}
}

type staticLookupFilerClient struct {
	volHost string
}

func (c *staticLookupFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(&staticLookupFilerGRPC{volHost: c.volHost})
}
func (c *staticLookupFilerClient) AdjustedUrl(loc *filer_pb.Location) string { return loc.Url }
func (c *staticLookupFilerClient) GetDataCenter() string                     { return "" }

type staticLookupFilerGRPC struct {
	filer_pb.SeaweedFilerClient
	volHost string
}

func (c *staticLookupFilerGRPC) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest, ...grpc.CallOption) (*filer_pb.LookupVolumeResponse, error) {
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{
		"1": {Locations: []*filer_pb.Location{{Url: c.volHost, PublicUrl: c.volHost}}},
	}}, nil
}

type comboHookSubPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	sig     int32
	sinceNs []int64
	fn      func(attempt int, req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error
}

func (p *comboHookSubPeer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Signature: p.sig}, nil
}

func (p *comboHookSubPeer) SubscribeLocalMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	p.mu.Lock()
	p.sinceNs = append(p.sinceNs, req.SinceNs)
	attempt := len(p.sinceNs)
	p.mu.Unlock()
	return p.fn(attempt, req, stream)
}

func (p *comboHookSubPeer) waitAttempts(t *testing.T, want int) []int64 {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		got := append([]int64(nil), p.sinceNs...)
		p.mu.Unlock()
		if len(got) >= want {
			return got
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d subscribe attempts", want)
	return nil
}

func startComboHookSubPeer(t *testing.T, sig int32, fn func(attempt int, req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error) (*comboHookSubPeer, pb.ServerAddress) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &comboHookSubPeer{sig: sig, fn: fn}
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, p)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	port := lis.Addr().(*net.TCPAddr).Port
	return p, pb.NewServerAddress("127.0.0.1", port-10000, port)
}

type comboMultiHostFilerClient struct {
	hosts []string
}

func (c *comboMultiHostFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(&comboMultiHostFilerGRPC{hosts: c.hosts})
}
func (c *comboMultiHostFilerClient) AdjustedUrl(loc *filer_pb.Location) string { return loc.Url }
func (c *comboMultiHostFilerClient) GetDataCenter() string                     { return "" }

type comboMultiHostFilerGRPC struct {
	filer_pb.SeaweedFilerClient
	hosts []string
}

func (c *comboMultiHostFilerGRPC) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest, ...grpc.CallOption) (*filer_pb.LookupVolumeResponse, error) {
	locs := make([]*filer_pb.Location, 0, len(c.hosts))
	for _, h := range c.hosts {
		locs = append(locs, &filer_pb.Location{Url: h, PublicUrl: h})
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{"1": {Locations: locs}}}, nil
}

type failWriteWriter struct {
	failErr error
}

func (w *failWriteWriter) Write([]byte) (int, error) { return 0, w.failErr }

type staticLookupFn wdclient.LookupFileIdFunctionType

func (f staticLookupFn) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return wdclient.LookupFileIdFunctionType(f)
}

// TestComboRegression_FilerMetaAggregatorBootstrapAndStream covers:
//   - P1 #8: Persisted KV offset must never clobber ErrContentHidden rollback (pre-seeded or fresh store)
//   - P2 #13: Empty pruned earliest day dir must not bypass checkBootstrapLogCoverage
//   - P1 #10: ChunkStreamReader.prepareBufferFor must not lose ErrLicenseDenied on concurrent/out-of-order ReadAt
//   - P3 #16: ChunkStreamReader.Read(nil) on denied manifest returns initErr
//   - P2 #6: ChunkStreamReader fails over from corrupt-gzip replica 1 to healthy replica 2
//   - P1 #12: StreamContent/retriedStreamFetchChunkData must return writer.Write ENOSPC errors
func TestComboRegression_FilerMetaAggregatorBootstrapAndStream(t *testing.T) {
	makeEvent := func(ts int64, name string, hidden bool) *filer_pb.SubscribeMetadataResponse {
		e := &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 4}}
		if hidden {
			e.ContentHidden = true
		} else {
			e.Content = []byte("data")
		}
		return &filer_pb.SubscribeMetadataResponse{
			Directory: "/d", TsNs: ts,
			EventNotification: &filer_pb.EventNotification{NewParentPath: "/d", NewEntry: e},
		}
	}

	// P1 #8a: Pre-seeded KV=1000, mid-stream KV=2000, out-of-order hidden event at 1001 -> rolls back to 1000.
	t.Run("MetaAggregatorPersistedOffsetRollbackToPrev", func(t *testing.T) {
		store := &leveldb.LevelDBStore{}
		if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
			t.Fatal(err)
		}
		defer store.Shutdown()
		f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), "127.0.0.1:8889", "", "", "", "", 0, nil)
		f.SetStore(store)
		const peerSig int32 = 888881
		key := filer.GetPeerMetaOffsetKey(peerSig)
		putOff := func(v uint64) {
			b := make([]byte, 8)
			util.Uint64toBytes(b, v)
			_ = f.Store.KvPut(context.Background(), key, b)
		}
		putOff(1000)

		peer, addr := startComboHookSubPeer(t, peerSig, func(attempt int, _ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
			if attempt == 1 {
				_ = stream.Send(makeEvent(2000, "ok.txt", false))
				deadline := time.Now().Add(2 * time.Second)
				for time.Now().Before(deadline) {
					if _, err := f.FindEntry(context.Background(), "/d/ok.txt"); err == nil {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				putOff(2000)
				_ = stream.Send(makeEvent(1001, "hid.txt", true))
			}
			<-stream.Context().Done()
			return nil
		})
		ma := filer.NewMetaAggregator(f, "127.0.0.1:8889", grpc.WithTransportCredentials(insecure.NewCredentials()))
		ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(addr), IsAdd: true}, time.Unix(0, 1000))
		defer ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(addr), IsAdd: false}, time.Unix(0, 1000))
		since := peer.waitAttempts(t, 2)
		if since[1] != 1000 {
			t.Fatalf("P1 #8a regression: reconnect SinceNs=%d, want 1000", since[1])
		}
	})

	// P1 #8b: Fresh store (no initial KV key), mid-stream KV=2000, same-ns hidden at 2000 -> rolls back to 1999.
	t.Run("MetaAggregatorFreshStoreRollbackPersisted", func(t *testing.T) {
		store := &leveldb.LevelDBStore{}
		if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
			t.Fatal(err)
		}
		defer store.Shutdown()
		f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), "127.0.0.1:8889", "", "", "", "", 0, nil)
		f.SetStore(store)
		const peerSig int32 = 888882
		key := filer.GetPeerMetaOffsetKey(peerSig)

		peer, addr := startComboHookSubPeer(t, peerSig, func(attempt int, _ *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
			if attempt == 1 {
				_ = stream.Send(makeEvent(2000, "ok2.txt", false))
				deadline := time.Now().Add(2 * time.Second)
				for time.Now().Before(deadline) {
					if _, err := f.FindEntry(context.Background(), "/d/ok2.txt"); err == nil {
						break
					}
					time.Sleep(5 * time.Millisecond)
				}
				b := make([]byte, 8)
				util.Uint64toBytes(b, 2000)
				_ = f.Store.KvPut(context.Background(), key, b)
				_ = stream.Send(makeEvent(2000, "same_ns_hid.txt", true))
			}
			<-stream.Context().Done()
			return nil
		})
		ma := filer.NewMetaAggregator(f, "127.0.0.1:8889", grpc.WithTransportCredentials(insecure.NewCredentials()))
		ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(addr), IsAdd: true}, time.Unix(0, 1000))
		defer ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(addr), IsAdd: false}, time.Unix(0, 1000))
		since := peer.waitAttempts(t, 2)
		if since[1] != 1999 {
			t.Fatalf("P1 #8b regression: reconnect SinceNs=%d, want 1999", since[1])
		}
	})

	// P2 #13: Empty pruned earliest day dir must not mask missing logs.
	t.Run("BootstrapEmptyPrunedDayDirRejected", func(t *testing.T) {
		peer, addr := startBootstrapPeer(t)
		peer.mu.Lock()
		peer.logDays = []string{"2026-12-08", "2026-12-09"}
		peer.logFiles = map[string][]string{
			"2026-12-08": {},
			"2026-12-09": {"00-00.1234abcd"},
		}
		peer.mu.Unlock()
		store := &leveldb.LevelDBStore{}
		if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
			t.Fatal(err)
		}
		defer store.Shutdown()
		f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), "127.0.0.1:8889", "", "", "", "", 0, nil)
		f.SetStore(store)
		cut := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
		if err := f.MaybeBootstrapFromOnePeer(context.Background(), "127.0.0.1:8889", []*master_pb.ClusterNodeUpdate{{Address: string(addr)}}, cut); err == nil {
			t.Fatal("P2 #13 regression: empty pruned earliest day dir bypassed bootstrap log coverage check")
		}
	})

	// P1 #10 & P3 #16: ChunkStreamReader ReadAt after chunk-2 ErrLicenseDenied + Read(nil) on denied manifest.
	t.Run("ChunkStreamReaderReadAtDeniedAndReadNil", func(t *testing.T) {
		util_http.InitGlobalHttpClient()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/1,01" {
				_, _ = w.Write([]byte("AAAA"))
				return
			}
			w.Header().Set(license.ReasonHeader, string(license.ReasonExpired))
			w.WriteHeader(http.StatusForbidden)
		}))
		defer srv.Close()
		fc := &staticLookupFilerClient{volHost: srv.URL[len("http://"):]}

		// ReadAt on chunk 2 fails with ErrLicenseDenied -> subsequent ReadAt on chunk 1 MUST succeed (not io.EOF)!
		r := filer.NewChunkStreamReader(fc, []*filer_pb.FileChunk{
			{FileId: "1,01", Offset: 0, Size: 4},
			{FileId: "1,02", Offset: 4, Size: 4},
		})
		buf := make([]byte, 4)
		if _, err := r.ReadAt(buf, 4); !errors.Is(err, util_http.ErrLicenseDenied) {
			t.Fatalf("ReadAt chunk 2 err=%v, want ErrLicenseDenied", err)
		}
		n, err := r.ReadAt(buf, 0)
		if err != nil || n != 4 || string(buf) != "AAAA" {
			t.Fatalf("P1 #10 regression: ReadAt chunk 1 after chunk 2 denial returned (%d, %q, %v)", n, string(buf), err)
		}
		// Repeat chunk 2 ReadAt -> must STILL return ErrLicenseDenied!
		if _, err := r.ReadAt(buf, 4); !errors.Is(err, util_http.ErrLicenseDenied) {
			t.Fatalf("P1 #10 regression: second ReadAt chunk 2 returned %v, want ErrLicenseDenied", err)
		}

		// P3 #16: Read(nil) on denied manifest must return initErr.
		rm := filer.NewChunkStreamReader(fc, []*filer_pb.FileChunk{{FileId: "1,02", Offset: 0, Size: 10, IsChunkManifest: true}})
		if _, err := rm.Read(nil); !errors.Is(err, util_http.ErrLicenseDenied) {
			t.Fatalf("P3 #16 regression: Read(nil) on denied manifest returned %v, want ErrLicenseDenied", err)
		}
	})

	// P2 #6 & P1 #12: ChunkStreamReader gzip failover + StreamContent ENOSPC write error preservation.
	t.Run("GzipReplicaFailoverAndStreamContentWriteErr", func(t *testing.T) {
		util_http.InitGlobalHttpClient()
		payload := bytes.Repeat([]byte("G"), 80*1024)
		var gzBuf bytes.Buffer
		zw := gzip.NewWriter(&gzBuf)
		_, _ = zw.Write(payload)
		_ = zw.Close()
		goodGz := gzBuf.Bytes()
		badGz := append([]byte(nil), goodGz...)
		badGz[len(badGz)-1] ^= 0xFF

		badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(badGz)
		}))
		defer badSrv.Close()
		goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(goodGz)
		}))
		defer goodSrv.Close()

		fc := &comboMultiHostFilerClient{hosts: []string{badSrv.URL[len("http://"):], goodSrv.URL[len("http://"):]}}
		r := filer.NewChunkStreamReader(fc, []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: uint64(len(payload)), IsCompressed: true}})
		got, err := io.ReadAll(r)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("P2 #6 regression: ChunkStreamReader failed to fail over from corrupt-gzip replica 1 to replica 2: len=%d err=%v", len(got), err)
		}

		// P1 #12: StreamContent must return writer.Write ENOSPC error!
		enospc := errors.New("ENOSPC")
		lookupFn := staticLookupFn(func(string) ([]string, error) {
			return []string{goodSrv.URL + "/1,01"}, nil
		})
		err = filer.StreamContent(lookupFn, &failWriteWriter{failErr: enospc}, []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: uint64(len(payload)), IsCompressed: true}}, 0, int64(len(payload)))
		if !errors.Is(err, enospc) {
			t.Fatalf("P1 #12 regression: StreamContent swallowed writer.Write error: got %v, want %v", err, enospc)
		}
	})
}

// TestRootFix_FilerBootstrapChunkStreamAndManifest covers Round-3 Step 4 root fixes:
//   - P1 #12: checkBootstrapLogCoverage continues past a concurrently rotated (NotFound) earliest day dir
//   - P1 #13: ChunkStreamReader rejects short HTTP chunk reads (fails over to healthy replica; errors on 1-replica without panic/hang) and rejects negative Seek
//   - P2 #31: ChunkStreamReader supports sparse holes (leading + interior) and logical totalSize for SeekEnd
//   - P2 #30: >64 KiB manifest chunk fails over from corrupt-gzip replica 1 to healthy replica 2
func TestRootFix_FilerBootstrapChunkStreamAndManifest(t *testing.T) {
	// --- P1 #12: Day 1 concurrently deleted (NotFound), Day 2 after cut -> must fail ---
	t.Run("P1_12_BootstrapNotFoundDayContinues", func(t *testing.T) {
		peer, addr := startBootstrapPeer(t)
		peer.mu.Lock()
		peer.logDays = []string{"2026-12-08", "2026-12-09"}
		peer.listErr = map[string]error{
			filer.SystemLogDir + "/2026-12-08": status.Error(codes.NotFound, "rotated away"),
		}
		peer.logFiles = map[string][]string{
			"2026-12-09": {"00-00.1234abcd"},
		}
		peer.mu.Unlock()

		store := &leveldb.LevelDBStore{}
		if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
			t.Fatal(err)
		}
		defer store.Shutdown()
		f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), "127.0.0.1:8889", "", "", "", "", 0, nil)
		f.SetStore(store)

		cut := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
		if err := f.MaybeBootstrapFromOnePeer(context.Background(), "127.0.0.1:8889", []*master_pb.ClusterNodeUpdate{{Address: string(addr)}}, cut); err == nil {
			t.Fatal("P1 #12 regression: NotFound on day 1 short-circuited coverage check and missed unrecoverable gap to day 2")
		}
	})

	// --- P1 #13: Short HTTP chunk read & negative Seek ---
	t.Run("P1_13_ShortChunkReadAndNegativeSeek", func(t *testing.T) {
		util_http.InitGlobalHttpClient()
		shortSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("SHORT")) // 5 bytes instead of 100
		}))
		defer shortSrv.Close()
		fullData := bytes.Repeat([]byte("F"), 100)
		fullSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(fullData)
		}))
		defer fullSrv.Close()

		// 1-replica short: ReadAt past short len MUST return error (no panic) and Read MUST return error (no infinite loop).
		fcShort := &staticLookupFilerClient{volHost: shortSrv.URL[len("http://"):]}
		rShort := filer.NewChunkStreamReader(fcShort, []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: 100}})
		buf := make([]byte, 10)
		if _, err := rShort.ReadAt(buf, 50); err == nil {
			t.Fatal("P1 #13 regression: ReadAt on short chunk returned nil error")
		}
		if _, err := io.ReadAll(rShort); err == nil {
			t.Fatal("P1 #13 regression: ReadAll on short chunk returned nil error")
		}
		if _, err := rShort.Seek(-5, io.SeekStart); err == nil {
			t.Fatal("P1 #13 regression: Seek(-5, SeekStart) accepted negative offset")
		}

		// 2-replica [short, full]: MUST fail over to full replica cleanly!
		fcFailover := &comboMultiHostFilerClient{hosts: []string{shortSrv.URL[len("http://"):], fullSrv.URL[len("http://"):]}}
		rFailover := filer.NewChunkStreamReader(fcFailover, []*filer_pb.FileChunk{{FileId: "1,01", Offset: 0, Size: 100}})
		got, err := io.ReadAll(rFailover)
		if err != nil || !bytes.Equal(got, fullData) {
			t.Fatalf("P1 #13 regression: short replica failover got len=%d err=%v", len(got), err)
		}
	})

	// --- P2 #31: Sparse holes (leading + interior) + logical totalSize ---
	t.Run("P2_31_SparseHolesAndLogicalTotalSize", func(t *testing.T) {
		util_http.InitGlobalHttpClient()
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/1,01":
				_, _ = w.Write([]byte("0123456789"))
			case "/1,02":
				_, _ = w.Write([]byte("ABCDEFGHIJ"))
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		}))
		defer srv.Close()
		fc := &staticLookupFilerClient{volHost: srv.URL[len("http://"):]}

		// Leading hole [0, 100), chunk1 [100, 110), interior hole [110, 200), chunk2 [200, 210) => logical size 210.
		r := filer.NewChunkStreamReader(fc, []*filer_pb.FileChunk{
			{FileId: "1,01", Offset: 100, Size: 10},
			{FileId: "1,02", Offset: 200, Size: 10},
		})
		endPos, err := r.Seek(0, io.SeekEnd)
		if err != nil || endPos != 210 {
			t.Fatalf("P2 #31 regression: Seek(0, SeekEnd) = (%d, %v), want (210, nil)", endPos, err)
		}
		if _, err := r.Seek(0, io.SeekStart); err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("ReadAll on sparse file failed: %v", err)
		}
		want := make([]byte, 210)
		copy(want[100:110], "0123456789")
		copy(want[200:210], "ABCDEFGHIJ")
		if !bytes.Equal(got, want) {
			t.Fatalf("P2 #31 regression: sparse ReadAll mismatch (len=%d, want 210)", len(got))
		}

		// Backward ReadAt from chunk2 into interior hole and leading hole.
		holeBuf := make([]byte, 20)
		if n, err := r.ReadAt(holeBuf, 150); err != nil || n != 20 || !bytes.Equal(holeBuf, make([]byte, 20)) {
			t.Fatalf("P2 #31 regression: backward ReadAt into interior hole returned (%d, %v)", n, err)
		}
		if n, err := r.ReadAt(holeBuf, 10); err != nil || n != 20 || !bytes.Equal(holeBuf, make([]byte, 20)) {
			t.Fatalf("P2 #31 regression: backward ReadAt into leading hole returned (%d, %v)", n, err)
		}
	})

	// --- P2 #30: >64 KiB manifest chunk fails over from corrupt-gzip replica 1 to healthy replica 2 ---
	t.Run("P2_30_LargeManifestGzipFailover", func(t *testing.T) {
		util_http.InitGlobalHttpClient()
		manifest := &filer_pb.FileChunkManifest{}
		for i := 0; i < 4000; i++ {
			manifest.Chunks = append(manifest.Chunks, &filer_pb.FileChunk{
				FileId: fmt.Sprintf("1,%08x", i+1),
				Offset: int64(i * 1024),
				Size:   1024,
			})
		}
		raw, err := proto.Marshal(manifest)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) <= 64*1024 {
			t.Fatalf("test manifest too small (%d bytes), want > 64 KiB", len(raw))
		}
		var gz bytes.Buffer
		zw := gzip.NewWriter(&gz)
		_, _ = zw.Write(raw)
		_ = zw.Close()
		goodGz := gz.Bytes()
		badGz := append([]byte(nil), goodGz...)
		badGz[len(badGz)-2] ^= 0xFF // corrupt trailer after >64 KiB decompressed

		badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(badGz)
		}))
		defer badSrv.Close()
		goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(goodGz)
		}))
		defer goodSrv.Close()

		lookup := func(string) ([]string, error) {
			return []string{badSrv.URL + "/1,9999", goodSrv.URL + "/1,9999"}, nil
		}
		resolved, _, err := filer.ResolveChunkManifest(lookup, []*filer_pb.FileChunk{
			{FileId: "1,9999", Offset: 0, Size: 4000 * 1024, IsChunkManifest: true, IsCompressed: true},
		}, 0, math.MaxInt64)
		if err != nil {
			t.Fatalf("P2 #30 regression: >64KiB manifest failed to fail over from corrupt-gzip replica 1: %v", err)
		}
		if len(resolved) != 4000 {
			t.Fatalf("resolved %d chunks, want 4000", len(resolved))
		}
	})
}
