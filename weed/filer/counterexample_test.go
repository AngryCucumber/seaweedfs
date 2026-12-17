package filer_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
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
