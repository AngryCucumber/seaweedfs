package weed_server

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	dto "github.com/prometheus/client_model/go"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb"
	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/license/licensetest"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// TestCounterexample_Server_P1_7_PeerGuardDNSDoSPoisoning
// Proves that an unauthorized caller cancelling its RPC context causes
// licensePeerGuard.resolve to cache a nil DNS result for 10s, locking out a
// legitimate hostname-based master peer.
func TestCounterexample_Server_P1_7_PeerGuardDNSDoSPoisoning(t *testing.T) {
	orig := licensePeerLookupIP
	defer func() { licensePeerLookupIP = orig }()

	realPeerIP := net.ParseIP("10.0.0.2")
	licensePeerLookupIP = func(ctx context.Context, host string) ([]net.IP, error) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return []net.IP{realPeerIP}, nil
	}

	g := newLicensePeerGuard(pb.ServerAddress("master1:9333"), map[string]pb.ServerAddress{
		"master2": pb.ServerAddress("master2:9333"),
	}, "")

	// Attacker connects from unrelated IP with an already-canceled RPC context.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_ = g.allows(canceled, net.ParseIP("192.0.2.99"), []string{"master2"})

	// Legitimate master2 immediately calls with a healthy context -> poisoned cache denies it!
	if !g.allows(context.Background(), realPeerIP, []string{"master2"}) {
		t.Fatalf("COUNTEREXAMPLE [Server P1-7]: canceled unauthorized RPC poisoned DNS cache and locked out legitimate peer master2 (%v)", realPeerIP)
	}
}

func newTestFilerServerForCounterexample(t *testing.T, validLicense bool) *FilerServer {
	t.Helper()
	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testLevelDBConfig(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Shutdown)
	f := filer.NewFiler(pb.ServerDiscovery{}, nil, pb.ServerAddress("127.0.0.1:8888"), "", "", "", "", 0, nil)
	f.DirBucketsPath = "/buckets"
	f.SetStore(store)
	node := licensetest.DeniedNode(t)
	if validLicense {
		node = licensetest.ValidNode(t)
	}
	return &FilerServer{filer: f, license: node, option: &FilerOption{}}
}

type testLevelDBConfig string

func (d testLevelDBConfig) GetString(string) string          { return string(d) }
func (d testLevelDBConfig) GetBool(string) bool              { return false }
func (d testLevelDBConfig) GetInt(string) int                { return 0 }
func (d testLevelDBConfig) GetStringSlice(string) []string   { return nil }
func (d testLevelDBConfig) SetDefault(string, interface{})   {}

// TestCounterexample_Server_P1_4_CreateEntryDropsOldClientHiddenContent
// Proves that an earlier-version mount flushing metadata via CreateEntry
// (without content_hidden) silently wipes stored inline content.
func TestCounterexample_Server_P1_4_CreateEntryDropsOldClientHiddenContent(t *testing.T) {
	fs := newTestFilerServerForCounterexample(t, false)
	ctx := context.Background()
	if err := fs.filer.CreateEntry(ctx, &filer.Entry{
		FullPath: util.FullPath("/data/secret.txt"),
		Attr:     filer.Attr{Mode: 0644, FileSize: 6},
		Content:  []byte("secret"),
	}, false, false, nil, false, 0); err != nil {
		t.Fatal(err)
	}

	// Older weed mount doFlush calls CreateEntry with ContentHidden=false, Content=nil, FileSize=6.
	if _, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
		Directory: "/data",
		Entry: &filer_pb.Entry{
			Name:          "secret.txt",
			ContentHidden: false,
			Attributes:    &filer_pb.FuseAttributes{FileMode: 0600, FileSize: 6},
		},
	}); err != nil {
		t.Fatal(err)
	}

	stored, err := fs.filer.FindEntry(ctx, util.FullPath("/data/secret.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(stored.Content) != "secret" {
		t.Fatalf("COUNTEREXAMPLE [Filer P1-4a]: flagless CreateEntry (old weed mount doFlush) wiped inline content: got %q, want %q",
			stored.Content, "secret")
	}
}

// TestCounterexample_Server_P1_4_UpdateEntryCorruptsValidLicenseSparseWrite
// Proves that even under a VALID license, UpdateEntry with empty Content and
// matching FileSize resurrects previous inline bytes over an intentional sparse write.
func TestCounterexample_Server_P1_4_UpdateEntryCorruptsValidLicenseSparseWrite(t *testing.T) {
	fs := newTestFilerServerForCounterexample(t, true)
	ctx := context.Background()
	if err := fs.filer.CreateEntry(ctx, &filer.Entry{
		FullPath: util.FullPath("/data/sparse.bin"),
		Attr:     filer.Attr{Mode: 0644, FileSize: 5},
		Content:  []byte("hello"),
	}, false, false, nil, false, 0); err != nil {
		t.Fatal(err)
	}

	// Valid license: client intentionally sets sparse 5-byte zero file via UpdateEntry.
	if _, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
		Directory: "/data",
		Entry: &filer_pb.Entry{
			Name:          "sparse.bin",
			Content:       nil,
			ContentHidden: false,
			Attributes:    &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5},
		},
	}); err != nil {
		t.Fatal(err)
	}

	stored, err := fs.filer.FindEntry(ctx, util.FullPath("/data/sparse.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.Content) != 0 {
		t.Fatalf("COUNTEREXAMPLE [Filer P1-4b]: UpdateEntry under VALID license resurrected old content %q over intentional sparse zero update",
			stored.Content)
	}

	// Plan 8.24 N4 invariant: under a VALID license, a flagless CreateEntry flush
	// (e.g. ftruncate(0)+ftruncate(N) updating Mtime) must also NOT resurrect old inline bytes.
	if err := fs.filer.CreateEntry(ctx, &filer.Entry{
		FullPath: util.FullPath("/data/trunc_extend.bin"),
		Attr:     filer.Attr{Mode: 0644, FileSize: 5},
		Content:  []byte("hello"),
	}, false, false, nil, false, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
		Directory: "/data",
		Entry: &filer_pb.Entry{
			Name:          "trunc_extend.bin",
			Content:       nil,
			ContentHidden: false,
			Attributes:    &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Mtime: 1700000001},
		},
	}); err != nil {
		t.Fatal(err)
	}
	stored2, err := fs.filer.FindEntry(ctx, util.FullPath("/data/trunc_extend.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if len(stored2.Content) != 0 {
		t.Fatalf("plan 8.24 N4 violation: valid-license CreateEntry resurrected old inline content %q", stored2.Content)
	}
}

type spyVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	capturedToken string
}

func (s *spyVolumeServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	if vals := metadata.ValueFromIncomingContext(stream.Context(), license.InternalReadMetadataKey); len(vals) > 0 {
		s.capturedToken = vals[0]
	}
	return nil
}

// TestCounterexample_Server_P1_1_VolumeSSRFStealsInternalKey
// Proves that an unauthenticated caller invoking VolumeEcShardsCopy with a
// caller-controlled SourceDataNode causes a VolumeServer (even in EXPIRED/DENIED
// license state) to transmit its cluster-wide internal_read_key to the attacker!
func TestCounterexample_Server_P1_1_VolumeSSRFStealsInternalKey(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	spy := &spyVolumeServer{}
	srv := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(srv, spy)
	go srv.Serve(lis)
	defer srv.Stop()

	store := storage.NewStore(grpc.WithTransportCredentials(insecure.NewCredentials()), "127.0.0.1", 8080, 18080, "",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{Type: util.AsPercent, Percent: 0}}, "", storage.NeedleMapInMemory, []types.DiskType{types.HardDriveType}, 0)
	defer store.Close()

	vs := &VolumeServer{
		store:          store,
		license:        licensetest.DeniedNode(t),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}

	// Attacker points SourceDataNode to its own gRPC listener using host:0.<port>.
	port := lis.Addr().(*net.TCPAddr).Port
	attackerAddr := pb.NewServerAddress("127.0.0.1", 0, port)
	_, _ = vs.VolumeEcShardsCopy(context.Background(), &volume_server_pb.VolumeEcShardsCopyRequest{
		VolumeId:       1,
		Collection:     "",
		CopyEcxFile:    true,
		SourceDataNode: string(attackerAddr),
	})

	if spy.capturedToken == licensetest.Token() {
		t.Fatalf("COUNTEREXAMPLE [DataPath P1-1]: VolumeEcShardsCopy SSRF leaked internal_read_key (%s) to arbitrary caller-supplied gRPC listener!",
			spy.capturedToken)
	}
}

type captureRenameStream struct {
	grpc.ServerStream
	ctx  context.Context
	msgs []*filer_pb.StreamRenameEntryResponse
}

func (s *captureRenameStream) Context() context.Context { return s.ctx }
func (s *captureRenameStream) Send(m *filer_pb.StreamRenameEntryResponse) error {
	s.msgs = append(s.msgs, m)
	return nil
}

// TestRegression_P0_RenameToExemptBlockedUnderDeniedLicense covers P0-REG-2 and P0-REM-4:
// Under a DENIED license:
//   - StreamRenameEntry("/", "", "/etc", "stolen") is blocked (no root self-move or bucket leak).
//   - StreamRenameEntry & AtomicRenameEntry moving /data/secret.txt (or /data dir) into
//     /etc or /topics is blocked with PermissionDenied.
//   - HTTP POST /etc/exfil.txt?mv.from=/data/secret.txt is blocked and does not move or expose data.
//   - Renames wholly within /etc (e.g. /etc/iam/identity.json.tmp -> /etc/iam/identity.json) stay allowed.
// Under a VALID license:
//   - Normal rename /data/secret.txt -> /etc/moved.txt stays allowed.
func TestRegression_P0_RenameToExemptBlockedUnderDeniedLicense(t *testing.T) {
	ctx := context.Background()

	// 1. DENIED license checks.
	fs := newTestFilerServerForCounterexample(t, false)
	fs.filer.DirBucketsPath = "/buckets"
	for _, e := range []*filer.Entry{
		{FullPath: util.FullPath("/buckets/prod/s3secret.txt"), Attr: filer.Attr{Mode: 0644, FileSize: 23}, Content: []byte("s3-bucket-inline-secret")},
		{FullPath: util.FullPath("/data/secret.txt"), Attr: filer.Attr{Mode: 0644, FileSize: 13}, Content: []byte("inline-secret")},
		{FullPath: util.FullPath("/etc/iam/identity.json.tmp"), Attr: filer.Attr{Mode: 0644, FileSize: 2}, Content: []byte("{}")},
	} {
		if err := fs.filer.CreateEntry(ctx, e, false, false, nil, false, 0); err != nil {
			t.Fatalf("seed %s: %v", e.FullPath, err)
		}
	}

	// 1a. P0-REG-2: root "/" rename into "/etc/stolen" must fail and emit zero events.
	rootStream := &captureRenameStream{ctx: ctx}
	if err := fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/", OldName: "", NewDirectory: "/etc", NewName: "stolen",
	}, rootStream); err == nil {
		t.Fatal("P0-REG-2 regression: StreamRenameEntry(\"/\", \"\", \"/etc\", \"stolen\") succeeded")
	}
	if len(rootStream.msgs) != 0 {
		t.Fatalf("P0-REG-2 regression: root rename emitted %d stream messages", len(rootStream.msgs))
	}

	// 1b. P0-REM-4: gRPC StreamRenameEntry & AtomicRenameEntry /data/secret.txt -> /etc/exfil.txt.
	fileStream := &captureRenameStream{ctx: ctx}
	err := fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/data", OldName: "secret.txt", NewDirectory: "/etc", NewName: "exfil.txt",
	}, fileStream)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("P0-REM-4 regression: StreamRenameEntry(/data/secret.txt -> /etc/exfil.txt) err=%v, want PermissionDenied", err)
	}
	if _, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/data", OldName: "secret.txt", NewDirectory: "/etc", NewName: "exfil.txt",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("P0-REM-4 regression: AtomicRenameEntry(/data/secret.txt -> /etc/exfil.txt) err=%v, want PermissionDenied", err)
	}

	// 1c. Directory move /data -> /etc/stolen and /data -> /topics/t1 must also be blocked.
	if _, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/", OldName: "data", NewDirectory: "/etc", NewName: "stolen",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("AtomicRenameEntry(/data -> /etc/stolen) err=%v, want PermissionDenied", err)
	}
	if _, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/", OldName: "data", NewDirectory: "/topics", NewName: "t1",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("AtomicRenameEntry(/data -> /topics/t1) err=%v, want PermissionDenied", err)
	}

	// 1d. HTTP POST /etc/exfil.txt?mv.from=/data/secret.txt must be rejected.
	req := httptest.NewRequest(http.MethodPost, "/etc/exfil.txt?mv.from=/data/secret.txt", nil)
	rec := httptest.NewRecorder()
	fs.move(ctx, rec, req, &operation.StorageOption{})
	if rec.Code < 400 {
		t.Fatalf("P0-REM-4 regression: HTTP mv.from to /etc succeeded with status %d", rec.Code)
	}
	if _, err := fs.filer.FindEntry(ctx, util.FullPath("/etc/exfil.txt")); err == nil {
		t.Fatal("P0-REM-4 regression: /etc/exfil.txt was created despite blocked rename")
	}

	// 1e. Config atomic rename wholly inside /etc stays allowed under DENIED license.
	if _, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/etc/iam", OldName: "identity.json.tmp", NewDirectory: "/etc/iam", NewName: "identity.json",
	}); err != nil {
		t.Fatalf("atomic config rename inside /etc must remain allowed under DENIED license: %v", err)
	}

	// 2. VALID license allows normal non-bucket rename into /etc.
	fsValid := newTestFilerServerForCounterexample(t, true)
	if err := fsValid.filer.CreateEntry(ctx, &filer.Entry{
		FullPath: util.FullPath("/data/secret.txt"), Attr: filer.Attr{Mode: 0644, FileSize: 13}, Content: []byte("inline-secret"),
	}, false, false, nil, false, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := fsValid.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/data", OldName: "secret.txt", NewDirectory: "/etc", NewName: "moved.txt",
	}); err != nil {
		t.Fatalf("rename under VALID license unexpectedly failed: %v", err)
	}
}

type stubMasterPeerServer struct {
	master_pb.UnimplementedSeaweedServer
	mu    sync.Mutex
	nodes []*master_pb.DataNodeInfo
}

func (s *stubMasterPeerServer) GetLedger(context.Context, *master_pb.GetLedgerRequest) (*master_pb.GetLedgerResponse, error) {
	return &master_pb.GetLedgerResponse{Ledger: &master_pb.NodeLedgerSnapshot{Term: 1, Revision: 1}}, nil
}

func (s *stubMasterPeerServer) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &master_pb.VolumeListResponse{
		TopologyInfo: &master_pb.TopologyInfo{
			DataCenterInfos: []*master_pb.DataCenterInfo{{
				RackInfos: []*master_pb.RackInfo{{
					DataNodeInfos: append([]*master_pb.DataNodeInfo(nil), s.nodes...),
				}},
			}},
		},
	}, nil
}

// TestRegression_P1_MasterPeersCallHandlesHttpDotGrpcFormat covers P1-REG-2:
// masterPeers.call must translate SeaweedFS "host:http.grpc" addresses via
// safeMasterGrpcAddress instead of passing "9333.<grpc>" to gRPC dial.
func TestRegression_P1_MasterPeersCallHandlesHttpDotGrpcFormat(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	master_pb.RegisterSeaweedServer(srv, &stubMasterPeerServer{})
	go srv.Serve(lis)
	defer srv.Stop()

	grpcPort := lis.Addr().(*net.TCPAddr).Port
	peers := masterPeers{ms: &MasterServer{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}}
	addr := fmt.Sprintf("127.0.0.1:9333.%d", grpcPort)
	if _, err := peers.GetLedger(context.Background(), addr); err != nil {
		t.Fatalf("P1-REG-2 regression: masterPeers.GetLedger(%q) failed: %v", addr, err)
	}

	// Verify safeMasterGrpcAddress rejects invalid/overflow ports.
	for _, bad := range []string{"127.0.0.1:60000", "127.0.0.1:0", "127.0.0.1:abc.19333", ":9333"} {
		if got, err := safeMasterGrpcAddress(bad); err == nil {
			t.Fatalf("safeMasterGrpcAddress(%q) unexpectedly succeeded with %q", bad, got)
		}
	}
}

// TestRegression_P1_PeerGuardDeniesRemovedPeerAndAllowsIPv6WithGrpcPort covers
// P1-REG-3 (removed initial -peers master denied) and P1-REM-7 (IPv6 with explicit gRPC port).
func TestRegression_P1_PeerGuardDeniesRemovedPeerAndAllowsIPv6WithGrpcPort(t *testing.T) {
	ctx := context.Background()
	g := newLicensePeerGuard("10.0.0.1:9333", map[string]pb.ServerAddress{
		"10.0.0.2:9333": "10.0.0.2:9333",
	}, "::ffff:192.168.0.0/112")

	// P1-REG-3: once 10.0.0.2 is removed from active Raft hosts, allows() must deny it.
	if g.allows(ctx, net.ParseIP("10.0.0.2"), []string{"10.0.0.1"}) {
		t.Fatal("P1-REG-3 regression: removed initial peer 10.0.0.2 was still allowed by licensePeerGuard")
	}
	// IPv4-mapped IPv6 CIDR in peer_ips must allow matching IPv4 caller.
	if !g.allows(ctx, net.ParseIP("192.168.1.5"), []string{"10.0.0.1"}) {
		t.Fatal("IPv4-mapped IPv6 CIDR ::ffff:192.168.0.0/112 failed to allow 192.168.1.5")
	}

	// P1-REM-7: IPv6 master with explicit gRPC port "[::1]:9333.19334" must extract "::1".
	if got := licensePeerHost("[::1]:9333.19334"); got != "::1" {
		t.Fatalf("P1-REM-7 regression: licensePeerHost([::1]:9333.19334) = %q, want \"::1\"", got)
	}
	if !g.allows(ctx, net.ParseIP("::1"), []string{licensePeerHost("[::1]:9333.19334")}) {
		t.Fatal("P1-REM-7 regression: IPv6 peer [::1]:9333.19334 was rejected by licensePeerGuard")
	}
}

// TestRegression_P1_VolumePeerCacheRefreshesForNewlyJoinedServer covers P1-REG-4:
// A newly joined volume server must be recognized immediately without a 1s
// negative-cache blackout from an earlier VolumeList refresh.
func TestRegression_P1_VolumePeerCacheRefreshesForNewlyJoinedServer(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stubMaster := &stubMasterPeerServer{
		nodes: []*master_pb.DataNodeInfo{{Id: "127.0.0.1:8081", GrpcPort: 18081}},
	}
	srv := grpc.NewServer()
	master_pb.RegisterSeaweedServer(srv, stubMaster)
	go srv.Serve(lis)
	defer srv.Stop()

	masterAddr := pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port)
	vs := &VolumeServer{
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		currentMaster:  masterAddr,
	}
	ctx := context.Background()

	if !vs.isClusterVolumeServer(ctx, "127.0.0.1:8081.18081") {
		t.Fatal("precondition: vol1 must be recognized")
	}
	// Canonical equivalence: IPv4-mapped IPv6 form matches cached IPv4 entry.
	if !vs.isClusterVolumeServer(ctx, "[::ffff:127.0.0.1]:8081.18081") {
		t.Fatal("IPv4-mapped IPv6 peer address failed to match cached IPv4 volume server")
	}

	// Immediately add a brand-new volume server vol2 to master topology (<10ms after first query).
	stubMaster.mu.Lock()
	stubMaster.nodes = append(stubMaster.nodes, &master_pb.DataNodeInfo{Id: "127.0.0.1:8082", GrpcPort: 18082})
	stubMaster.mu.Unlock()

	if !vs.isClusterVolumeServer(ctx, "127.0.0.1:8082.18082") {
		t.Fatal("P1-REG-4 regression: newly joined volume server vol2 was falsely rejected by negative cache")
	}
}

// TestRegression_P1_UpdateEntryValidLicenseSparseMtimeDoesNotResurrectContent covers P1-REG-5:
// Under a VALID license, UpdateEntry with Content=nil, matching FileSize, and updated Mtime
// (e.g. ftruncate(0)+ftruncate(N) sparse overwrite) must NOT resurrect old inline bytes.
func TestRegression_P1_UpdateEntryValidLicenseSparseMtimeDoesNotResurrectContent(t *testing.T) {
	fs := newTestFilerServerForCounterexample(t, true)
	ctx := context.Background()
	if err := fs.filer.CreateEntry(ctx, &filer.Entry{
		FullPath: util.FullPath("/data/sparse_mtime.bin"),
		Attr:     filer.Attr{Mode: 0644, FileSize: 5},
		Content:  []byte("hello"),
	}, false, false, nil, false, 0); err != nil {
		t.Fatal(err)
	}

	if _, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
		Directory: "/data",
		Entry: &filer_pb.Entry{
			Name:       "sparse_mtime.bin",
			Content:    nil,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Mtime: 1700000999},
		},
	}); err != nil {
		t.Fatal(err)
	}

	stored, err := fs.filer.FindEntry(ctx, util.FullPath("/data/sparse_mtime.bin"))
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.Content) != 0 {
		t.Fatalf("P1-REG-5 regression: UpdateEntry under VALID license resurrected %q on Mtime-updated sparse overwrite", stored.Content)
	}
}

// TestRegression_P1_CreateEntryOldClientHardLinkPreservesSharedContent covers P1-REM-8:
// Under a DENIED license, an older flagless client creating a new hard link via
// CreateEntry (Content=nil, ContentHidden=false, HardLinkId set) must preserve
// the shared hard-link inline content instead of wiping it for all links.
func TestRegression_P1_CreateEntryOldClientHardLinkPreservesSharedContent(t *testing.T) {
	fs := newTestFilerServerForCounterexample(t, false)
	ctx := context.Background()
	hlID := filer.HardLinkId([]byte("0123456789abcdef"))
	if err := fs.filer.CreateEntry(ctx, &filer.Entry{
		FullPath:        util.FullPath("/data/orig.txt"),
		Attr:            filer.Attr{Mode: 0644, FileSize: 6},
		Content:         []byte("secret"),
		HardLinkId:      hlID,
		HardLinkCounter: 1,
	}, false, false, nil, false, 0); err != nil {
		t.Fatal(err)
	}

	// Old flagless client creates a new hard link /data/link.txt with OExcl=true and Content=nil.
	if _, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
		Directory: "/data",
		OExcl:     true,
		Entry: &filer_pb.Entry{
			Name:            "link.txt",
			Content:         nil,
			ContentHidden:   false,
			HardLinkId:      hlID,
			HardLinkCounter: 2,
			Attributes:      &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 6},
		},
	}); err != nil {
		t.Fatal(err)
	}

	for _, p := range []string{"/data/orig.txt", "/data/link.txt"} {
		stored, err := fs.filer.FindEntry(ctx, util.FullPath(p))
		if err != nil {
			t.Fatalf("FindEntry(%s): %v", p, err)
		}
		if string(stored.Content) != "secret" {
			t.Fatalf("P1-REM-8 regression: flagless hard-link CreateEntry wiped content of %s: got %q, want \"secret\"", p, stored.Content)
		}
	}
}

// TestRegression_P2_ServerEdgeCases covers remaining server P2/P3 items:
//   - Zero-value licensePeerGuard.resolve does not panic on nil map
//   - Single uncached DNS lookup in allows() honors ctx cancellation promptly
//   - licenseNoteDenied stays connected after LicenseDeniedReadsCounter.Reset()
//   - Valid-license legacy CreateEntry chmod keeps inline content while Mtime sparse overwrite does not
func TestRegression_P2_ServerEdgeCases(t *testing.T) {
	// 1. Zero-value licensePeerGuard.resolve must not panic + single uncached host respects ctx cancel.
	orig := licensePeerLookupIP
	defer func() { licensePeerLookupIP = orig }()
	licensePeerLookupIP = func(ctx context.Context, host string) ([]net.IP, error) {
		if host == "fast-zero" {
			return []net.IP{net.ParseIP("10.0.0.9")}, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(800 * time.Millisecond):
			return nil, nil
		}
	}

	var zeroGuard licensePeerGuard
	if ips := zeroGuard.resolve("fast-zero"); len(ips) != 1 || ips[0].String() != "10.0.0.9" {
		t.Fatalf("P3 regression: zero-value licensePeerGuard.resolve got %v", ips)
	}

	g := newLicensePeerGuard("slow-peer:9333", nil, "")
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	start := time.Now()
	if g.allows(ctx, net.ParseIP("10.0.0.5"), []string{"slow-peer"}) {
		t.Fatal("expected slow-peer canceled lookup to return false")
	}
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("P2 regression: single uncached host lookup ignored ctx cancel (took %v)", elapsed)
	}

	// 2. licenseNoteDenied survives LicenseDeniedReadsCounter.Reset().
	stats.LicenseDeniedReadsCounter.Reset()
	node := licensetest.DeniedNode(t)
	_, snap := node.Guard().AllowRead()
	licenseNoteDenied(node, snap, "filer", licensePathFilerHttp)
	var m dto.Metric
	if err := stats.LicenseDeniedReadsCounter.WithLabelValues("filer", licensePathFilerHttp).Write(&m); err != nil {
		t.Fatal(err)
	}
	if m.GetCounter().GetValue() != 1 {
		t.Fatalf("P3 regression: licenseNoteDenied lost connection after Reset(): counter=%v, want 1", m.GetCounter().GetValue())
	}

	// 3. Valid-license legacy CreateEntry chmod preserves inline content (consistent with UpdateEntry).
	fs := newTestFilerServerForCounterexample(t, true)
	bg := context.Background()
	if err := fs.filer.CreateEntry(bg, &filer.Entry{
		FullPath: util.FullPath("/data/renewed.txt"),
		Attr:     filer.Attr{Mode: 0644, FileSize: 5},
		Content:  []byte("hello"),
	}, false, false, nil, false, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.CreateEntry(bg, &filer_pb.CreateEntryRequest{
		Directory: "/data",
		Entry: &filer_pb.Entry{
			Name:       "renewed.txt",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0600, FileSize: 5},
		},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := fs.filer.FindEntry(bg, util.FullPath("/data/renewed.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got.Content) != "hello" {
		t.Fatalf("P2 regression: legacy CreateEntry chmod right after renewal wiped content: got %q, want \"hello\"", got.Content)
	}
}

type comboMasterVolServer struct {
	master_pb.UnimplementedSeaweedServer
	mu        sync.Mutex
	nodes     []*master_pb.DataNodeInfo
	calls     atomic.Int32
	onVolList func(callNum int32) []*master_pb.DataNodeInfo
}

func (s *comboMasterVolServer) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	c := s.calls.Add(1)
	var nodes []*master_pb.DataNodeInfo
	if s.onVolList != nil {
		nodes = s.onVolList(c)
	} else {
		s.mu.Lock()
		nodes = append([]*master_pb.DataNodeInfo(nil), s.nodes...)
		s.mu.Unlock()
	}
	return &master_pb.VolumeListResponse{
		TopologyInfo: &master_pb.TopologyInfo{
			DataCenterInfos: []*master_pb.DataCenterInfo{{
				RackInfos: []*master_pb.RackInfo{{DataNodeInfos: nodes}},
			}},
		},
	}, nil
}

type comboFakePeers struct {
	mu        sync.Mutex
	reachable map[string]bool
}

func (p *comboFakePeers) ok(peer string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.reachable[peer]
}

func (p *comboFakePeers) GetLicense(_ context.Context, peer string) (license.State, error) {
	if !p.ok(peer) {
		return license.State{}, fmt.Errorf("unreachable %s", peer)
	}
	return license.State{}, nil
}

func (p *comboFakePeers) GetLedger(_ context.Context, peer string) (license.LedgerSnapshot, error) {
	if !p.ok(peer) {
		return license.LedgerSnapshot{}, fmt.Errorf("unreachable %s", peer)
	}
	return license.LedgerSnapshot{}, nil
}

func (p *comboFakePeers) SyncLicense(_ context.Context, peer string, _ license.LeaderInfo, s license.State) (license.State, error) {
	if !p.ok(peer) {
		return license.State{}, fmt.Errorf("unreachable %s", peer)
	}
	return s, nil
}

func (p *comboFakePeers) SyncLedger(_ context.Context, peer string, _ license.LeaderInfo, _ license.LedgerSnapshot) error {
	if !p.ok(peer) {
		return fmt.Errorf("unreachable %s", peer)
	}
	return nil
}

type comboNopFSM struct{}

func (*comboNopFSM) Apply(*raft.Log) interface{}         { return nil }
func (*comboNopFSM) Snapshot() (raft.FSMSnapshot, error) { return comboNopSnap{}, nil }
func (*comboNopFSM) Restore(io.ReadCloser) error         { return nil }

type comboNopSnap struct{}

func (comboNopSnap) Persist(sink raft.SnapshotSink) error { return sink.Close() }
func (comboNopSnap) Release()                             {}

// TestComboRegression_ServerRenameLicenseAndPathSecurity covers:
//   - P0 #4: StreamRenameEntry with NewDirectory="/etc", NewName="../data/exfil.txt" must hide content
//   - P0 #5a: Moving directory /topics/ns/my.offset -> /etc/exfil blocked under denied license
//   - P0 #5b: Moving regular file /etc -> /topics/topic.conf blocked under denied license
//   - P2 #10: NewName containing "/" cannot bypass cross-collection or self-subdir checks
//   - P3 #15: Non-exempt file-to-file rename inside /topics stays allowed under denied license
func TestComboRegression_ServerRenameLicenseAndPathSecurity(t *testing.T) {
	ctx := context.Background()

	// P0 #4: StreamRenameEntry NewDirectory="/etc" + NewName="../data/exfil.txt" must hide content.
	fs := newTestFilerServerForCounterexample(t, false)
	fs.filer.DirBucketsPath = "/buckets"
	for _, e := range []*filer.Entry{
		{FullPath: util.FullPath("/data/secret.txt"), Attr: filer.Attr{Mode: 0644, FileSize: 15}, Content: []byte("TOP-SECRET-1234")},
		{FullPath: util.FullPath("/data/secret2.txt"), Attr: filer.Attr{Mode: 0644, FileSize: 15}, Content: []byte("TOP-SECRET-5678")},
		{FullPath: util.FullPath("/topics/ns/my.offset/secret.dat"), Attr: filer.Attr{Mode: 0644, FileSize: 18}, Content: []byte("TOPIC-CHILD-SECRET")},
		{FullPath: util.FullPath("/topics/t1/seg1.dat"), Attr: filer.Attr{Mode: 0644, FileSize: 4}, Content: []byte("data")},
	} {
		if err := fs.filer.CreateEntry(ctx, e, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
	}

	s1 := &captureRenameStream{ctx: ctx}
	if err := fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/data", OldName: "secret.txt",
		NewDirectory: "/etc", NewName: "../data/exfil.txt",
	}, s1); err != nil {
		t.Fatalf("StreamRenameEntry within /data failed: %v", err)
	}
	for _, m := range s1.msgs {
		if ne := m.GetEventNotification().GetNewEntry(); ne != nil && len(ne.Content) > 0 {
			t.Fatalf("P0 #4 regression: StreamRenameEntry leaked inline content %q via NewDirectory=/etc + NewName=../data/exfil.txt", ne.Content)
		}
	}

	s2 := &captureRenameStream{ctx: ctx}
	if err := fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: "/data", OldName: "secret2.txt",
		NewDirectory: "/topics", NewName: "../data/topic.conf",
	}, s2); err != nil {
		t.Fatalf("StreamRenameEntry within /data failed: %v", err)
	}
	for _, m := range s2.msgs {
		if ne := m.GetEventNotification().GetNewEntry(); ne != nil && len(ne.Content) > 0 {
			t.Fatalf("P0 #4 regression: StreamRenameEntry leaked inline content %q via NewDirectory=/topics + NewName=../data/topic.conf", ne.Content)
		}
	}

	// P0 #5a: Moving directory /topics/ns/my.offset -> /etc/exfil must be denied.
	if _, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/topics/ns", OldName: "my.offset",
		NewDirectory: "/etc", NewName: "exfil",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("P0 #5a regression: moving /topics/ns/my.offset dir to /etc/exfil returned %v, want PermissionDenied", err)
	}

	// P0 #5b: Moving regular file literally at /etc -> /topics/topic.conf must be denied.
	fsFileEtc := newTestFilerServerForCounterexample(t, false)
	if err := fsFileEtc.filer.CreateEntry(ctx, &filer.Entry{
		FullPath: util.FullPath("/etc"), Attr: filer.Attr{Mode: 0644, FileSize: 14}, Content: []byte("ROOT-ETC-FILE!"),
	}, false, false, nil, false, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := fsFileEtc.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/", OldName: "etc",
		NewDirectory: "/topics", NewName: "topic.conf",
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("P0 #5b regression: moving regular file /etc to /topics/topic.conf returned %v, want PermissionDenied", err)
	}

	// P3 #15: Non-exempt file-to-file rename inside /topics stays allowed under denied license.
	if _, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: "/topics/t1", OldName: "seg1.dat",
		NewDirectory: "/topics/t1", NewName: "seg2.dat",
	}); err != nil {
		t.Fatalf("P3 #15 regression: non-exempt file rename inside /topics failed: %v", err)
	}
}

// TestComboRegression_LegacyHardLinkAndTouchAfterRenewal covers:
//   - P0 #6: 2-step legacy flagless Link (UpdateEntry + CreateEntry OExcl=true/false) after renewal preserves shared content
//   - P2 #11: Legacy touch (Mtime-only update preserving original MD5) after renewal preserves content
func TestComboRegression_LegacyHardLinkAndTouchAfterRenewal(t *testing.T) {
	ctx := context.Background()
	origBytes := []byte("hello")
	origMd5Arr := md5.Sum(origBytes)
	origMd5 := origMd5Arr[:]

	for _, oExcl := range []bool{false, true} {
		for _, withMd5 := range []bool{false, true} {
			fs := newTestFilerServerForCounterexample(t, true)
			var md5Val []byte
			if withMd5 {
				md5Val = origMd5
			}
			if err := fs.filer.CreateEntry(ctx, &filer.Entry{
				FullPath: util.FullPath("/d/a"),
				Attr:     filer.Attr{Mode: 0644, FileSize: 5, Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0), Md5: md5Val},
				Content:  origBytes,
			}, false, false, nil, false, 0); err != nil {
				t.Fatal(err)
			}
			hlID := filer.NewHardLinkId()
			if _, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
				Directory: "/d",
				Entry: &filer_pb.Entry{
					Name: "a", HardLinkId: hlID, HardLinkCounter: 2,
					Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Mtime: 1000, Crtime: 1000, Md5: md5Val},
				},
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
				Directory: "/d", OExcl: oExcl,
				Entry: &filer_pb.Entry{
					Name: "b", HardLinkId: hlID, HardLinkCounter: 2,
					Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Mtime: 1005, Crtime: 1000, Md5: md5Val},
				},
			}); err != nil {
				t.Fatal(err)
			}
			for _, p := range []string{"/d/a", "/d/b"} {
				got, err := fs.filer.FindEntry(ctx, util.FullPath(p))
				if err != nil {
					t.Fatal(err)
				}
				if string(got.Content) != "hello" {
					t.Fatalf("P0 #6 regression (oExcl=%v md5=%v): %s content wiped to %q", oExcl, withMd5, p, got.Content)
				}
			}
		}
	}

	// P2 #11: Legacy touch with matching original MD5 after renewal must not wipe content.
	for _, op := range []string{"CreateEntry", "UpdateEntry"} {
		fs := newTestFilerServerForCounterexample(t, true)
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath: util.FullPath("/d/f"),
			Attr:     filer.Attr{Mode: 0644, FileSize: 5, Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0), Md5: origMd5},
			Content:  origBytes,
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		in := &filer_pb.Entry{
			Name: "f",
			Attributes: &filer_pb.FuseAttributes{
				FileMode: 0644, FileSize: 5, Mtime: 2000, Crtime: 1000, Md5: origMd5,
			},
		}
		if op == "CreateEntry" {
			if _, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: "/d", Entry: in}); err != nil {
				t.Fatal(err)
			}
		} else {
			if _, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: "/d", Entry: in}); err != nil {
				t.Fatal(err)
			}
		}
		got, _ := fs.filer.FindEntry(ctx, util.FullPath("/d/f"))
		if !bytes.Equal(got.Content, origBytes) {
			t.Fatalf("P2 #11 regression (%s): legacy touch with matching MD5 wiped content to %q", op, got.Content)
		}
	}
}

// TestComboRegression_RaftUpdatePeersVolumeCacheAndMasterPeers covers:
//   - P1 #7a: At-quota unreachable replacement preserves 3-node HA quorum
//   - P1 #7b: At-quota leader-only replacement breaks deadlock once replacement is reachable
//   - P2 #12a: Stale expired knownVolDenied entries do not poison cache after ok==true refresh
//   - P2 #12b: Slow older VolumeList refresh cannot overwrite newer refresh
//   - P3 #14: masterPeers.call rejects empty-host ":<port>"
func TestComboRegression_RaftUpdatePeersVolumeCacheAndMasterPeers(t *testing.T) {
	ctx := context.Background()

	// P3 #14: masterPeers.call rejects ":<port>".
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	master_pb.RegisterSeaweedServer(gSrv, &stubMasterPeerServer{})
	go gSrv.Serve(lis)
	defer gSrv.Stop()
	peers := masterPeers{ms: &MasterServer{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}}
	if _, err := peers.GetLedger(ctx, fmt.Sprintf(":%d", lis.Addr().(*net.TCPAddr).Port)); err == nil {
		t.Fatal("P3 #14 regression: masterPeers.call(\":port\") bypassed empty-host validation")
	}

	// P2 #12a & #12b: isClusterVolumeServer stale negCache pruning + monotonic refresh sequencing.
	lisVol, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	volMaster := &comboMasterVolServer{
		nodes: []*master_pb.DataNodeInfo{{Id: "127.0.0.1:8081", GrpcPort: 18081}},
	}
	gVol := grpc.NewServer()
	master_pb.RegisterSeaweedServer(gVol, volMaster)
	go gVol.Serve(lisVol)
	defer gVol.Stop()
	masterAddr := pb.NewServerAddress("127.0.0.1", 0, lisVol.Addr().(*net.TCPAddr).Port)

	// Option 1B: Stateless isClusterVolumeServer queries master topology live
	// (no stale cache poisoning, newly joined servers admitted immediately,
	// removed servers denied immediately).
	vs := &VolumeServer{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), currentMaster: masterAddr}
	if vs.isClusterVolumeServer(ctx, "198.51.100.1:8080.18080") {
		t.Fatal("unknown attacker volume server unexpectedly admitted")
	}
	volMaster.mu.Lock()
	volMaster.nodes = append(volMaster.nodes, &master_pb.DataNodeInfo{Id: "127.0.0.1:8091", GrpcPort: 18091})
	volMaster.mu.Unlock()
	if !vs.isClusterVolumeServer(ctx, "127.0.0.1:8091.18091") {
		t.Fatal("newly joined vol_new1 rejected")
	}
	volMaster.mu.Lock()
	volMaster.nodes = []*master_pb.DataNodeInfo{{Id: "127.0.0.1:8081", GrpcPort: 18081}}
	volMaster.mu.Unlock()
	if vs.isClusterVolumeServer(ctx, "127.0.0.1:8091.18091") {
		t.Fatal("removed vol_new1 still admitted")
	}

	// P1 #7a & #7b: RaftServer.updatePeers at max_master_nodes=3.
	start3NodeRaft := func(t *testing.T, initial []string, target []string, reach map[string]bool) (*RaftServer, *raft.Raft, func()) {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, license.StateFileName), []byte(fmt.Sprintf(`{"schema_version":1,"cluster_id":%q}`, licensetest.ClusterID)), 0600); err != nil {
			t.Fatal(err)
		}
		now := time.Now().Unix()
		licPath := filepath.Join(dir, "license.jwt")
		if err := os.WriteFile(licPath, []byte(licensetest.Certificate(1, now-3600, now+3600, license.FeatureDataRead)), 0600); err != nil {
			t.Fatal(err)
		}
		nodes := make(map[string]*raft.Raft)
		trans := make(map[string]*raft.InmemTransport)
		var cfg raft.Configuration
		for _, p := range initial {
			hc := raft.DefaultConfig()
			hc.LocalID = raft.ServerID(p)
			hc.HeartbeatTimeout = 40 * time.Millisecond
			hc.ElectionTimeout = 40 * time.Millisecond
			hc.LeaderLeaseTimeout = 40 * time.Millisecond
			hc.CommitTimeout = 5 * time.Millisecond
			_, tr := raft.NewInmemTransport(raft.ServerAddress(pb.ServerAddress(p).ToGrpcAddress()))
			ms := raft.NewInmemStore()
			rn, err := raft.NewRaft(hc, &comboNopFSM{}, ms, ms, raft.NewInmemSnapshotStore(), tr)
			if err != nil {
				t.Fatal(err)
			}
			nodes[p] = rn
			trans[p] = tr
			cfg.Servers = append(cfg.Servers, raft.Server{ID: raft.ServerID(p), Address: raft.ServerAddress(pb.ServerAddress(p).ToGrpcAddress()), Suffrage: raft.Voter})
		}
		for a, ta := range trans {
			for b, tb := range trans {
				if a != b {
					ta.Connect(tb.LocalAddr(), tb)
				}
			}
		}
		if err := nodes[initial[0]].BootstrapCluster(cfg).Error(); err != nil {
			t.Fatal(err)
		}
		var leaderID string
		var leaderRaft *raft.Raft
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) && leaderRaft == nil {
			for id, rn := range nodes {
				if rn.State() == raft.Leader {
					leaderID, leaderRaft = id, rn
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		if leaderRaft == nil {
			t.Fatal("raft failed to elect leader")
		}
		ms := &MasterServer{Topo: &topology.Topology{HashicorpRaft: leaderRaft}}
		mgr, err := license.NewManager(license.ManagerOption{
			Self: leaderID, Dir: dir, LicenseFile: licPath, Trust: licensetest.Trust(t),
			Raft: masterRaft{ms}, Peers: &comboFakePeers{reachable: reach},
		})
		if err != nil {
			t.Fatal(err)
		}
		stopCh := make(chan struct{})
		go mgr.Run(stopCh)
		rCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := mgr.WaitReconciled(rCtx); err != nil {
			close(stopCh)
			t.Fatalf("WaitReconciled: %v", err)
		}
		pm := make(map[string]pb.ServerAddress)
		for _, tp := range target {
			if tp == "LEADER" {
				tp = leaderID
			} else if tp == "KEEP_FOLLOWERS" {
				for _, ip := range initial {
					if ip != leaderID {
						pm[ip] = pb.ServerAddress(ip)
					}
				}
				continue
			}
			pm[tp] = pb.ServerAddress(tp)
		}
		return &RaftServer{peers: pm, serverAddr: pb.ServerAddress(leaderID), RaftHashicorp: leaderRaft, license: mgr}, leaderRaft, func() {
			close(stopCh)
			for _, rn := range nodes {
				rn.Shutdown()
			}
		}
	}

	// P1 #7a: At-quota unreachable replacements must NOT remove healthy voters!
	rs1, lr1, cleanup1 := start3NodeRaft(t,
		[]string{"127.0.0.1:9341", "127.0.0.1:9342", "127.0.0.1:9343"},
		[]string{"LEADER", "127.0.0.1:9344", "127.0.0.1:9345"},
		map[string]bool{"127.0.0.1:19341": true, "127.0.0.1:19342": true, "127.0.0.1:19343": true},
	)
	defer cleanup1()
	rs1.updatePeers()
	voters := 0
	for _, s := range lr1.GetConfiguration().Configuration().Servers {
		if s.Suffrage == raft.Voter {
			voters++
		}
	}
	if voters != 3 {
		t.Fatalf("P1 #7a regression: unreachable replacements at quota collapsed 3-node HA quorum to %d voters", voters)
	}

	// P1 #7b: At-quota leader-only replacement with reachable peer removes obsolete leader safely!
	rs2, lr2, cleanup2 := start3NodeRaft(t,
		[]string{"127.0.0.1:9351", "127.0.0.1:9352", "127.0.0.1:9353"},
		[]string{"KEEP_FOLLOWERS", "127.0.0.1:9354"},
		map[string]bool{"127.0.0.1:19351": true, "127.0.0.1:19352": true, "127.0.0.1:19353": true, "127.0.0.1:19354": true},
	)
	defer cleanup2()
	rs2.updatePeers()
	hasOldLeader := false
	for _, s := range lr2.GetConfiguration().Configuration().Servers {
		if string(s.ID) == string(rs2.serverAddr) {
			hasOldLeader = true
		}
	}
	if hasOldLeader {
		t.Fatalf("P1 #7b regression: leader-only replacement at quota remained deadlocked with old leader %s", rs2.serverAddr)
	}
}

type rootFixFlapPeers struct {
	mu        sync.Mutex
	probeOK   map[string]bool
	syncOK    map[string]bool
	probeHits atomic.Int32
}

func (p *rootFixFlapPeers) ok(m map[string]bool, peer string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return m[peer]
}

func (p *rootFixFlapPeers) Probe(_ context.Context, peer string) error {
	p.probeHits.Add(1)
	if !p.ok(p.probeOK, peer) {
		return fmt.Errorf("probe unreachable %s", peer)
	}
	return nil
}

func (p *rootFixFlapPeers) GetLicense(_ context.Context, peer string) (license.State, error) {
	if !p.ok(p.syncOK, peer) {
		return license.State{}, fmt.Errorf("unreachable %s", peer)
	}
	return license.State{}, nil
}

func (p *rootFixFlapPeers) GetLedger(_ context.Context, peer string) (license.LedgerSnapshot, error) {
	if !p.ok(p.syncOK, peer) {
		return license.LedgerSnapshot{}, fmt.Errorf("unreachable %s", peer)
	}
	return license.LedgerSnapshot{}, nil
}

func (p *rootFixFlapPeers) SyncLicense(_ context.Context, peer string, _ license.LeaderInfo, s license.State) (license.State, error) {
	if !p.ok(p.syncOK, peer) {
		return license.State{}, fmt.Errorf("sync unreachable %s", peer)
	}
	return s, nil
}

func (p *rootFixFlapPeers) SyncLedger(_ context.Context, peer string, _ license.LeaderInfo, _ license.LedgerSnapshot) error {
	if !p.ok(p.syncOK, peer) {
		return fmt.Errorf("ledger unreachable %s", peer)
	}
	return nil
}

// TestRootFix_ServerRaftProbeVolumeAndHost covers Round-3 Step 2 root fixes:
//   - P0 #5: real gRPC MasterServer with checkLicensePeer allows ProbeMaster (IncludeState:false) from outgoing leader excluded from -peers
//   - P3 #36: masterPeers.call / safeMasterGrpcAddress reject whitespace/control chars in host before dialing
//   - P1 #10a: flapping replacement peer (Probe OK, SyncLicense fails) never collapses 3-node HA quorum to 1 voter
//   - P1 #10b: remove failure (PARTIAL_COMMIT when another obsolete peer is down) skips to removable peer instead of popping & stalling
//   - P1 #10c & P2 #27: staying nonvoter is promoted, obsolete nonvoter is evicted before voter, and leader never abdicates with 0 staying voters
//   - P2 #28: slow R1 finishing after newer R2 still negatively caches unknown target against R2's snapshot
func TestRootFix_ServerRaftProbeVolumeAndHost(t *testing.T) {
	ctx := context.Background()

	// --- P0 #5: Real gRPC MasterServer with active checkLicensePeer ---
	t.Run("P0_5_RealGRPC_ProbeMaster_BypassesPeerAuth", func(t *testing.T) {
		dir4 := t.TempDir()
		mgr4, err := license.NewManager(license.ManagerOption{
			Self:  "127.0.0.1:9404",
			Dir:   dir4,
			Trust: licensetest.Trust(t),
		})
		if err != nil {
			t.Fatal(err)
		}
		// Fresh replacement master M4 ONLY trusts 10.99.99.99:9333 in -peers
		// (excludes outgoing leader M1 on 127.0.0.1).
		m4 := &MasterServer{
			Topo:    &topology.Topology{},
			License: mgr4,
			licensePeers: newLicensePeerGuard(
				pb.ServerAddress("10.99.99.99:9333"),
				map[string]pb.ServerAddress{"10.99.99.99:9333": pb.ServerAddress("10.99.99.99:9333")},
				"",
			),
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		gs := grpc.NewServer()
		master_pb.RegisterSeaweedServer(gs, m4)
		go gs.Serve(lis)
		defer gs.Stop()

		m1 := &MasterServer{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}
		m1Peers := masterPeers{ms: m1}
		m4Addr := lis.Addr().String()

		// Confirm checkLicensePeer IS active on IncludeState:true (must return PermissionDenied).
		if _, err := m1Peers.GetLicense(ctx, m4Addr); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("expected GetLicense(IncludeState=true) from excluded leader to return PermissionDenied, got %v", err)
		}

		// Confirm ProbeMaster via masterPeers.Probe succeeds against the real MasterServer!
		mgr1, err := license.NewManager(license.ManagerOption{
			Self:  "127.0.0.1:9401",
			Dir:   t.TempDir(),
			Trust: licensetest.Trust(t),
			Peers: m1Peers,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := mgr1.ProbeMaster(ctx, m4Addr); err != nil {
			t.Fatalf("P0 #5 regression: ProbeMaster failed against real MasterServer with checkLicensePeer: %v", err)
		}
	})

	// --- P3 #36: Reject whitespace/control chars in peer host ---
	t.Run("P3_36_RejectWhitespaceHost", func(t *testing.T) {
		peers := masterPeers{ms: &MasterServer{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials())}}
		for _, bad := range []string{"host with space:19333", "   :19333", "tab\thost:19333", "nl\nhost:19333", "host with space:9333.19333"} {
			if _, err := safeMasterGrpcAddress(bad); err == nil {
				t.Fatalf("safeMasterGrpcAddress accepted invalid host %q", bad)
			}
			if err := peers.Probe(ctx, bad); err == nil {
				t.Fatalf("masterPeers.Probe accepted invalid host %q", bad)
			}
		}
	})

	// Helper to start a custom-suffrage Hashicorp Raft cluster.
	startCustomRaft := func(t *testing.T, servers []raft.Server, target []string, peersImpl license.Peers) (*RaftServer, *raft.Raft, func()) {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, license.StateFileName), []byte(fmt.Sprintf(`{"schema_version":1,"cluster_id":%q}`, licensetest.ClusterID)), 0600); err != nil {
			t.Fatal(err)
		}
		now := time.Now().Unix()
		licPath := filepath.Join(dir, "license.jwt")
		if err := os.WriteFile(licPath, []byte(licensetest.Certificate(1, now-3600, now+3600, license.FeatureDataRead)), 0600); err != nil {
			t.Fatal(err)
		}
		nodes := make(map[string]*raft.Raft)
		trans := make(map[string]*raft.InmemTransport)
		var cfg raft.Configuration
		for _, sv := range servers {
			p := string(sv.ID)
			hc := raft.DefaultConfig()
			hc.LocalID = sv.ID
			hc.HeartbeatTimeout = 40 * time.Millisecond
			hc.ElectionTimeout = 40 * time.Millisecond
			hc.LeaderLeaseTimeout = 40 * time.Millisecond
			hc.CommitTimeout = 5 * time.Millisecond
			_, tr := raft.NewInmemTransport(sv.Address)
			ms := raft.NewInmemStore()
			rn, err := raft.NewRaft(hc, &comboNopFSM{}, ms, ms, raft.NewInmemSnapshotStore(), tr)
			if err != nil {
				t.Fatal(err)
			}
			nodes[p] = rn
			trans[p] = tr
			cfg.Servers = append(cfg.Servers, sv)
		}
		for a, ta := range trans {
			for b, tb := range trans {
				if a != b {
					ta.Connect(tb.LocalAddr(), tb)
				}
			}
		}
		if err := nodes[string(servers[0].ID)].BootstrapCluster(cfg).Error(); err != nil {
			t.Fatal(err)
		}
		var leaderID string
		var leaderRaft *raft.Raft
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) && leaderRaft == nil {
			for id, rn := range nodes {
				if rn.State() == raft.Leader {
					leaderID, leaderRaft = id, rn
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		if leaderRaft == nil {
			t.Fatal("raft failed to elect leader")
		}
		ms := &MasterServer{Topo: &topology.Topology{HashicorpRaft: leaderRaft}}
		mgr, err := license.NewManager(license.ManagerOption{
			Self: leaderID, Dir: dir, LicenseFile: licPath, Trust: licensetest.Trust(t),
			Raft: masterRaft{ms}, Peers: peersImpl,
		})
		if err != nil {
			t.Fatal(err)
		}
		stopCh := make(chan struct{})
		go mgr.Run(stopCh)
		rCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := mgr.WaitReconciled(rCtx); err != nil {
			close(stopCh)
			t.Fatalf("WaitReconciled: %v", err)
		}
		pm := make(map[string]pb.ServerAddress)
		for _, tp := range target {
			if tp == "LEADER" {
				tp = leaderID
			}
			pm[tp] = pb.ServerAddress(tp)
		}
		return &RaftServer{peers: pm, serverAddr: pb.ServerAddress(leaderID), RaftHashicorp: leaderRaft, license: mgr}, leaderRaft, func() {
			close(stopCh)
			for _, rn := range nodes {
				rn.Shutdown()
			}
		}
	}

	mkSv := func(id string, suf raft.ServerSuffrage) raft.Server {
		return raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(pb.ServerAddress(id).ToGrpcAddress()), Suffrage: suf}
	}

	// --- P1 #10a: Flapping M4 (Probe OK, Sync fails) + healthy M5 keeps >= 2 voters ---
	t.Run("P1_10a_FlappingReplacementPreservesHA", func(t *testing.T) {
		p := &rootFixFlapPeers{
			probeOK: map[string]bool{"127.0.0.1:19414": true, "127.0.0.1:19415": true},
			syncOK: map[string]bool{
				"127.0.0.1:19411": true, "127.0.0.1:19412": true, "127.0.0.1:19413": true,
				// 19414 intentionally missing (flaps down after probe!), 19415 healthy.
				"127.0.0.1:19415": true,
			},
		}
		rs, lr, cleanup := startCustomRaft(t,
			[]raft.Server{
				mkSv("127.0.0.1:9411", raft.Voter),
				mkSv("127.0.0.1:9412", raft.Voter),
				mkSv("127.0.0.1:9413", raft.Voter),
			},
			[]string{"LEADER", "127.0.0.1:9414", "127.0.0.1:9415"},
			p,
		)
		defer cleanup()
		uCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer cancel()
		rs.updatePeersWithContext(uCtx)
		voters, nonvoters := 0, 0
		for _, s := range lr.GetConfiguration().Configuration().Servers {
			if s.Suffrage == raft.Voter {
				voters++
			} else {
				nonvoters++
			}
		}
		if voters < 2 {
			t.Fatalf("P1 #10a regression: flapping replacement collapsed HA quorum to %d voters (nonvoters=%d)", voters, nonvoters)
		}
	})

	// --- P1 #10b: Obsolete M2 up + obsolete M3 down -> skip PARTIAL_COMMIT M2, evict M3, add M4 ---
	t.Run("P1_10b_SkipPartialCommitToEvictDownPeer", func(t *testing.T) {
		// M1 (leader) + M2 (up) + M3 (down). Target: {M1, M2, M4} or {M1, M4, M5} where M2 sorts before M3.
		// Pick the leader dynamically, then mark the higher-sorting follower down so the lower-sorting
		// follower fails RemoveMaster with PARTIAL_COMMIT first!
		p := &rootFixFlapPeers{
			probeOK: map[string]bool{"127.0.0.1:19424": true},
			syncOK: map[string]bool{
				"127.0.0.1:19421": true, "127.0.0.1:19422": true, "127.0.0.1:19423": true,
				"127.0.0.1:19424": true,
			},
		}
		rs, lr, cleanup := startCustomRaft(t,
			[]raft.Server{
				mkSv("127.0.0.1:9421", raft.Voter),
				mkSv("127.0.0.1:9422", raft.Voter),
				mkSv("127.0.0.1:9423", raft.Voter),
			},
			[]string{"LEADER", "127.0.0.1:9424"},
			p,
		)
		defer cleanup()
		// Find the two non-leader followers in sorted order; take the SECOND (higher) one down!
		var followers []string
		for _, s := range lr.GetConfiguration().Configuration().Servers {
			if string(s.ID) != string(rs.serverAddr) {
				followers = append(followers, string(s.ID))
			}
		}
		if followers[0] > followers[1] {
			followers[0], followers[1] = followers[1], followers[0]
		}
		downAddr := pb.ServerAddress(followers[1]).ToGrpcAddress()
		p.mu.Lock()
		delete(p.syncOK, downAddr)
		p.mu.Unlock()

		uCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		rs.updatePeersWithContext(uCtx)

		hasNew := false
		hasDown := false
		voters := 0
		for _, s := range lr.GetConfiguration().Configuration().Servers {
			if s.Suffrage == raft.Voter {
				voters++
			}
			if string(s.ID) == "127.0.0.1:9424" && s.Suffrage == raft.Voter {
				hasNew = true
			}
			if string(s.ID) == followers[1] {
				hasDown = true
			}
		}
		if !hasNew || hasDown || voters < 2 {
			t.Fatalf("P1 #10b regression: expected down peer %s evicted and 127.0.0.1:9424 promoted (hasNew=%v hasDown=%v voters=%d)", followers[1], hasNew, hasDown, voters)
		}
	})

	// --- P1 #10c & P2 #27: Staying nonvoter promoted; obsolete nonvoter evicted first; leader never abdicates with 0 staying voters ---
	t.Run("P1_10c_And_P2_27_NonvoterHandling", func(t *testing.T) {
		// 1) Staying nonvoter gets promoted by updatePeers even at quota 3/3.
		p1 := &rootFixFlapPeers{
			probeOK: map[string]bool{},
			syncOK:  map[string]bool{"127.0.0.1:19431": true, "127.0.0.1:19432": true, "127.0.0.1:19433": true},
		}
		rs1, lr1, cleanup1 := startCustomRaft(t,
			[]raft.Server{
				mkSv("127.0.0.1:9431", raft.Voter),
				mkSv("127.0.0.1:9432", raft.Nonvoter),
				mkSv("127.0.0.1:9433", raft.Voter),
			},
			[]string{"127.0.0.1:9431", "127.0.0.1:9432", "127.0.0.1:9433"},
			p1,
		)
		defer cleanup1()
		rs1.updatePeersWithContext(ctx)
		voters := 0
		for _, s := range lr1.GetConfiguration().Configuration().Servers {
			if s.Suffrage == raft.Voter {
				voters++
			}
		}
		if voters != 3 {
			t.Fatalf("P2 #27 regression: staying nonvoter was not promoted to voter (voters=%d, want 3)", voters)
		}

		// 2) Obsolete leader with only unreachable nonvoters staying must NOT abdicate into 0-voter deadlock.
		p2 := &rootFixFlapPeers{
			probeOK: map[string]bool{"127.0.0.1:19444": true},
			syncOK:  map[string]bool{"127.0.0.1:19441": true, "127.0.0.1:19444": true},
		}
		rs2, lr2, cleanup2 := startCustomRaft(t,
			[]raft.Server{
				mkSv("127.0.0.1:9441", raft.Voter),
				mkSv("127.0.0.1:9442", raft.Nonvoter),
				mkSv("127.0.0.1:9443", raft.Nonvoter),
			},
			[]string{"127.0.0.1:9442", "127.0.0.1:9443", "127.0.0.1:9444"},
			p2,
		)
		defer cleanup2()
		uCtx, cancel := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer cancel()
		rs2.updatePeersWithContext(uCtx)
		voters2 := 0
		for _, s := range lr2.GetConfiguration().Configuration().Servers {
			if s.Suffrage == raft.Voter {
				voters2++
			}
		}
		if voters2 == 0 {
			t.Fatalf("P1 #10c regression: obsolete leader abdicated with 0 staying voters, deadlocking cluster")
		}

		// 3) Obsolete nonvoter is evicted BEFORE obsolete voter when freeing a slot.
		p3 := &rootFixFlapPeers{
			probeOK: map[string]bool{"127.0.0.1:19454": true},
			// 9454 flaps (probe OK, sync fails) so after evicting ONE obsolete peer we verify
			// the nonvoter (9453, sorting AFTER voter 9452) was evicted and voter 9452 stayed!
			syncOK: map[string]bool{"127.0.0.1:19451": true, "127.0.0.1:19452": true, "127.0.0.1:19453": true},
		}
		rs3, lr3, cleanup3 := startCustomRaft(t,
			[]raft.Server{
				mkSv("127.0.0.1:9451", raft.Voter),
				mkSv("127.0.0.1:9452", raft.Voter),
				mkSv("127.0.0.1:9453", raft.Nonvoter),
			},
			[]string{"LEADER", "127.0.0.1:9454"},
			p3,
		)
		defer cleanup3()
		uCtx3, cancel3 := context.WithTimeout(ctx, 1200*time.Millisecond)
		defer cancel3()
		rs3.updatePeersWithContext(uCtx3)
		hasNonvoter, voters3 := false, 0
		for _, s := range lr3.GetConfiguration().Configuration().Servers {
			if s.Suffrage == raft.Voter {
				voters3++
			}
			if string(s.ID) == "127.0.0.1:9453" {
				hasNonvoter = true
			}
		}
		if hasNonvoter || voters3 != 2 {
			t.Fatalf("P2 #27 regression: expected obsolete nonvoter 9453 evicted before voter (hasNonvoter=%v voters=%d)", hasNonvoter, voters3)
		}
	})

	// --- P2 #28: Slow R1 finishing after newer R2 still negatively caches unknown target ---
	t.Run("P2_28_OutOfOrderRefreshNegativeCache", func(t *testing.T) {
		lisVol, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		volMaster := &comboMasterVolServer{}
		gVol := grpc.NewServer()
		master_pb.RegisterSeaweedServer(gVol, volMaster)
		go gVol.Serve(lisVol)
		defer gVol.Stop()
		masterAddr := pb.NewServerAddress("127.0.0.1", 0, lisVol.Addr().(*net.TCPAddr).Port)
		vs := &VolumeServer{grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()), currentMaster: masterAddr}

		r1Started := make(chan struct{})
		r1Release := make(chan struct{})
		r2Done := make(chan struct{})
		volMaster.onVolList = func(callNum int32) []*master_pb.DataNodeInfo {
			if callNum == 1 {
				close(r1Started)
				<-r1Release
				return []*master_pb.DataNodeInfo{{Id: "127.0.0.1:8081", GrpcPort: 18081}}
			}
			return []*master_pb.DataNodeInfo{{Id: "127.0.0.1:8081", GrpcPort: 18081}, {Id: "127.0.0.1:8082", GrpcPort: 18082}}
		}

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			if vs.isClusterVolumeServer(ctx, "198.51.100.77:8080.18080") {
				t.Errorf("unknown SSRF target unexpectedly accepted")
			}
		}()
		<-r1Started
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !vs.isClusterVolumeServer(ctx, "127.0.0.1:8082.18082") {
				t.Errorf("known server rejected")
			}
			close(r2Done)
		}()
		<-r2Done
		close(r1Release)
		wg.Wait()

		// Stateless Option 1B: retrying an unknown target stays rejected without stale cache state.
		if vs.isClusterVolumeServer(ctx, "198.51.100.77:8080.18080") {
			t.Fatal("unknown target accepted on retry")
		}
	})
}

// TestRootFix_FilerRenameAndHardLinkIntegrity covers Round-3 Step 3 P0 root fixes:
//   - P0 #1: relative OldDirectory/NewDirectory (".", "", "etc", "foo") rejected in AtomicRenameEntry & StreamRenameEntry
//   - P0 #2: moving /data/dir onto /buckets/. rejected in AtomicRenameEntry & StreamRenameEntry
//   - P0 #3: all 12 combos of (CreateEntry/UpdateEntry x valid/denied x ContentHidden/flagless x sameLen/diffLen)
//     cross-hardlink overwrite preserve target hard link's KV content (never overwriting hl2 with /d/a's bytes or failing CONTENT_HIDDEN)
func TestRootFix_FilerRenameAndHardLinkIntegrity(t *testing.T) {
	ctx := context.Background()

	// --- P0 #1 & P0 #2: Relative paths & /buckets/. target ---
	t.Run("P0_1_And_P0_2_RenameAbsoluteAndBucketsTarget", func(t *testing.T) {
		for _, validLic := range []bool{false, true} {
			fs := newTestFilerServerForCounterexample(t, validLic)
			fs.filer.DirBucketsPath = "/buckets"
			for _, e := range []*filer.Entry{
				{FullPath: util.FullPath("/data/secret.txt"), Attr: filer.Attr{Mode: 0644, FileSize: 11}, Content: []byte("SECRET-DATA")},
				{FullPath: util.FullPath("/data/dir/sub.txt"), Attr: filer.Attr{Mode: 0644, FileSize: 3}, Content: []byte("sub")},
			} {
				if err := fs.filer.CreateEntry(ctx, e, false, false, nil, false, 0); err != nil {
					t.Fatal(err)
				}
			}
			badCases := []struct {
				name, oldDir, oldName, newDir, newName string
			}{
				{"rel_etc_exfil", "/data", "secret.txt", "etc", "exfil.txt"},
				{"rel_dot", "/data", "secret.txt", ".", "boom"},
				{"rel_empty", "/data", "secret.txt", "", "boom"},
				{"rel_old", "data", "secret.txt", "/data", "moved.txt"},
				{"rel_foo_dot", "/data", "secret.txt", "foo", "."},
			}
			for _, tc := range badCases {
				if _, err := fs.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: tc.oldDir, OldName: tc.oldName,
					NewDirectory: tc.newDir, NewName: tc.newName,
				}); err == nil {
					t.Fatalf("AtomicRenameEntry(valid=%v, %s) unexpectedly succeeded", validLic, tc.name)
				}
				if err := fs.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
					OldDirectory: tc.oldDir, OldName: tc.oldName,
					NewDirectory: tc.newDir, NewName: tc.newName,
				}, &captureRenameStream{ctx: ctx}); err == nil {
					t.Fatalf("StreamRenameEntry(valid=%v, %s) unexpectedly succeeded", validLic, tc.name)
				}
			}
		}
	})

	// --- P0 #3: All 16 combos (CreateEntry/UpdateEntry x valid/denied x hidden/flagless x sameLen/diffLen) ---
	t.Run("P0_3_CrossHardLinkOverwritePreservesTargetHL", func(t *testing.T) {
		for _, op := range []string{"CreateEntry", "UpdateEntry"} {
			for _, validLic := range []bool{false, true} {
				for _, hidden := range []bool{false, true} {
					for _, hl2Content := range []string{"XXXXX", "YYYYYYYY"} { // sameLen(5) and diffLen(8)
						name := fmt.Sprintf("%s_valid=%v_hidden=%v_len=%d", op, validLic, hidden, len(hl2Content))
						t.Run(name, func(t *testing.T) {
							fs := newTestFilerServerForCounterexample(t, validLic)
							// Existing unrelated /d/a with "AAAAA" (size 5).
							if err := fs.filer.CreateEntry(ctx, &filer.Entry{
								FullPath: util.FullPath("/d/a"),
								Attr:     filer.Attr{Mode: 0644, FileSize: 5, Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0)},
								Content:  []byte("AAAAA"),
							}, false, false, nil, false, 0); err != nil {
								t.Fatal(err)
							}
							// Existing hard-linked /d/x with HardLinkId=hl2 and content hl2Content.
							hl2 := filer.NewHardLinkId()
							if err := fs.filer.CreateEntry(ctx, &filer.Entry{
								FullPath:        util.FullPath("/d/x"),
								Attr:            filer.Attr{Mode: 0644, FileSize: uint64(len(hl2Content)), Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0)},
								Content:         []byte(hl2Content),
								HardLinkId:      hl2,
								HardLinkCounter: 1,
							}, false, false, nil, false, 0); err != nil {
								t.Fatal(err)
							}

							// Overwrite /d/a to point to hl2 with Content=nil (client saw hidden/legacy entry).
							in := &filer_pb.Entry{
								Name:            "a",
								HardLinkId:      hl2,
								HardLinkCounter: 2,
								ContentHidden:   hidden,
								Attributes: &filer_pb.FuseAttributes{
									FileMode: 0644,
									FileSize: uint64(len(hl2Content)),
									Mtime:    1005,
									Crtime:   1000,
								},
							}
							if op == "CreateEntry" {
								resp, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
									Directory: "/d", OExcl: false, Entry: in,
								})
								if err != nil || resp.Error != "" {
									t.Fatalf("CreateEntry failed: err=%v resp.Error=%q", err, resp.Error)
								}
							} else {
								if _, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
									Directory: "/d", Entry: in,
								}); err != nil {
									t.Fatalf("UpdateEntry failed: %v", err)
								}
							}

							for _, p := range []string{"/d/a", "/d/x"} {
								got, err := fs.filer.FindEntry(ctx, util.FullPath(p))
								if err != nil {
									t.Fatal(err)
								}
								if string(got.Content) != hl2Content {
									t.Fatalf("P0 #3 regression (%s): %s content=%q, want %q", name, p, got.Content, hl2Content)
								}
							}
						})
					}
				}
			}
		}

		// Sanity check: under a valid license, in-place sparse zero overwrite on an entry
		// that ALREADY points to hl2 (same HardLinkId, no non-Mtime mutation, no MD5) still works!
		fs := newTestFilerServerForCounterexample(t, true)
		hl := filer.NewHardLinkId()
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath:        util.FullPath("/d/h"),
			Attr:            filer.Attr{Mode: 0644, FileSize: 5, Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0)},
			Content:         []byte("XXXXX"),
			HardLinkId:      hl,
			HardLinkCounter: 1,
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
			Directory: "/d",
			Entry: &filer_pb.Entry{
				Name:            "h",
				HardLinkId:      hl,
				HardLinkCounter: 1,
				Attributes:      &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5, Mtime: 2000, Crtime: 1000},
			},
		}); err != nil {
			t.Fatal(err)
		}
		got, _ := fs.filer.FindEntry(ctx, util.FullPath("/d/h"))
		if len(got.Content) != 0 {
			t.Fatalf("valid-license sparse zero overwrite on same HardLinkId resurrected content %q", got.Content)
		}
	})
}

// TestRootFixR4_LicenseServerSecurityAndRaft covers Round-4 License-only server fixes:
//   - A3: hard-link laundering into exempt paths (/etc/*, /topics/*/*.offset, /topics/topic.conf)
//         blocked across CreateEntry & UpdateEntry (ContentHidden=true/false, FileSize=0/>0)
//   - A-P1-7: valid-license CreateEntry/UpdateEntry replacements (newer Crtime, dropped HardLinkId,
//             or CreateEntry mode change without matching MD5) never resurrect old inline bytes
//   - A-P1-8: legacy flagless hard-link creation omitting MD5 preserves shared KV content & MD5;
//             mismatched MD5 under denied license fails with FailedPrecondition instead of wiping KV
//   - A-P2-2 + isValidPeerHost: IPv6 Zone ID preserved in licensePeerGuard & URI specials rejected
//   - A-P1-3 / A-P1-4 / A-P1-5: RaftServer.updatePeersWithContext promotes staying nonvoters first,
//             cleans up newly-added failed nonvoters below quota, and guards leader abdication
func TestRootFixR4_LicenseServerSecurityAndRaft(t *testing.T) {
	ctx := context.Background()

	// --- A3: Hard-link content laundering into exempt paths ---
	t.Run("A3_HardLinkExemptPathLaunderingBlocked", func(t *testing.T) {
		fs := newTestFilerServerForCounterexample(t, false)
		secret := []byte("TOP-SECRET-INLINE")
		hlID := filer.NewHardLinkId()
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath:        util.FullPath("/data/secret.txt"),
			Attr:            filer.Attr{Mode: 0644, FileSize: uint64(len(secret))},
			Content:         secret,
			HardLinkId:      hlID,
			HardLinkCounter: 1,
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		// Pre-create an existing exempt file for UpdateEntry laundering attempt.
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath: util.FullPath("/etc/existing.conf"),
			Attr:     filer.Attr{Mode: 0644, FileSize: 3},
			Content:  []byte("cfg"),
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}

		// 1. CreateEntry into /etc/*, /topics/*/*.offset, /topics/topic.conf, and traversal ../etc/*
		//    across ContentHidden=true/false and FileSize=0/len(secret) MUST be PermissionDenied!
		for _, tc := range []struct {
			dir, name string
			hidden    bool
			size      uint64
		}{
			{"/etc", "exfil1.txt", false, uint64(len(secret))},
			{"/etc", "exfil2.txt", true, uint64(len(secret))},
			{"/etc", "exfil3.txt", false, 0},
			{"/topics/t1", "leak.offset", false, uint64(len(secret))},
			{"/topics", "topic.conf", true, uint64(len(secret))},
			{"/data", "../etc/exfil4.txt", false, uint64(len(secret))},
		} {
			_, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
				Directory: tc.dir,
				Entry: &filer_pb.Entry{
					Name:            tc.name,
					HardLinkId:      hlID,
					HardLinkCounter: 2,
					ContentHidden:   tc.hidden,
					Attributes:      &filer_pb.FuseAttributes{FileMode: 0644, FileSize: tc.size},
				},
			})
			if status.Code(err) != codes.PermissionDenied {
				t.Fatalf("A3 regression: CreateEntry(%s/%s hidden=%v size=%d) returned %v, want PermissionDenied",
					tc.dir, tc.name, tc.hidden, tc.size, err)
			}
		}

		// 2. UpdateEntry switching existing /etc/existing.conf to protected hlID MUST be PermissionDenied!
		_, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
			Directory: "/etc",
			Entry: &filer_pb.Entry{
				Name:            "existing.conf",
				HardLinkId:      hlID,
				HardLinkCounter: 2,
				Attributes:      &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(secret))},
			},
		})
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("A3 regression: UpdateEntry(/etc/existing.conf -> hlID) returned %v, want PermissionDenied", err)
		}

		// 3. In-place update of a link ALREADY at an exempt path stays allowed!
		etcHL := filer.NewHardLinkId()
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath:        util.FullPath("/etc/iam/cfg.json"),
			Attr:            filer.Attr{Mode: 0644, FileSize: 2},
			Content:         []byte("{}"),
			HardLinkId:      etcHL,
			HardLinkCounter: 1,
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
			Directory: "/etc/iam",
			Entry: &filer_pb.Entry{
				Name:            "cfg.json",
				HardLinkId:      etcHL,
				HardLinkCounter: 1,
				Attributes:      &filer_pb.FuseAttributes{FileMode: 0600, FileSize: 2},
			},
		}); err != nil {
			t.Fatalf("in-place UpdateEntry on already-exempt hardlink failed: %v", err)
		}
	})

	// --- A-P1-7: Valid-license replacements never resurrect old inline bytes ---
	t.Run("AP1_7_ValidLicenseReplacementNeverResurrectsBytes", func(t *testing.T) {
		fs := newTestFilerServerForCounterexample(t, true)
		hl := filer.NewHardLinkId()
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath:        util.FullPath("/d/rep1"),
			Attr:            filer.Attr{Mode: 0644, FileSize: 5, Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0)},
			Content:         []byte("OLD01"),
			HardLinkId:      hl,
			HardLinkCounter: 1,
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		// 1. CreateEntry replacing /d/rep1 with newer Crtime + new Mode + dropped HardLinkId (no MD5):
		if resp, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory: "/d",
			Entry: &filer_pb.Entry{
				Name:       "rep1",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0600, FileSize: 5, Mtime: 2000, Crtime: 2000},
			},
		}); err != nil || resp.Error != "" {
			t.Fatalf("CreateEntry replacement failed: err=%v resp=%q", err, resp.Error)
		}
		got1, _ := fs.filer.FindEntry(ctx, "/d/rep1")
		if len(got1.Content) != 0 {
			t.Fatalf("A-P1-7 regression: CreateEntry replacement resurrected %q", got1.Content)
		}

		// 2. CreateEntry replacing non-hardlinked file with newer Crtime (same or different Mode) must not resurrect:
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath: util.FullPath("/d/rep1b"),
			Attr:     filer.Attr{Mode: 0644, FileSize: 5, Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0)},
			Content:  []byte("OLD1B"),
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		if resp, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory: "/d",
			Entry: &filer_pb.Entry{
				Name:       "rep1b",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0600, FileSize: 5, Mtime: 2000, Crtime: 2000},
			},
		}); err != nil || resp.Error != "" {
			t.Fatalf("CreateEntry newer-Crtime replacement failed: err=%v resp=%q", err, resp.Error)
		}
		got1b, _ := fs.filer.FindEntry(ctx, "/d/rep1b")
		if len(got1b.Content) != 0 {
			t.Fatalf("A-P1-7 regression: CreateEntry newer-Crtime replacement resurrected %q", got1b.Content)
		}

		// 3. CreateEntry dropping HardLinkId even at same Crtime must not resurrect:
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath:        util.FullPath("/d/rep1c"),
			Attr:            filer.Attr{Mode: 0644, FileSize: 5, Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0)},
			Content:         []byte("OLD1C"),
			HardLinkId:      hl,
			HardLinkCounter: 1,
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		if resp, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory: "/d",
			Entry: &filer_pb.Entry{
				Name:       "rep1c",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0600, FileSize: 5, Mtime: 1000, Crtime: 1000},
			},
		}); err != nil || resp.Error != "" {
			t.Fatalf("CreateEntry dropped-HardLinkId replacement failed: err=%v resp=%q", err, resp.Error)
		}
		got1c, _ := fs.filer.FindEntry(ctx, "/d/rep1c")
		if len(got1c.Content) != 0 {
			t.Fatalf("A-P1-7 regression: CreateEntry dropped-HardLinkId replacement resurrected %q", got1c.Content)
		}

		// 4. UpdateEntry with newer Crtime or dropped HardLinkId (no matching MD5) must not resurrect:
		if err := fs.filer.CreateEntry(ctx, &filer.Entry{
			FullPath:        util.FullPath("/d/rep2"),
			Attr:            filer.Attr{Mode: 0644, FileSize: 5, Mtime: time.Unix(1000, 0), Crtime: time.Unix(1000, 0)},
			Content:         []byte("OLD02"),
			HardLinkId:      hl,
			HardLinkCounter: 1,
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		if _, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
			Directory: "/d",
			Entry: &filer_pb.Entry{
				Name:       "rep2",
				Attributes: &filer_pb.FuseAttributes{FileMode: 0600, FileSize: 5, Mtime: 2000, Crtime: 2000},
			},
		}); err != nil {
			t.Fatalf("UpdateEntry replacement failed: %v", err)
		}
		got2, _ := fs.filer.FindEntry(ctx, "/d/rep2")
		if len(got2.Content) != 0 {
			t.Fatalf("A-P1-7 regression: UpdateEntry dropping HardLinkId / advancing Crtime resurrected %q", got2.Content)
		}
	})

	// --- A-P1-8: Legacy flagless hard-link creation omitting MD5 preserves shared KV content & MD5 ---
	t.Run("AP1_8_HardLinkWithoutMd5PreservesSharedKVAndDeniesCorruptOverwrite", func(t *testing.T) {
		orig := []byte("SHARED-DATA")
		sum := md5.Sum(orig)
		for _, validLic := range []bool{false, true} {
			fs := newTestFilerServerForCounterexample(t, validLic)
			hl := filer.NewHardLinkId()
			if err := fs.filer.CreateEntry(ctx, &filer.Entry{
				FullPath:        util.FullPath("/d/src"),
				Attr:            filer.Attr{Mode: 0644, FileSize: uint64(len(orig)), Md5: sum[:]},
				Content:         orig,
				HardLinkId:      hl,
				HardLinkCounter: 1,
			}, false, false, nil, false, 0); err != nil {
				t.Fatal(err)
			}
			// Legacy client creates second link omitting Md5 & Content:
			resp, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
				Directory: "/d",
				Entry: &filer_pb.Entry{
					Name:            "link2",
					HardLinkId:      hl,
					HardLinkCounter: 2,
					Attributes:      &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(orig))},
				},
			})
			if err != nil || resp.Error != "" {
				t.Fatalf("valid=%v legacy hard-link CreateEntry failed: err=%v resp=%q", validLic, err, resp.Error)
			}
			for _, p := range []string{"/d/src", "/d/link2"} {
				got, err := fs.filer.FindEntry(ctx, util.FullPath(p))
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(got.Content, orig) || !bytes.Equal(got.Md5, sum[:]) {
					t.Fatalf("A-P1-8 regression (valid=%v, %s): content=%q md5=%x, want %q %x",
						validLic, p, got.Content, got.Md5, orig, sum[:])
				}
			}
		}

		// Under denied license, mismatched MD5 on hard-link CreateEntry MUST fail with FailedPrecondition (never wipe KV!).
		fsDenied := newTestFilerServerForCounterexample(t, false)
		hl2 := filer.NewHardLinkId()
		if err := fsDenied.filer.CreateEntry(ctx, &filer.Entry{
			FullPath:        util.FullPath("/d/src"),
			Attr:            filer.Attr{Mode: 0644, FileSize: uint64(len(orig)), Md5: sum[:]},
			Content:         orig,
			HardLinkId:      hl2,
			HardLinkCounter: 1,
		}, false, false, nil, false, 0); err != nil {
			t.Fatal(err)
		}
		badMd5 := make([]byte, 16)
		badMd5[0] = 0xAA
		if _, err := fsDenied.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory: "/d",
			Entry: &filer_pb.Entry{
				Name:            "badlink",
				HardLinkId:      hl2,
				HardLinkCounter: 2,
				Attributes:      &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(orig)), Md5: badMd5},
			},
		}); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("A-P1-8 regression: mismatched MD5 hardlink under denied license returned %v, want FailedPrecondition", err)
		}
		gotSrc, _ := fsDenied.filer.FindEntry(ctx, "/d/src")
		if !bytes.Equal(gotSrc.Content, orig) {
			t.Fatalf("A-P1-8 regression: rejected hardlink still corrupted /d/src content to %q", gotSrc.Content)
		}
	})

	// --- A-P2-2 & isValidPeerHost: IPv6 Zone ID preservation + URI-special rejection ---
	t.Run("AP2_2_IPv6ZoneIDAndValidPeerHost", func(t *testing.T) {
		g := newLicensePeerGuard(pb.ServerAddress("[fe80::1%eth0]:9333"), nil, "fe80::2%eth0,fe80::/64")
		eth0Ctx := peer.NewContext(ctx, &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("fe80::1"), Port: 50000, Zone: "eth0"}})
		eth1Ctx := peer.NewContext(ctx, &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("fe80::1"), Port: 50000, Zone: "eth1"}})
		a0, ok0 := licenseCallerAddr(eth0Ctx)
		a1, ok1 := licenseCallerAddr(eth1Ctx)
		if !ok0 || !ok1 || a0.Zone() != "eth0" || a1.Zone() != "eth1" {
			t.Fatalf("A-P2-2 regression: licenseCallerAddr dropped zone: (%v,%v) (%v,%v)", a0, ok0, a1, ok1)
		}
		// Exact peer literal without CIDR: eth0 allowed, eth1 denied!
		gLiteral := newLicensePeerGuard(pb.ServerAddress("[fe80::1%eth0]:9333"), nil, "")
		if !gLiteral.allowsAddr(ctx, a0, gLiteral.static) {
			t.Fatalf("A-P2-2 regression: [fe80::1%%eth0] rejected against matching zoned peer host")
		}
		if gLiteral.allowsAddr(ctx, a1, gLiteral.static) {
			t.Fatalf("A-P2-2 regression: [fe80::1%%eth1] wrongly matched [fe80::1%%eth0]")
		}
		// Exact zoned extra IP & unzoned CIDR in peer_ips both work!
		a2, _ := licenseCallerAddr(peer.NewContext(ctx, &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP("fe80::2"), Port: 50000, Zone: "eth0"}}))
		if !g.allowsAddr(ctx, a2, nil) || !g.allowsAddr(ctx, a1, nil) {
			t.Fatalf("A-P2-2 regression: zoned peer_ips / link-local CIDR failed to match")
		}
		// isValidPeerHost rejects URI-special chars while allowing IPv6 zone '%'.
		if !isValidPeerHost("fe80::1%eth0") {
			t.Fatalf("isValidPeerHost rejected valid IPv6 zone host %q", "fe80::1%eth0")
		}
		for _, bad := range []string{"evil.com/path", "user@evil.com", "host?x=1", "host#frag", `host\bad`} {
			if isValidPeerHost(bad) {
				t.Fatalf("isValidPeerHost accepted URI-special host %q", bad)
			}
		}
	})

	// --- A-P1-3, A-P1-4, A-P1-5: RaftServer.updatePeersWithContext ---
	startCustomRaftR4 := func(t *testing.T, servers []raft.Server, target []string, peersImpl license.Peers) (*RaftServer, *raft.Raft, func()) {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, license.StateFileName), []byte(fmt.Sprintf(`{"schema_version":1,"cluster_id":%q}`, licensetest.ClusterID)), 0600); err != nil {
			t.Fatal(err)
		}
		now := time.Now().Unix()
		licPath := filepath.Join(dir, "license.jwt")
		if err := os.WriteFile(licPath, []byte(licensetest.Certificate(1, now-3600, now+3600, license.FeatureDataRead)), 0600); err != nil {
			t.Fatal(err)
		}
		nodes := make(map[string]*raft.Raft)
		trans := make(map[string]*raft.InmemTransport)
		var cfg raft.Configuration
		for _, sv := range servers {
			p := string(sv.ID)
			hc := raft.DefaultConfig()
			hc.LocalID = sv.ID
			hc.HeartbeatTimeout = 40 * time.Millisecond
			hc.ElectionTimeout = 40 * time.Millisecond
			hc.LeaderLeaseTimeout = 40 * time.Millisecond
			hc.CommitTimeout = 5 * time.Millisecond
			_, tr := raft.NewInmemTransport(sv.Address)
			ms := raft.NewInmemStore()
			rn, err := raft.NewRaft(hc, &comboNopFSM{}, ms, ms, raft.NewInmemSnapshotStore(), tr)
			if err != nil {
				t.Fatal(err)
			}
			nodes[p] = rn
			trans[p] = tr
			cfg.Servers = append(cfg.Servers, sv)
		}
		for a, ta := range trans {
			for b, tb := range trans {
				if a != b {
					ta.Connect(tb.LocalAddr(), tb)
				}
			}
		}
		if err := nodes[string(servers[0].ID)].BootstrapCluster(cfg).Error(); err != nil {
			t.Fatal(err)
		}
		var leaderID string
		var leaderRaft *raft.Raft
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) && leaderRaft == nil {
			for id, rn := range nodes {
				if rn.State() == raft.Leader {
					leaderID, leaderRaft = id, rn
					break
				}
			}
			time.Sleep(15 * time.Millisecond)
		}
		if leaderRaft == nil {
			t.Fatal("raft failed to elect leader")
		}
		ms := &MasterServer{Topo: &topology.Topology{HashicorpRaft: leaderRaft}}
		mgr, err := license.NewManager(license.ManagerOption{
			Self: leaderID, Dir: dir, LicenseFile: licPath, Trust: licensetest.Trust(t),
			Raft: masterRaft{ms}, Peers: peersImpl,
		})
		if err != nil {
			t.Fatal(err)
		}
		stopCh := make(chan struct{})
		go mgr.Run(stopCh)
		rCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := mgr.WaitReconciled(rCtx); err != nil {
			close(stopCh)
			t.Fatalf("WaitReconciled: %v", err)
		}
		pm := make(map[string]pb.ServerAddress)
		for _, tp := range target {
			if tp == "LEADER" {
				tp = leaderID
			}
			pm[tp] = pb.ServerAddress(tp)
		}
		return &RaftServer{peers: pm, serverAddr: pb.ServerAddress(leaderID), RaftHashicorp: leaderRaft, license: mgr}, leaderRaft, func() {
			close(stopCh)
			for _, rn := range nodes {
				rn.Shutdown()
			}
		}
	}
	mkSv := func(id string, suf raft.ServerSuffrage) raft.Server {
		return raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(pb.ServerAddress(id).ToGrpcAddress()), Suffrage: suf}
	}

	// A-P1-3: Staying healthy nonvoter (9463) promoted BEFORE lexicographically earlier brand-new peer (9460)!
	t.Run("AP1_3_PromoteStayingNonvotersBeforeJoiningNewPeers", func(t *testing.T) {
		p := &rootFixFlapPeers{
			probeOK: map[string]bool{"127.0.0.1:19460": true},
			syncOK:  map[string]bool{"127.0.0.1:19461": true, "127.0.0.1:19462": true, "127.0.0.1:19463": true, "127.0.0.1:19460": true},
		}
		// 9461 (leader, obsolete), 9462 (voter, staying), 9463 (nonvoter, staying); target adds 9460 (< 9463!).
		rs, lr, cleanup := startCustomRaftR4(t,
			[]raft.Server{
				mkSv("127.0.0.1:9461", raft.Voter),
				mkSv("127.0.0.1:9462", raft.Nonvoter),
				mkSv("127.0.0.1:9463", raft.Nonvoter),
			},
			[]string{"127.0.0.1:9460", "127.0.0.1:9462", "127.0.0.1:9463"},
			p,
		)
		defer cleanup()
		uCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		rs.updatePeersWithContext(uCtx)
		voters := map[string]bool{}
		for _, s := range lr.GetConfiguration().Configuration().Servers {
			if s.Suffrage == raft.Voter {
				voters[string(s.ID)] = true
			}
		}
		if !voters["127.0.0.1:9462"] || !voters["127.0.0.1:9463"] {
			t.Fatalf("A-P1-3 regression: staying nonvoters were not promoted before brand-new 9460 (voters=%v)", voters)
		}
	})

	// A-P1-4: Below-quota unreachable brand-new peer (9472) is cleaned up so healthy brand-new peer (9473) succeeds!
	t.Run("AP1_4_BelowQuotaFailedJoinCleanedUpForNextHealthyPeer", func(t *testing.T) {
		p := &rootFixFlapPeers{
			probeOK: map[string]bool{"127.0.0.1:19473": true},
			syncOK:  map[string]bool{"127.0.0.1:19471": true, "127.0.0.1:19473": true},
		}
		// Start with 1 voter (9471) + 1 voter (9470) = 2/3 below quota. Target adds dead 9472 AND healthy 9473.
		rs, lr, cleanup := startCustomRaftR4(t,
			[]raft.Server{
				mkSv("127.0.0.1:9470", raft.Voter),
				mkSv("127.0.0.1:9471", raft.Voter),
			},
			[]string{"127.0.0.1:9470", "127.0.0.1:9471", "127.0.0.1:9472", "127.0.0.1:9473"},
			p,
		)
		// Mark both initial peers reachable for sync.
		p.mu.Lock()
		p.syncOK["127.0.0.1:19470"] = true
		p.mu.Unlock()
		defer cleanup()
		uCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		rs.updatePeersWithContext(uCtx)
		hasDead, hasHealthyVoter := false, false
		for _, s := range lr.GetConfiguration().Configuration().Servers {
			if string(s.ID) == "127.0.0.1:9472" {
				hasDead = true
			}
			if string(s.ID) == "127.0.0.1:9473" && s.Suffrage == raft.Voter {
				hasHealthyVoter = true
			}
		}
		if hasDead || !hasHealthyVoter {
			t.Fatalf("A-P1-4 regression: dead peer 9472 leaked nonvoter slot and starved healthy 9473 (hasDead=%v hasHealthyVoter=%v)", hasDead, hasHealthyVoter)
		}
	})

	// A-P1-5: Final toRemove failure prevents obsolete leader from abdicating!
	t.Run("AP1_5_RemoveFailureBlocksLeaderAbdication", func(t *testing.T) {
		p := &rootFixFlapPeers{
			syncOK: map[string]bool{"127.0.0.1:19481": true, "127.0.0.1:19482": true},
			// 9483 is intentionally unreachable so RemoveMaster(9482) fails with PARTIAL_COMMIT if tried,
			// OR mark 9482 unreachable and target only {9482} while leader 9481 and obsolete 9483 are present.
		}
		// 3 voters: 9481, 9482, 9483. Pick leader dynamically; make 1 follower staying and 1 follower obsolete+up
		// while staying follower is DOWN so RemoveMaster(obsolete) returns PARTIAL_COMMIT!
		pAll := &rootFixFlapPeers{
			syncOK: map[string]bool{"127.0.0.1:19481": true, "127.0.0.1:19482": true, "127.0.0.1:19483": true},
		}
		rs, lr, cleanup := startCustomRaftR4(t,
			[]raft.Server{
				mkSv("127.0.0.1:9481", raft.Voter),
				mkSv("127.0.0.1:9482", raft.Voter),
				mkSv("127.0.0.1:9483", raft.Voter),
			},
			nil,
			pAll,
		)
		defer cleanup()
		_ = p
		var followers []string
		for _, s := range lr.GetConfiguration().Configuration().Servers {
			if string(s.ID) != string(rs.serverAddr) {
				followers = append(followers, string(s.ID))
			}
		}
		staying := followers[0]
		obsolete := followers[1]
		// Desired peers = {staying} only (leader and obsolete are both leaving).
		// Take staying follower offline so RemoveMaster(obsolete) fails with PARTIAL_COMMIT ->
		// leader MUST NOT abdicate and abandon the cluster!
		rs.peers = map[string]pb.ServerAddress{staying: pb.ServerAddress(staying)}
		pAll.mu.Lock()
		delete(pAll.syncOK, pb.ServerAddress(staying).ToGrpcAddress())
		pAll.mu.Unlock()
		uCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		rs.updatePeersWithContext(uCtx)
		leaderPresent := false
		for _, s := range lr.GetConfiguration().Configuration().Servers {
			if string(s.ID) == string(rs.serverAddr) {
				leaderPresent = true
			}
		}
		if !leaderPresent {
			t.Fatalf("A-P1-5 regression: leader %s abdicated despite failed removal of obsolete peer %s", rs.serverAddr, obsolete)
		}
	})
}
