package weed_server

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb"
	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/license/licensetest"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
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

// TestCounterexample_Server_CanRenameBucketProtectionBypass
// Proves that Filer.CanRename("/buckets", "/etc", "prod") allows moving an
// entire S3 bucket into exempt /etc, bypassing DetectBucket isolation.
func TestCounterexample_Server_CanRenameBucketProtectionBypass(t *testing.T) {
	f := &filer.Filer{DirBucketsPath: "/buckets"}
	if err := f.CanRename(util.FullPath("/buckets"), util.FullPath("/etc"), "prod"); err == nil {
		t.Fatalf("COUNTEREXAMPLE [Filer P0-1]: CanRename(/buckets, /etc, prod) allowed moving entire S3 bucket into /etc")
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
