package replication_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/repl_util"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/filersink"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/localsink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ============================================================================
// Phase 3 Property-Based Tests for weed/replication
// Covers historical bug fixes: 0155d2a1d (stop copies on license denial without
// damaging target) and bd4df872e (preserve denial of one chunk when another
// finishes later in parallel FilerSink copy).
// ============================================================================

type propFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volHost string
	mu      sync.Mutex
	created int
}

func (s *propFilerServer) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{
		"3": {Locations: []*filer_pb.Location{{Url: s.volHost, PublicUrl: s.volHost}}},
	}}, nil
}

func (s *propFilerServer) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{
		FileId:   "3,9999",
		Location: &filer_pb.Location{Url: s.volHost, PublicUrl: s.volHost},
	}, nil
}

func (s *propFilerServer) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	s.created++
	s.mu.Unlock()
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *propFilerServer) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, filer_pb.ErrNotFound
}

// TestProperty_ReplicationAndParallelChunkCopyLicenseDenial verifies across
// randomized chunk counts, random denied chunk subsets, and randomized chunk
// response delays:
//  1. LocalSink NEVER creates or truncates the target file when chunk 0 is denied.
//  2. FilerSink parallel chunk copy ALWAYS returns ErrLicenseDenied whenever ANY
//     subset of chunks is denied (even if other chunks finish later with 200 OK),
//     and NEVER calls CreateEntry on the target filer.
func TestProperty_ReplicationAndParallelChunkCopyLicenseDenial(t *testing.T) {
	util_http.InitGlobalHttpClient()
	rng := rand.New(rand.NewPCG(20261207, 60))

	for trial := 0; trial < 20; trial++ {
		numChunks := 2 + rng.IntN(5) // 2..6 chunks
		denied := make(map[string]bool)
		delays := make(map[string]time.Duration)
		chunks := make([]*filer_pb.FileChunk, numChunks)

		// Guarantee at least one chunk is denied and at least one chunk succeeds slowly.
		deniedIdx := rng.IntN(numChunks)
		for i := 0; i < numChunks; i++ {
			fid := fmt.Sprintf("3,%08x", i+1)
			chunks[i] = &filer_pb.FileChunk{FileId: fid, Offset: int64(i * 16), Size: 16}
			if i == deniedIdx || rng.IntN(3) == 0 {
				denied[fid] = true
				delays[fid] = time.Duration(rng.IntN(5)) * time.Millisecond
			} else {
				// Succeeding chunks deliberately finish later than denied ones (bd4df872e).
				delays[fid] = time.Duration(10+rng.IntN(20)) * time.Millisecond
			}
		}

		volSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost || r.Method == http.MethodPut {
				w.WriteHeader(http.StatusCreated)
				_, _ = w.Write([]byte(`{"size":16}`))
				return
			}
			fid := strings.TrimPrefix(r.URL.Path, "/")
			time.Sleep(delays[fid])
			if denied[fid] {
				w.Header().Set(license.ReasonHeader, string(license.ReasonExpired))
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"error":"license_denied","reason":"EXPIRED"}`))
				return
			}
			_, _ = w.Write([]byte("0123456789abcdef"))
		}))
		volHost := strings.TrimPrefix(volSrv.URL, "http://")

		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			volSrv.Close()
			t.Fatal(err)
		}
		fSrv := &propFilerServer{volHost: volHost}
		gSrv := grpc.NewServer()
		filer_pb.RegisterSeaweedFilerServer(gSrv, fSrv)
		go gSrv.Serve(lis)

		src := &source.FilerSource{}
		if err := src.DoInitialize("", lis.Addr().String(), "/", false); err != nil {
			t.Fatal(err)
		}

		entry := &filer_pb.Entry{
			Name:       "multi.bin",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(numChunks * 16)},
			Chunks:     chunks,
		}

		// 1. FilerSink parallel chunk copy must return ErrLicenseDenied and not CreateEntry (bd4df872e).
		fsink := &filersink.FilerSink{}
		if err := fsink.DoInitialize("", lis.Addr().String(), "/dst", "", "", 0, "", grpc.WithTransportCredentials(insecure.NewCredentials()), false); err != nil {
			t.Fatal(err)
		}
		fsink.SetSourceFiler(src)
		err = fsink.CreateEntry("/dst/multi.bin", entry, nil)
		if !errors.Is(err, util_http.ErrLicenseDenied) {
			gSrv.Stop()
			volSrv.Close()
			t.Fatalf("trial %d (chunks=%d denied=%v): FilerSink lost ErrLicenseDenied: got %v", trial, numChunks, denied, err)
		}
		if fSrv.created != 0 {
			gSrv.Stop()
			volSrv.Close()
			t.Fatalf("trial %d: FilerSink called CreateEntry %d times despite license denial", trial, fSrv.created)
		}

		// 2. LocalSink: when chunk 0 is denied, pre-existing target file is untouched (0155d2a1d).
		if denied[chunks[0].FileId] {
			dir := t.TempDir()
			target := filepath.Join(dir, "existing.bin")
			if err := os.WriteFile(target, []byte("precious-existing-backup"), 0644); err != nil {
				t.Fatal(err)
			}
			ls := &localsink.LocalSink{Dir: dir}
			ls.SetSourceFiler(src)
			err = ls.CreateEntry(target, entry, nil)
			if !errors.Is(err, util_http.ErrLicenseDenied) {
				gSrv.Stop()
				volSrv.Close()
				t.Fatalf("trial %d: LocalSink expected ErrLicenseDenied, got %v", trial, err)
			}
			got, _ := os.ReadFile(target)
			if string(got) != "precious-existing-backup" {
				gSrv.Stop()
				volSrv.Close()
				t.Fatalf("trial %d: LocalSink damaged pre-existing target file: got %q", trial, got)
			}
		}

		gSrv.Stop()
		volSrv.Close()
	}
}

type multiReplicaLookupFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	hosts []string
}

func (s *multiReplicaLookupFiler) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	locs := make([]*filer_pb.Location, 0, len(s.hosts))
	for _, h := range s.hosts {
		locs = append(locs, &filer_pb.Location{Url: h, PublicUrl: h})
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{
		"3": {Locations: locs},
	}}, nil
}

type commitTrackingWriter struct {
	ctx       context.Context
	buf       bytes.Buffer
	committed bool
	aborted   bool
}

func (w *commitTrackingWriter) Write(p []byte) (int, error) { return w.buf.Write(p) }
func (w *commitTrackingWriter) Close() error {
	if w.ctx.Err() != nil {
		w.aborted = true
	} else {
		w.committed = true
	}
	return nil
}

// TestRegression_P0_StreamEntryToWriterAbortsOnCorruptTruncatedGzip covers P0-REG-3:
// When a truncated gzip chunk fails CRC32 trailer verification after emitting bytes:
//   - 1-replica [corrupt]: StreamEntryToWriter must return an error and abort the writer
//     (never silently commit corrupt bytes with err==nil).
//   - 2-replica [corrupt, good]: StreamEntryToWriter must abort immediately after replica 1
//     emits corrupt bytes and fails, never switching to replica 2 to emit 2x bytes and commit.
func TestRegression_P0_StreamEntryToWriterAbortsOnCorruptTruncatedGzip(t *testing.T) {
	util_http.InitGlobalHttpClient()

	gzipBytes := func(p []byte) []byte {
		var b bytes.Buffer
		gw := gzip.NewWriter(&b)
		_, _ = gw.Write(p)
		_ = gw.Close()
		return b.Bytes()
	}

	// Needle has 200 uncompressed bytes, chunk was truncated in place to Size=100.
	badNeedle := gzipBytes(bytes.Repeat([]byte("B"), 200))
	badNeedle[len(badNeedle)-6] ^= 0xff // corrupt gzip CRC32 trailer
	goodNeedle := gzipBytes(bytes.Repeat([]byte("G"), 200))

	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(badNeedle)
	}))
	defer badSrv.Close()

	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(goodNeedle)
	}))
	defer goodSrv.Close()

	badHost := strings.TrimPrefix(badSrv.URL, "http://")
	goodHost := strings.TrimPrefix(goodSrv.URL, "http://")

	runCase := func(name string, hosts []string) {
		t.Helper()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		gSrv := grpc.NewServer()
		filer_pb.RegisterSeaweedFilerServer(gSrv, &multiReplicaLookupFiler{hosts: hosts})
		go gSrv.Serve(lis)
		defer gSrv.Stop()

		src := &source.FilerSource{}
		if err := src.DoInitialize("", lis.Addr().String(), "/", false); err != nil {
			t.Fatal(err)
		}
		entry := &filer_pb.Entry{
			Name:       "trunc.bin",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 100},
			Chunks:     []*filer_pb.FileChunk{{FileId: "3,01020304", Offset: 0, Size: 100, IsCompressed: true}},
		}

		var w *commitTrackingWriter
		err = repl_util.StreamEntryToWriter(entry, src, func(ctx context.Context) (io.WriteCloser, error) {
			w = &commitTrackingWriter{ctx: ctx}
			return w, nil
		})
		if err == nil {
			t.Fatalf("P0-REG-3 regression (%s): StreamEntryToWriter returned err==nil (committed=%v len=%d)",
				name, w != nil && w.committed, w.buf.Len())
		}
		if w != nil && w.committed {
			t.Fatalf("P0-REG-3 regression (%s): writer was committed instead of aborted (len=%d)", name, w.buf.Len())
		}
		if w != nil && w.buf.Len() > 100 {
			t.Fatalf("P0-REG-3 regression (%s): duplicate bytes written across replicas: got %d bytes (want <= 100)", name, w.buf.Len())
		}
	}

	runCase("1-replica-corrupt", []string{badHost})
	runCase("2-replica-corrupt-then-good", []string{badHost, goodHost})
}

type stubUpdateTargetFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	existing *filer_pb.Entry
}

func (s *stubUpdateTargetFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: s.existing}, nil
}

func (s *stubUpdateTargetFiler) UpdateEntry(context.Context, *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	return &filer_pb.UpdateEntryResponse{}, nil
}

// TestRegression_P1_FilerSinkNilFilerSourceDoesNotPanic covers P1-REG-10:
// FilerSink.UpdateEntry must not panic when fs.filerSource == nil.
func TestRegression_P1_FilerSinkNilFilerSourceDoesNotPanic(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	existing := &filer_pb.Entry{
		Name:       "doc.txt",
		Content:    []byte("v1"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 2, Mtime: 10},
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubUpdateTargetFiler{existing: existing})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	fsink := &filersink.FilerSink{}
	if err := fsink.DoInitialize("", lis.Addr().String(), "/dst", "", "", 0, "", grpc.WithTransportCredentials(insecure.NewCredentials()), false); err != nil {
		t.Fatal(err)
	}
	// Deliberately leave fsink.filerSource == nil!
	newEntry := &filer_pb.Entry{
		Name:       "doc.txt",
		Content:    []byte("v2"),
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 2, Mtime: 20},
	}
	if _, err := fsink.UpdateEntry("/dst/doc.txt", existing, "/dst", newEntry, false, nil); err != nil {
		t.Fatalf("P1-REG-10 regression: FilerSink.UpdateEntry with nil filerSource failed: %v", err)
	}
}

// TestRegression_P1_CopyFromChunkViewsPreservesFirstWriteErrOver64KiB covers P1-REM-13:
// On a >64 KiB chunk (multiple ReadUrlAsStream callbacks), if the first writeFunc
// call returns an error and the second returns nil, CopyFromChunkViews must return
// the first error rather than overwriting it with nil.
func TestRegression_P1_CopyFromChunkViewsPreservesFirstWriteErrOver64KiB(t *testing.T) {
	util_http.InitGlobalHttpClient()

	payload := bytes.Repeat([]byte("A"), 128*1024) // 128 KiB (> 64 KiB buffer)
	volSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(payload)
	}))
	defer volSrv.Close()
	volHost := strings.TrimPrefix(volSrv.URL, "http://")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &multiReplicaLookupFiler{hosts: []string{volHost}})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	src := &source.FilerSource{}
	if err := src.DoInitialize("", lis.Addr().String(), "/", false); err != nil {
		t.Fatal(err)
	}
	entry := &filer_pb.Entry{
		Name:       "big.bin",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(payload))},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01020304", Offset: 0, Size: uint64(len(payload))}},
	}

	injected := errors.New("disk full on first 64KiB write")
	var calls int
	err = repl_util.StreamEntryToWriter(entry, src, func(ctx context.Context) (io.WriteCloser, error) {
		return &failFirstWriteCloser{failErr: injected, calls: &calls}, nil
	})
	if !errors.Is(err, injected) {
		t.Fatalf("P1-REM-13 regression: StreamEntryToWriter lost first writeErr on >64KiB chunk: got %v (want %v)", err, injected)
	}
}

type failFirstWriteCloser struct {
	failErr error
	calls   *int
}

func (w *failFirstWriteCloser) Write(p []byte) (int, error) {
	*w.calls++
	if *w.calls == 1 {
		return 0, w.failErr
	}
	return len(p), nil
}
func (w *failFirstWriteCloser) Close() error { return nil }

// TestRegression_P1_LocalSinkMultiChunkDeniedPreservesExistingFile covers P1-REM-14:
// When chunk 0 succeeds and chunk 1 fails with ErrLicenseDenied, LocalSink must
// NOT overwrite or truncate a pre-existing backup file on disk, and must clean up
// any staging temp file.
func TestRegression_P1_LocalSinkMultiChunkDeniedPreservesExistingFile(t *testing.T) {
	util_http.InitGlobalHttpClient()

	volSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "3,00000001") {
			_, _ = w.Write([]byte("chunk0-data-0000"))
			return
		}
		w.Header().Set(license.ReasonHeader, string(license.ReasonExpired))
		w.WriteHeader(http.StatusForbidden)
	}))
	defer volSrv.Close()
	volHost := strings.TrimPrefix(volSrv.URL, "http://")

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &multiReplicaLookupFiler{hosts: []string{volHost}})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	src := &source.FilerSource{}
	if err := src.DoInitialize("", lis.Addr().String(), "/", false); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	target := filepath.Join(dir, "backup.bin")
	if err := os.WriteFile(target, []byte("precious-existing-backup"), 0644); err != nil {
		t.Fatal(err)
	}

	ls := &localsink.LocalSink{Dir: dir}
	ls.SetSourceFiler(src)
	entry := &filer_pb.Entry{
		Name:       "backup.bin",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 32},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "3,00000001", Offset: 0, Size: 16},
			{FileId: "3,00000002", Offset: 16, Size: 16},
		},
	}

	err = ls.CreateEntry(target, entry, nil)
	if !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("expected ErrLicenseDenied on chunk 1, got %v", err)
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "precious-existing-backup" {
		t.Fatalf("P1-REM-14 regression: LocalSink destroyed pre-existing backup file on chunk-1 denial: got %q", got)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("P1-REM-14 regression: orphan staging files left in %s: %d entries", dir, len(entries))
	}
}

// TestComboRegression_CopyFromChunkViewsEncCorruptAndLocalSinkNilAttrs covers P2 #8:
//   - 1-replica corrupt encrypted chunk returns error instead of silently returning nil
//   - 2-replica corrupt encrypted chunk fails over cleanly to healthy replica 2
//   - LocalSink.CreateEntry with entry.Attributes == nil does not panic
func TestComboRegression_CopyFromChunkViewsEncCorruptAndLocalSinkNilAttrs(t *testing.T) {
	util_http.InitGlobalHttpClient()
	cipherKey := util.GenCipherKey()
	goodEnc, err := util.Encrypt([]byte("secret-payload!!"), cipherKey)
	if err != nil {
		t.Fatal(err)
	}
	badEnc := append([]byte(nil), goodEnc...)
	badEnc[len(badEnc)-1] ^= 0xFF

	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(badEnc)
	}))
	defer badSrv.Close()
	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(goodEnc)
	}))
	defer goodSrv.Close()

	startSrc := func(hosts []string) *source.FilerSource {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		gSrv := grpc.NewServer()
		filer_pb.RegisterSeaweedFilerServer(gSrv, &multiReplicaLookupFiler{hosts: hosts})
		go gSrv.Serve(lis)
		t.Cleanup(gSrv.Stop)
		src := &source.FilerSource{}
		if err := src.DoInitialize("", lis.Addr().String(), "/", false); err != nil {
			t.Fatal(err)
		}
		return src
	}

	entry := &filer_pb.Entry{
		Name:       "enc.bin",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 16},
		Chunks:     []*filer_pb.FileChunk{{FileId: "3,01020304", Offset: 0, Size: 16, CipherKey: cipherKey}},
	}

	// 1-replica enc-corrupt MUST return an error (not nil) and must NOT overwrite existing backup.
	dir := t.TempDir()
	target := filepath.Join(dir, "enc.bin")
	if err := os.WriteFile(target, []byte("existing-good-backup"), 0644); err != nil {
		t.Fatal(err)
	}
	ls1 := &localsink.LocalSink{Dir: dir}
	ls1.SetSourceFiler(startSrc([]string{strings.TrimPrefix(badSrv.URL, "http://")}))
	if err := ls1.CreateEntry(target, entry, nil); err == nil {
		t.Fatal("P2 #8 regression: 1-replica enc-corrupt silently returned nil")
	}
	if got, _ := os.ReadFile(target); string(got) != "existing-good-backup" {
		t.Fatalf("P2 #8 regression: 1-replica enc-corrupt overwrote backup with %q", got)
	}

	// 2-replica enc-corrupt -> healthy replica 2 MUST succeed!
	ls2 := &localsink.LocalSink{Dir: dir}
	ls2.SetSourceFiler(startSrc([]string{strings.TrimPrefix(badSrv.URL, "http://"), strings.TrimPrefix(goodSrv.URL, "http://")}))
	if err := ls2.CreateEntry(target, entry, nil); err != nil {
		t.Fatalf("P2 #8 regression: 2-replica enc-corrupt failed to fail over: %v", err)
	}
	if got, _ := os.ReadFile(target); string(got) != "secret-payload!!" {
		t.Fatalf("unexpected failover content: %q", got)
	}

	// Nil Attributes on LocalSink.CreateEntry must not panic!
	nilTarget := filepath.Join(dir, "nilattrs.bin")
	if err := ls2.CreateEntry(nilTarget, &filer_pb.Entry{Name: "nilattrs.bin", Content: []byte("ok")}, nil); err != nil {
		t.Fatalf("P2 #8 regression: LocalSink.CreateEntry with nil Attributes failed: %v", err)
	}

	// Root-fix P1 #21: Replica 1 retryable error (badEnc/500) + Replica 2 non-retryable error (401)
	// must NEVER silently return nil and drop the chunk!
	unauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer unauthSrv.Close()
	lsMixed := &localsink.LocalSink{Dir: dir}
	lsMixed.SetSourceFiler(startSrc([]string{strings.TrimPrefix(badSrv.URL, "http://"), strings.TrimPrefix(unauthSrv.URL, "http://")}))
	if err := lsMixed.CreateEntry(filepath.Join(dir, "mixed-err.bin"), entry, nil); err == nil {
		t.Fatal("P1 #21 regression: Replica 2 HTTP 401 masked Replica 1 corrupt-encrypted error and returned nil")
	}
}
