package replication_test

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/filersink"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/localsink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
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
