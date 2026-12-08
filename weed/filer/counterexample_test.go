package filer_test

import (
	"context"
	"errors"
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
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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
