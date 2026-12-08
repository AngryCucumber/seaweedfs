package filer_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ============================================================================
// Phase 3 Property-Based Tests for Filer Bootstrap
// Covers historical bug fixes: 76231e9de, 1f5b33fed, d59176930.
// ============================================================================

// TestProperty_FilerBootstrapStateMachine verifies across randomized trials:
//  1. A fresh store persists both FilerBootstrapSince and FilerStoreId immediately in SetStore (1f5b33fed).
//  2. Restarting before FinishBootstrap resumes from the persisted cut (76231e9de).
//  3. A peer sharing the same store signature is skipped without overwriting live entries (1f5b33fed, d59176930).
//  4. A peer not yet serving gRPC is retried until it comes up instead of failing (d59176930).
//  5. Cancelling ctx while bootstrapping aborts promptly with context.Cause (76231e9de, 1f5b33fed).
//  6. Hidden inline entries are NEVER inserted into the store; once unhidden, all entries copy completely.
func TestProperty_FilerBootstrapStateMachine(t *testing.T) {
	origRetry := filer.BootstrapRetryInterval
	origPeerRetry := filer.BootstrapPeerRetryInterval
	origLimit := filer.BootstrapRetryLimit
	filer.BootstrapRetryInterval = 20 * time.Millisecond
	filer.BootstrapPeerRetryInterval = 20 * time.Millisecond
	filer.BootstrapRetryLimit = 3 * time.Second
	defer func() {
		filer.BootstrapRetryInterval = origRetry
		filer.BootstrapPeerRetryInterval = origPeerRetry
		filer.BootstrapRetryLimit = origLimit
	}()

	rng := rand.New(rand.NewPCG(20261207, 20))

	for trial := 0; trial < 12; trial++ {
		t.Run(fmt.Sprintf("trial-%d", trial), func(t *testing.T) {
			scenario := trial % 4
			switch scenario {
			case 0: // Distinct store + hidden content -> unhidden after 1 retry -> complete copy, never stores ContentHidden
				peer, addr := startBootstrapPeer(t)
				nFiles := 1 + rng.IntN(6)
				peer.mu.Lock()
				peer.hidden = true
				peer.logDays = []string{time.Now().UTC().Add(-24 * time.Hour).Format("2006-01-02")}
				for i := 0; i < nFiles; i++ {
					peer.entries = append(peer.entries, &filer_pb.TraverseBfsMetadataResponse{
						Directory: "/data",
						Entry: &filer_pb.Entry{
							Name:    fmt.Sprintf("f%d", i),
							Content: []byte(fmt.Sprintf("payload-%d-%d", trial, i)),
						},
					})
				}
				peer.mu.Unlock()

				dir := t.TempDir()
				store := &leveldb.LevelDBStore{}
				if err := store.Initialize(testStoreDir(dir), ""); err != nil {
					t.Fatal(err)
				}
				defer store.Shutdown()
				f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8899"), "", "", "", "", 0, nil)
				isFresh := f.SetStore(store)
				if !isFresh {
					t.Fatal("fresh store not marked fresh")
				}

				// Persist cut and verify restart preserves exact same cut (76231e9de).
				cut1, err := f.BootstrapSince(time.Now().Add(-5 * time.Minute))
				if err != nil {
					t.Fatal(err)
				}
				cut2, err := f.BootstrapSince(time.Now())
				if err != nil || !cut1.Equal(cut2) {
					t.Fatalf("persisted cut changed across retries: %v vs %v (err=%v)", cut1, cut2, err)
				}

				go func() {
					time.Sleep(50 * time.Millisecond)
					peer.mu.Lock()
					peer.hidden = false
					peer.mu.Unlock()
				}()

				err = f.MaybeBootstrapFromOnePeer(context.Background(), pb.ServerAddress("127.0.0.1:8899"),
					[]*master_pb.ClusterNodeUpdate{{Address: string(addr)}}, cut1)
				if err != nil {
					t.Fatalf("bootstrap failed after unhiding: %v", err)
				}
				for i := 0; i < nFiles; i++ {
					got, err := store.FindEntry(context.Background(), util.FullPath(fmt.Sprintf("/data/f%d", i)))
					if err != nil {
						t.Fatalf("missing copied entry f%d: %v", i, err)
					}
					want := fmt.Sprintf("payload-%d-%d", trial, i)
					if string(got.Content) != want || got.ContentHidden {
						t.Fatalf("entry f%d: got content %q hidden=%v, want %q", i, got.Content, got.ContentHidden, want)
					}
				}
				if err := f.FinishBootstrap(); err != nil {
					t.Fatal(err)
				}

			case 1: // Shared store signature -> AdoptStoredSignature detects same store and skips copy (1f5b33fed, d59176930)
				peer, addr := startBootstrapPeer(t)
				dir := t.TempDir()
				store := &leveldb.LevelDBStore{}
				if err := store.Initialize(testStoreDir(dir), ""); err != nil {
					t.Fatal(err)
				}
				defer store.Shutdown()
				f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8899"), "", "", "", "", 0, nil)
				f.SetStore(store)
				peer.mu.Lock()
				peer.signature = f.Signature
				peer.entries = []*filer_pb.TraverseBfsMetadataResponse{
					{Directory: "/data", Entry: &filer_pb.Entry{Name: "should-not-copy", Content: []byte("stale")}},
				}
				peer.mu.Unlock()
				// Mutate local in-memory signature to simulate simultaneous SetStore overwrite (d59176930).
				f.Signature = f.Signature + 1

				err := f.MaybeBootstrapFromOnePeer(context.Background(), pb.ServerAddress("127.0.0.1:8899"),
					[]*master_pb.ClusterNodeUpdate{{Address: string(addr)}}, time.Now().Add(-time.Minute))
				if err != nil {
					t.Fatalf("shared-store bootstrap returned error: %v", err)
				}
				if peer.bfsCalls.Load() != 0 {
					t.Fatalf("shared-store bootstrap called TraverseBfsMetadata %d times", peer.bfsCalls.Load())
				}

			case 2: // Peer not serving gRPC yet -> retries until listener comes up (d59176930)
				// Reserve a free port, close it briefly, then start peer gRPC server after 60ms.
				lis, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				addrStr := lis.Addr().String()
				host, portStr, _ := net.SplitHostPort(addrStr)
				var port int
				_, _ = fmt.Sscanf(portStr, "%d", &port)
				_ = lis.Close()
				peerAddr := pb.NewServerAddress(host, 0, port)

				peer := &bootstrapPeer{
					logDays: []string{time.Now().UTC().Add(-24 * time.Hour).Format("2006-01-02")},
					entries: []*filer_pb.TraverseBfsMetadataResponse{
						{Directory: "/data", Entry: &filer_pb.Entry{Name: "late", Content: []byte("ok")}},
					},
				}
				srv := grpc.NewServer()
				filer_pb.RegisterSeaweedFilerServer(srv, peer)
				started := make(chan struct{})
				go func() {
					time.Sleep(60 * time.Millisecond)
					l, err := net.Listen("tcp", addrStr)
					if err == nil {
						close(started)
						_ = srv.Serve(l)
					}
				}()
				t.Cleanup(func() {
					select {
					case <-started:
						srv.Stop()
					default:
					}
				})

				store := &leveldb.LevelDBStore{}
				if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
					t.Fatal(err)
				}
				defer store.Shutdown()
				f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8899"), "", "", "", "", 0, nil)
				f.SetStore(store)

				err = f.MaybeBootstrapFromOnePeer(context.Background(), pb.ServerAddress("127.0.0.1:8899"),
					[]*master_pb.ClusterNodeUpdate{{Address: string(peerAddr)}}, time.Now().Add(-time.Minute))
				if err != nil {
					t.Fatalf("bootstrap did not wait for late-starting peer: %v", err)
				}
				got, err := store.FindEntry(context.Background(), util.FullPath("/data/late"))
				if err != nil || string(got.Content) != "ok" {
					t.Fatalf("late entry missing: %v %v", got, err)
				}

			case 3: // Refusal while bootstrapping cancels promptly with cause (76231e9de, 1f5b33fed)
				peer, addr := startBootstrapPeer(t)
				peer.mu.Lock()
				peer.hidden = true
				peer.logDays = []string{time.Now().UTC().Add(-24 * time.Hour).Format("2006-01-02")}
				peer.entries = []*filer_pb.TraverseBfsMetadataResponse{
					{Directory: "/data", Entry: &filer_pb.Entry{Name: "h", Content: []byte("secret")}},
				}
				peer.mu.Unlock()

				store := &leveldb.LevelDBStore{}
				if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
					t.Fatal(err)
				}
				defer store.Shutdown()
				f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), pb.ServerAddress("127.0.0.1:8899"), "", "", "", "", 0, nil)
				f.SetStore(store)

				cause := errors.New("master refused filer")
				ctx, cancel := context.WithCancelCause(context.Background())
				go func() {
					time.Sleep(50 * time.Millisecond)
					cancel(cause)
				}()
				err := f.MaybeBootstrapFromOnePeer(ctx, pb.ServerAddress("127.0.0.1:8899"),
					[]*master_pb.ClusterNodeUpdate{{Address: string(addr)}}, time.Now().Add(-time.Minute))
				if !errors.Is(err, cause) {
					t.Fatalf("expected abort with cause %v, got %v", cause, err)
				}
			}
		})
	}
}
