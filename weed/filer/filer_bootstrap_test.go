package filer_test

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// bootstrapPeer is a filer stub for the bootstrap: a namespace to copy,
// which may hide its inline content, a metadata log directory listing, and
// a subscription that replays recorded events.
type bootstrapPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu       sync.Mutex
	hidden   bool
	entries  []*filer_pb.TraverseBfsMetadataResponse
	logDays  []string
	logFiles map[string][]string
	listErr  map[string]error
	events   []*filer_pb.SubscribeMetadataResponse
	sinceNs  []int64
	bfsCalls atomic.Int32
	// signature is the peer's store signature; 0 gives 424242, a store of
	// its own.
	signature int32
}

func (p *bootstrapPeer) TraverseBfsMetadata(_ *filer_pb.TraverseBfsMetadataRequest, stream filer_pb.SeaweedFiler_TraverseBfsMetadataServer) error {
	p.bfsCalls.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, e := range p.entries {
		resp := &filer_pb.TraverseBfsMetadataResponse{Directory: e.Directory, Entry: &filer_pb.Entry{Name: e.Entry.Name, IsDirectory: e.Entry.IsDirectory, Content: e.Entry.Content, Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}}
		if p.hidden && len(e.Entry.Content) > 0 {
			resp.Entry.Content, resp.Entry.ContentHidden = nil, true
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	return nil
}

func (p *bootstrapPeer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.listErr[req.Directory]; err != nil {
		return err
	}
	sendPage := func(items []string, isDir bool) error {
		var sent uint32
		for _, item := range items {
			if req.StartFromFileName != "" {
				if req.InclusiveStartFrom {
					if item < req.StartFromFileName {
						continue
					}
				} else if item <= req.StartFromFileName {
					continue
				}
			}
			if req.Limit > 0 && sent >= req.Limit {
				break
			}
			if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{Name: item, IsDirectory: isDir}}); err != nil {
				return err
			}
			sent++
		}
		return nil
	}
	if req.Directory == filer.SystemLogDir {
		return sendPage(p.logDays, true)
	}
	if strings.HasPrefix(req.Directory, filer.SystemLogDir+"/") {
		day := strings.TrimPrefix(req.Directory, filer.SystemLogDir+"/")
		if files, ok := p.logFiles[day]; ok {
			return sendPage(files, false)
		}
	}
	return status.Errorf(codes.NotFound, "%s: %v", req.Directory, filer_pb.ErrNotFound)
}

// GetFilerConfiguration gives the peer's store signature, which the
// bootstrap and the aggregator read before copying or following it.
func (p *bootstrapPeer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.signature != 0 {
		return &filer_pb.GetFilerConfigurationResponse{Signature: p.signature}, nil
	}
	return &filer_pb.GetFilerConfigurationResponse{Signature: 424242}, nil
}

func (p *bootstrapPeer) SubscribeLocalMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	p.mu.Lock()
	p.sinceNs = append(p.sinceNs, req.SinceNs)
	events := append([]*filer_pb.SubscribeMetadataResponse{}, p.events...)
	p.mu.Unlock()
	for _, e := range events {
		if e.TsNs > req.SinceNs {
			if err := stream.Send(e); err != nil {
				return err
			}
		}
	}
	<-stream.Context().Done()
	return nil
}

// testStoreDir configures a leveldb store in a directory.
type testStoreDir string

func (d testStoreDir) GetString(string) string                  { return string(d) }
func (d testStoreDir) GetBool(string) bool                      { return false }
func (d testStoreDir) GetInt(string) int                        { return 0 }
func (d testStoreDir) GetStringSlice(string) []string           { return nil }
func (d testStoreDir) SetDefault(key string, value interface{}) {}

func startBootstrapPeer(t *testing.T) (*bootstrapPeer, pb.ServerAddress) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	peer := &bootstrapPeer{}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, peer)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	port := listener.Addr().(*net.TCPAddr).Port
	return peer, pb.NewServerAddress("127.0.0.1", port-10000, port)
}

func newBootstrapFiler(t *testing.T, store filer.FilerStore) (*filer.Filer, bool) {
	t.Helper()
	f := filer.NewFiler(pb.ServerDiscovery{}, grpc.WithTransportCredentials(insecure.NewCredentials()), "127.0.0.1:8888", "", "", "", "", 255, nil)
	return f, f.SetStore(store)
}

// A fresh store gets its bootstrap cut and signature at once and stays
// fresh until its bootstrap completes, remembers the bootstrap cut of an
// unfinished attempt, and the copy from the peer stops after the retry
// limit or when the master refuses this filer.
func TestBootstrapFreshStoreUntilFinished(t *testing.T) {
	savedInterval, savedLimit := filer.BootstrapRetryInterval, filer.BootstrapRetryLimit
	filer.BootstrapRetryInterval, filer.BootstrapRetryLimit = 20*time.Millisecond, 100*time.Millisecond
	defer func() { filer.BootstrapRetryInterval, filer.BootstrapRetryLimit = savedInterval, savedLimit }()
	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	peer, peerAddr := startBootstrapPeer(t)
	nodes := []*master_pb.ClusterNodeUpdate{{Address: string(peerAddr), CreatedAtNs: 1, IsAdd: true}}
	self := pb.ServerAddress("127.0.0.1:8888")
	ctx := context.Background()

	before := time.Now().Add(-filer.LogFlushInterval)
	f, fresh := newBootstrapFiler(t, store)
	if !fresh {
		t.Fatal("new store is not fresh")
	}
	if v, err := store.KvGet(ctx, []byte(filer.FilerStoreId)); err != nil || int32(util.BytesToUint32(v)) != f.Signature {
		t.Fatalf("signature not written at once: %x %v, want %d", v, err, f.Signature)
	}
	// SetStore persisted the cut; a later call keeps it.
	since, err := f.BootstrapSince(time.Now())
	if err != nil || since.Before(before) || since.After(time.Now().Add(-filer.LogFlushInterval)) {
		t.Fatalf("first cut %v %v", since, err)
	}
	cut := since

	// The peer hides content: retries, then gives up.
	peer.mu.Lock()
	peer.hidden = true
	peer.entries = []*filer_pb.TraverseBfsMetadataResponse{
		{Directory: "/", Entry: &filer_pb.Entry{Name: "d", IsDirectory: true}},
		{Directory: "/d", Entry: &filer_pb.Entry{Name: "x", Content: []byte("x")}},
	}
	peer.mu.Unlock()
	err = f.MaybeBootstrapFromOnePeer(ctx, self, nodes, since)
	if err == nil || !strings.Contains(err.Error(), "still hides content") {
		t.Fatalf("hidden peer: %v", err)
	}
	if peer.bfsCalls.Load() < 2 {
		t.Fatalf("%d attempts", peer.bfsCalls.Load())
	}

	// Refused by the master: stops at once with the cause.
	filer.BootstrapRetryLimit = time.Hour
	refused, abort := context.WithCancelCause(ctx)
	abort(errors.New("master refused this filer: NODE_LIMIT_EXCEEDED"))
	err = f.MaybeBootstrapFromOnePeer(refused, self, nodes, since)
	if err == nil || !strings.Contains(err.Error(), "NODE_LIMIT_EXCEEDED") {
		t.Fatalf("refused: %v", err)
	}

	// A restart finds the store fresh, with the same cut and signature.
	f2, fresh := newBootstrapFiler(t, store)
	if !fresh || f2.Signature != f.Signature {
		t.Fatalf("restart: fresh %v, signature %d want %d", fresh, f2.Signature, f.Signature)
	}
	since2, err := f2.BootstrapSince(time.Now())
	if err != nil || !since2.Equal(cut) {
		t.Fatalf("resumed cut %v %v, want %v", since2, err, cut)
	}

	// The peer's log no longer reaches the cut: refused with the hint.
	peer.mu.Lock()
	peer.hidden = false
	peer.logDays = []string{since.UTC().Add(48 * time.Hour).Format("2006-01-02")}
	peer.mu.Unlock()
	err = f2.MaybeBootstrapFromOnePeer(ctx, self, nodes, since2)
	if err == nil || !strings.Contains(err.Error(), "empty this filer's store") {
		t.Fatalf("log gap: %v", err)
	}
	peer.mu.Lock()
	today := since.UTC().Format("2006-01-02")
	peer.logDays = []string{today, since.UTC().Add(24 * time.Hour).Format("2006-01-02")}
	peer.logFiles = map[string][]string{
		today: {since.UTC().Format("15-04") + ".00000001"},
	}
	peer.mu.Unlock()
	if err := f2.MaybeBootstrapFromOnePeer(ctx, self, nodes, since2); err != nil {
		t.Fatal(err)
	}
	if e, err := f2.FindEntry(ctx, "/d/x"); err != nil || string(e.Content) != "x" {
		t.Fatalf("copied entry %+v %v", e, err)
	}
	if err := f2.FinishBootstrap(); err != nil {
		t.Fatal(err)
	}
	if _, err := store.KvGet(ctx, []byte(filer.FilerBootstrapSince)); err != filer.ErrKvNotFound {
		t.Fatalf("cut kept after the bootstrap: %v", err)
	}
	f3, fresh := newBootstrapFiler(t, store)
	if fresh || f3.Signature != f2.Signature {
		t.Fatalf("after the bootstrap: fresh %v, signature %d want %d", fresh, f3.Signature, f2.Signature)
	}
}

// A file copied by a first attempt and deleted at the source before the
// second one is gone once the events from the cut are replayed: the
// subscriptions start from the persisted cut, not from the restart time.
func TestBootstrapReplaysFromCut(t *testing.T) {
	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	peer, peerAddr := startBootstrapPeer(t)
	nodes := []*master_pb.ClusterNodeUpdate{{Address: string(peerAddr), CreatedAtNs: 1, IsAdd: true}}
	self := pb.ServerAddress("127.0.0.1:8888")
	ctx := context.Background()

	// The first attempt copied /d/x and did not finish.
	f, _ := newBootstrapFiler(t, store)
	cut, err := f.BootstrapSince(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Store.InsertEntry(ctx, &filer.Entry{FullPath: "/d", Attr: filer.Attr{Mode: 0755 | os.ModeDir}}); err != nil {
		t.Fatal(err)
	}
	if err := f.Store.InsertEntry(ctx, &filer.Entry{FullPath: "/d/x", Attr: filer.Attr{Mode: 0644}, Content: []byte("x")}); err != nil {
		t.Fatal(err)
	}

	// Meanwhile the source deleted /d/x and created /d/y.
	peer.mu.Lock()
	peer.entries = []*filer_pb.TraverseBfsMetadataResponse{
		{Directory: "/", Entry: &filer_pb.Entry{Name: "d", IsDirectory: true}},
		{Directory: "/d", Entry: &filer_pb.Entry{Name: "y", Content: []byte("y")}},
	}
	peer.events = []*filer_pb.SubscribeMetadataResponse{
		{Directory: "/d", TsNs: cut.UnixNano() + 1000, EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "x"}}},
	}
	peer.mu.Unlock()

	// The restart resumes the cut and completes the copy.
	f2, fresh := newBootstrapFiler(t, store)
	if !fresh {
		t.Fatal("store initialized although the bootstrap did not finish")
	}
	since, err := f2.BootstrapSince(time.Now())
	if err != nil || !since.Equal(cut) {
		t.Fatalf("cut %v %v", since, err)
	}
	if err := f2.MaybeBootstrapFromOnePeer(ctx, self, nodes, since); err != nil {
		t.Fatal(err)
	}
	if err := f2.FinishBootstrap(); err != nil {
		t.Fatal(err)
	}
	if _, err := f2.FindEntry(ctx, "/d/x"); err != nil {
		t.Fatalf("the copy alone does not remove /d/x: %v", err)
	}

	// The events from the cut delete it.
	f2.AggregateFromPeers(self, nodes, since)
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, err := f2.FindEntry(ctx, "/d/x")
		if err == filer_pb.ErrNotFound {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("/d/x still present: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	peer.mu.Lock()
	sinceNs := append([]int64{}, peer.sinceNs...)
	peer.mu.Unlock()
	if len(sinceNs) == 0 || sinceNs[0] != cut.UnixNano() {
		t.Fatalf("subscribed from %v, want the cut %d", sinceNs, cut.UnixNano())
	}
	if e, err := f2.FindEntry(ctx, "/d/y"); err != nil || string(e.Content) != "y" {
		t.Fatalf("/d/y %+v %v", e, err)
	}
}

// Filers that start on one fresh shared store before the first finished
// its bootstrap load the first one's signature (8.23 item H1): they treat
// each other as one store, neither copies the other's namespace into it,
// and the events of one are not replayed over what another wrote.
func TestSharedStoreFreshFilersShareSignature(t *testing.T) {
	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, freshA := newBootstrapFiler(t, store)
	b, freshB := newBootstrapFiler(t, store) // a still waits for the master
	if !freshA || !freshB {
		t.Fatalf("fresh %v %v: both bootstraps are unfinished", freshA, freshB)
	}
	if a.Signature != b.Signature {
		t.Fatalf("signatures %d and %d on one store", a.Signature, b.Signature)
	}
	sinceA, _ := a.BootstrapSince(time.Now())
	sinceB, _ := b.BootstrapSince(time.Now())
	if !sinceA.Equal(sinceB) {
		t.Fatalf("cuts %v and %v", sinceA, sinceB)
	}

	// The peer stands for a: same store signature.
	peer, peerAddr := startBootstrapPeer(t)
	nodes := []*master_pb.ClusterNodeUpdate{{Address: string(peerAddr), CreatedAtNs: 1, IsAdd: true}}
	self := pb.ServerAddress("127.0.0.1:8888")
	peer.mu.Lock()
	peer.signature = a.Signature
	peer.entries = []*filer_pb.TraverseBfsMetadataResponse{
		{Directory: "/", Entry: &filer_pb.Entry{Name: "d", IsDirectory: true}},
		{Directory: "/d", Entry: &filer_pb.Entry{Name: "old", Content: []byte("old")}},
	}
	peer.mu.Unlock()
	if err := b.MaybeBootstrapFromOnePeer(ctx, self, nodes, sinceB); err != nil {
		t.Fatal(err)
	}
	if n := peer.bfsCalls.Load(); n != 0 {
		t.Fatalf("copied the namespace of a filer on the same store (%d traversals)", n)
	}
	for _, f := range []*filer.Filer{a, b} {
		if err := f.FinishBootstrap(); err != nil {
			t.Fatal(err)
		}
	}
	if v, err := store.KvGet(ctx, []byte(filer.FilerStoreId)); err != nil || int32(util.BytesToUint32(v)) != a.Signature {
		t.Fatalf("stored signature %x %v, want %d", v, err, a.Signature)
	}

	// a stored v1 and logged it; b then wrote v2. Following a, b must not
	// replay v1 into the store.
	if err := b.Store.InsertEntry(ctx, &filer.Entry{FullPath: "/d/x", Attr: filer.Attr{Mode: 0644}, Chunks: []*filer_pb.FileChunk{{FileId: "7,v2", Size: 2}}}); err != nil {
		t.Fatal(err)
	}
	start := time.Now().Add(-time.Minute)
	peer.mu.Lock()
	peer.events = []*filer_pb.SubscribeMetadataResponse{
		{Directory: "/d", TsNs: start.UnixNano() + 1000, EventNotification: &filer_pb.EventNotification{NewEntry: &filer_pb.Entry{Name: "x", Chunks: []*filer_pb.FileChunk{{FileId: "3,v1", Size: 1}}, Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}}},
	}
	peer.mu.Unlock()
	if err := b.AdoptStoredSignature(); err != nil {
		t.Fatal(err)
	}
	b.AggregateFromPeers(self, nodes, start)
	deadline := time.Now().Add(5 * time.Second)
	for {
		peer.mu.Lock()
		subscribed := len(peer.sinceNs) > 0
		peer.mu.Unlock()
		if subscribed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("never subscribed to the peer")
		}
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	if e, err := b.FindEntry(ctx, "/d/x"); err != nil || len(e.Chunks) != 1 || e.Chunks[0].FileId != "7,v2" {
		t.Fatalf("/d/x after following a filer on the same store: %+v %v", e, err)
	}
}

// Two filers that both found the store without a signature and wrote their
// own end up with the stored one before they follow their peers.
func TestAdoptStoredSignature(t *testing.T) {
	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	a, _ := newBootstrapFiler(t, store)
	other := make([]byte, 4)
	util.Uint32toBytes(other, uint32(a.Signature+1))
	if err := store.KvPut(context.Background(), []byte(filer.FilerStoreId), other); err != nil {
		t.Fatal(err)
	}
	if err := a.AdoptStoredSignature(); err != nil {
		t.Fatal(err)
	}
	if want := int32(util.BytesToUint32(other)); a.Signature != want {
		t.Fatalf("signature %d, want the stored %d", a.Signature, want)
	}
}

// A store whose bootstrap an earlier version left unfinished (cut, no
// signature) stays fresh with its cut and gets a signature.
func TestSetStoreResumesCutWithoutSignature(t *testing.T) {
	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cut := time.Unix(0, time.Now().Add(-time.Hour).UnixNano())
	v := make([]byte, 8)
	util.Uint64toBytes(v, uint64(cut.UnixNano()))
	if err := store.KvPut(ctx, []byte(filer.FilerBootstrapSince), v); err != nil {
		t.Fatal(err)
	}
	f, fresh := newBootstrapFiler(t, store)
	if !fresh {
		t.Fatal("not fresh")
	}
	if since, err := f.BootstrapSince(time.Now()); err != nil || !since.Equal(cut) {
		t.Fatalf("cut %v %v, want %v", since, err, cut)
	}
	if id, err := store.KvGet(ctx, []byte(filer.FilerStoreId)); err != nil || int32(util.BytesToUint32(id)) != f.Signature {
		t.Fatalf("signature %x %v", id, err)
	}
}

// Fresh filers on one shared store are admitted at about the same time.
// The later one finds the earliest in the master's list before that one
// serves gRPC (it registers with the master first): it waits for it
// instead of failing, and then finds it on the same store (8.24 item N1).
func TestBootstrapWaitsForPeerToServe(t *testing.T) {
	interval := filer.BootstrapPeerRetryInterval
	filer.BootstrapPeerRetryInterval = 20 * time.Millisecond
	defer func() { filer.BootstrapPeerRetryInterval = interval }()

	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	a, _ := newBootstrapFiler(t, store)
	b, freshB := newBootstrapFiler(t, store)
	if !freshB {
		t.Fatal("b is not fresh while a's bootstrap is unfinished")
	}

	// The earliest filer, a, is registered but does not listen yet.
	reserved, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := reserved.Addr().(*net.TCPAddr).Port
	reserved.Close()
	peerAddr := pb.NewServerAddress("127.0.0.1", port-10000, port)
	var peer atomic.Pointer[bootstrapPeer]
	go func() {
		time.Sleep(300 * time.Millisecond)
		listener, err := net.Listen("tcp", reserved.Addr().String())
		if err != nil {
			t.Error(err)
			return
		}
		p := &bootstrapPeer{signature: a.Signature}
		server := grpc.NewServer()
		filer_pb.RegisterSeaweedFilerServer(server, p)
		t.Cleanup(server.Stop)
		peer.Store(p)
		go server.Serve(listener)
	}()

	self := pb.ServerAddress("127.0.0.1:8888")
	nodes := []*master_pb.ClusterNodeUpdate{
		{Address: string(peerAddr), CreatedAtNs: 1, IsAdd: true},
		{Address: string(self), CreatedAtNs: 2, IsAdd: true},
	}
	since, _ := b.BootstrapSince(time.Now())
	if err := b.MaybeBootstrapFromOnePeer(context.Background(), self, nodes, since); err != nil {
		t.Fatalf("bootstrap while the earliest filer was starting: %v", err)
	}
	if p := peer.Load(); p == nil || p.bfsCalls.Load() != 0 {
		t.Fatalf("returned before the peer served, or copied a filer on the same store")
	}

	// A peer that never serves fails the bootstrap after the limit.
	limit := filer.BootstrapRetryLimit
	filer.BootstrapRetryLimit = 100 * time.Millisecond
	defer func() { filer.BootstrapRetryLimit = limit }()
	gone, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gonePort := gone.Addr().(*net.TCPAddr).Port
	gone.Close()
	nodes[0].Address = string(pb.NewServerAddress("127.0.0.1", gonePort-10000, gonePort))
	err = b.MaybeBootstrapFromOnePeer(context.Background(), self, nodes, since)
	if err == nil || !strings.Contains(err.Error(), "does not answer") {
		t.Fatalf("bootstrap from a peer that never serves: %v", err)
	}

	// A refusal by the master stops the wait at once.
	filer.BootstrapRetryLimit = limit
	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(errors.New("master refused this filer: NODE_LIMIT_EXCEEDED filer 2/2"))
	err = b.MaybeBootstrapFromOnePeer(ctx, self, nodes, since)
	if err == nil || !strings.Contains(err.Error(), "NODE_LIMIT_EXCEEDED") {
		t.Fatalf("bootstrap after a refusal: %v", err)
	}
}

// Two filers found one store without a signature at the same moment and
// both wrote their own. The one whose signature was overwritten takes the
// stored one before it compares itself with its peer, so it does not copy
// the namespace of a filer on the same store (8.24 item N2).
func TestBootstrapAdoptsStoredSignatureFirst(t *testing.T) {
	store := &leveldb.LevelDBStore{}
	if err := store.Initialize(testStoreDir(t.TempDir()), ""); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	a, _ := newBootstrapFiler(t, store)
	winner := a.Signature + 1
	v := make([]byte, 4)
	util.Uint32toBytes(v, uint32(winner))
	if err := store.KvPut(ctx, []byte(filer.FilerStoreId), v); err != nil {
		t.Fatal(err)
	}

	peer, peerAddr := startBootstrapPeer(t)
	peer.mu.Lock()
	peer.signature = winner
	peer.entries = []*filer_pb.TraverseBfsMetadataResponse{
		{Directory: "/", Entry: &filer_pb.Entry{Name: "d", IsDirectory: true}},
	}
	peer.mu.Unlock()
	self := pb.ServerAddress("127.0.0.1:8888")
	nodes := []*master_pb.ClusterNodeUpdate{{Address: string(peerAddr), CreatedAtNs: 1, IsAdd: true}}
	since, _ := a.BootstrapSince(time.Now())
	if err := a.MaybeBootstrapFromOnePeer(ctx, self, nodes, since); err != nil {
		t.Fatal(err)
	}
	if n := peer.bfsCalls.Load(); n != 0 {
		t.Fatalf("copied the namespace of a filer on the same store (%d traversals)", n)
	}
	if a.Signature != winner {
		t.Fatalf("signature %d, want the stored %d", a.Signature, winner)
	}
}
