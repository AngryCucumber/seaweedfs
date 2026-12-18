package command

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type spySyncSink struct {
	updateCalls int
	deletedKeys []string
	failFirst   bool
}

func (s *spySyncSink) GetName() string                                                    { return "spy" }
func (s *spySyncSink) Initialize(util.Configuration, string) error                        { return nil }
func (s *spySyncSink) SetSourceFiler(*source.FilerSource)                                 {}
func (s *spySyncSink) IsIncremental() bool                                                { return false }
func (s *spySyncSink) GetSinkToDirectory() string                                         { return "/dst" }
func (s *spySyncSink) CreateEntry(string, *filer_pb.Entry, []int32) error                 { return nil }
func (s *spySyncSink) DeleteEntry(key string, _ bool, _ bool, _ []int32) error {
	s.deletedKeys = append(s.deletedKeys, key)
	return nil
}
func (s *spySyncSink) UpdateEntry(key string, _ *filer_pb.Entry, newParentPath string, _ *filer_pb.Entry, _ bool, _ []int32) (bool, error) {
	s.updateCalls++
	if s.failFirst && s.updateCalls == 1 {
		return true, fmt.Errorf("volume 403: %w", util_http.ErrLicenseDenied)
	}
	return true, nil
}

var _ sink.ReplicationSink = (*spySyncSink)(nil)

// TestCounterexample_Command_P1_2_FilerSyncRetryDeletesTargetFile
// Proves that genProcessFunction mutates message.NewParentPath in place on an
// update event, so retrying the same event after ErrLicenseDenied permanently
// deletes the target file and returns nil!
func TestCounterexample_Command_P1_2_FilerSyncRetryDeletesTargetFile(t *testing.T) {
	sp := &spySyncSink{failFirst: true}
	fn := genProcessFunction("/src", "/dst", nil, nil, sp, true, false)

	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/src/sub",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "f.bin"},
			NewEntry:      &filer_pb.Entry{Name: "f.bin"},
			NewParentPath: "/src/sub",
		},
	}

	// Attempt 1: denied by license.
	if err := fn(resp); err == nil {
		t.Fatal("precondition: first attempt must return ErrLicenseDenied")
	}
	// Attempt 2: MetadataProcessor retries with the SAME resp pointer.
	_ = fn(resp)

	if len(sp.deletedKeys) > 0 {
		t.Fatalf("COUNTEREXAMPLE [DataPath P1-2]: retrying update event after ErrLicenseDenied DELETED target keys %v!", sp.deletedKeys)
	}
}

type stubRemoteGatewayFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (s *stubRemoteGatewayFiler) UpdateEntry(context.Context, *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	return &filer_pb.UpdateEntryResponse{}, nil
}

type memRemoteStorageClient struct {
	mu      sync.Mutex
	objects map[string][]byte
	ops     []string
}

func (c *memRemoteStorageClient) key(loc *remote_pb.RemoteStorageLocation) string {
	return loc.Name + "/" + loc.Bucket + loc.Path
}
func (c *memRemoteStorageClient) Traverse(*remote_pb.RemoteStorageLocation, remote_storage.VisitFunc) error {
	return nil
}
func (c *memRemoteStorageClient) ReadFile(*remote_pb.RemoteStorageLocation, int64, int64) ([]byte, error) {
	return nil, nil
}
func (c *memRemoteStorageClient) WriteDirectory(*remote_pb.RemoteStorageLocation, *filer_pb.Entry) error {
	return nil
}
func (c *memRemoteStorageClient) RemoveDirectory(*remote_pb.RemoteStorageLocation) error {
	return nil
}
func (c *memRemoteStorageClient) WriteFile(loc *remote_pb.RemoteStorageLocation, entry *filer_pb.Entry, r io.Reader) (*filer_pb.RemoteEntry, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	k := c.key(loc)
	c.objects[k] = data
	c.ops = append(c.ops, "WRITE:"+k)
	return &filer_pb.RemoteEntry{StorageName: loc.Name, RemoteSize: int64(len(data)), RemoteMtime: entry.Attributes.Mtime}, nil
}
func (c *memRemoteStorageClient) UpdateFileMetadata(*remote_pb.RemoteStorageLocation, *filer_pb.Entry, *filer_pb.Entry) error {
	return nil
}
func (c *memRemoteStorageClient) DeleteFile(loc *remote_pb.RemoteStorageLocation) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := c.key(loc)
	delete(c.objects, k)
	c.ops = append(c.ops, "DELETE:"+k)
	return nil
}
func (c *memRemoteStorageClient) ListBuckets() ([]*remote_storage.Bucket, error) { return nil, nil }
func (c *memRemoteStorageClient) CreateBucket(string) error                       { return nil }
func (c *memRemoteStorageClient) DeleteBucket(string) error                       { return nil }

type memRemoteStorageMaker struct {
	client *memRemoteStorageClient
}

func (m *memRemoteStorageMaker) HasBucket() bool { return true }
func (m *memRemoteStorageMaker) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return m.client, nil
}

// TestRegression_P0_RemoteGatewayRenameSameDestPreservesObject covers P0-REG-4:
// When two filer buckets map to the same remote (Name, Bucket, Path) prefix and an
// entry is renamed across them so oldDest == newDest, makeBucketedEventProcessor
// must NOT delete the remote object after writing (or skipping already-synced) newDest.
// Renames to a genuinely different remote destination must still delete oldDest.
func TestRegression_P0_RemoteGatewayRenameSameDestPreservesObject(t *testing.T) {
	const makerType = "mem-test-p0-reg4"
	memClient := &memRemoteStorageClient{objects: make(map[string][]byte)}
	remote_storage.RemoteStorageClientMakers[makerType] = &memRemoteStorageMaker{client: memClient}
	t.Cleanup(func() {
		delete(remote_storage.RemoteStorageClientMakers, makerType)
	})

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubRemoteGatewayFiler{})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	addr := string(pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port))
	empty := ""
	falseVal := false
	opt := &RemoteGatewayOptions{
		filerAddress:             &addr,
		grpcDialOption:           grpc.WithTransportCredentials(insecure.NewCredentials()),
		createBucketAt:           &empty,
		createBucketRandomSuffix: &falseVal,
		include:                  &empty,
		exclude:                  &empty,
		bucketsDir:               "/buckets",
		mappings: &remote_pb.RemoteStorageMapping{
			Mappings: map[string]*remote_pb.RemoteStorageLocation{
				"/buckets/bkt1": {Name: "rs1", Bucket: "shared-bkt", Path: "/prefix"},
				"/buckets/bkt2": {Name: "rs1", Bucket: "shared-bkt", Path: "/prefix"},
			},
		},
		remoteConfs: map[string]*remote_pb.RemoteConf{
			"rs1": {Name: "rs1", Type: makerType},
		},
	}

	fn, err := opt.makeBucketedEventProcessor(&source.FilerSource{})
	if err != nil {
		t.Fatal(err)
	}

	const sharedKey = "rs1/shared-bkt/prefix/doc.txt"

	// Case 1: Rename with identical oldDest == newDest where shouldSendToRemote == true.
	if err := fn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/bkt1",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "doc.txt", Content: []byte("important-data"), Attributes: &filer_pb.FuseAttributes{Mtime: 100}},
			NewEntry:      &filer_pb.Entry{Name: "doc.txt", Content: []byte("important-data"), Attributes: &filer_pb.FuseAttributes{Mtime: 100}},
			NewParentPath: "/buckets/bkt2",
		},
	}); err != nil {
		t.Fatalf("same-dest rename (write path): %v", err)
	}
	if got, ok := memClient.objects[sharedKey]; !ok || string(got) != "important-data" {
		t.Fatalf("P0-REG-4 regression: same-dest rename deleted just-written object! exists=%v data=%q ops=%v", ok, got, memClient.ops)
	}

	// Case 2: Rename with identical oldDest == newDest where shouldSendToRemote == false (already synced).
	if err := fn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/bkt2",
		EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "doc.txt", Content: []byte("important-data"), Attributes: &filer_pb.FuseAttributes{Mtime: 100}},
			NewEntry: &filer_pb.Entry{
				Name:        "doc.txt",
				Content:     []byte("important-data"),
				Attributes:  &filer_pb.FuseAttributes{Mtime: 100},
				RemoteEntry: &filer_pb.RemoteEntry{StorageName: "rs1", RemoteMtime: 100},
			},
			NewParentPath: "/buckets/bkt1",
		},
	}); err != nil {
		t.Fatalf("same-dest rename (already-synced path): %v", err)
	}
	if got, ok := memClient.objects[sharedKey]; !ok || string(got) != "important-data" {
		t.Fatalf("P0-REG-4 regression: same-dest rename (already synced) deleted remote object! exists=%v data=%q ops=%v", ok, got, memClient.ops)
	}

	// Case 3: Rename to a genuinely different remote key must write new and delete old.
	if err := fn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/bkt1",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "doc.txt", Content: []byte("important-data"), Attributes: &filer_pb.FuseAttributes{Mtime: 200}},
			NewEntry:      &filer_pb.Entry{Name: "moved.txt", Content: []byte("important-data"), Attributes: &filer_pb.FuseAttributes{Mtime: 200}},
			NewParentPath: "/buckets/bkt2",
		},
	}); err != nil {
		t.Fatalf("different-dest rename: %v", err)
	}
	if _, existsOld := memClient.objects[sharedKey]; existsOld {
		t.Fatalf("different-dest rename should have deleted old key %s; ops=%v", sharedKey, memClient.ops)
	}
	const movedKey = "rs1/shared-bkt/prefix/moved.txt"
	if got, ok := memClient.objects[movedKey]; !ok || string(got) != "important-data" {
		t.Fatalf("different-dest rename did not write %s: exists=%v data=%q", movedKey, ok, got)
	}
}

// TestRegression_P1_MetadataProcessorSameTsAndCloseNeverAdvancePastDenied covers P1-REM-15:
// 1. Two concurrent events with identical TsNs (one ErrLicenseDenied, one succeeding)
//    must not collide in activeJobs or advance processedTsWatermark past the denied event.
// 2. Calling Close() while a newer job completes must never advance processedTsWatermark
//    past an aborted earlier ErrLicenseDenied job.
func TestRegression_P1_MetadataProcessorSameTsAndCloseNeverAdvancePastDenied(t *testing.T) {
	origInterval := licenseDeniedRetryInterval
	licenseDeniedRetryInterval = 10 * time.Millisecond
	defer func() { licenseDeniedRetryInterval = origInterval }()

	// Part 1: Same-TsNs collision.
	var allowA atomic.Bool
	bDone := make(chan struct{})
	cDone := make(chan struct{})
	aDone := make(chan struct{})
	var aOnce, bOnce, cOnce sync.Once

	proc := NewMetadataProcessor(func(resp *filer_pb.SubscribeMetadataResponse) error {
		name := resp.EventNotification.NewEntry.Name
		switch name {
		case "a":
			if !allowA.Load() {
				return fmt.Errorf("denied: %w", util_http.ErrLicenseDenied)
			}
			aOnce.Do(func() { close(aDone) })
			return nil
		case "b":
			bOnce.Do(func() { close(bDone) })
			return nil
		case "c":
			cOnce.Do(func() { close(cDone) })
			return nil
		}
		return nil
	}, 8, 500)
	defer proc.Close()

	mkEv := func(name string, ts int64) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{
			Directory: "/d",
			TsNs:      ts,
			EventNotification: &filer_pb.EventNotification{
				NewParentPath: "/d",
				NewEntry:      &filer_pb.Entry{Name: name},
			},
		}
	}

	proc.AddSyncJob(mkEv("a", 1000))
	proc.AddSyncJob(mkEv("b", 1000)) // same TsNs as "a"!
	proc.AddSyncJob(mkEv("c", 1001))
	<-bDone
	<-cDone
	time.Sleep(25 * time.Millisecond)

	if wm := proc.processedTsWatermark.Load(); wm >= 1000 {
		t.Fatalf("P1-REM-15 regression (same-TsNs): watermark advanced to %d while event 'a' (TsNs=1000) is still denied", wm)
	}
	allowA.Store(true)
	<-aDone

	// Part 2: Close() race with newer job completing.
	releaseLater := make(chan struct{})
	laterStarted := make(chan struct{})
	deniedStarted := make(chan struct{})
	var dOnce, lOnce sync.Once

	proc2 := NewMetadataProcessor(func(resp *filer_pb.SubscribeMetadataResponse) error {
		if resp.EventNotification.NewEntry.Name == "denied" {
			dOnce.Do(func() { close(deniedStarted) })
			return fmt.Errorf("denied: %w", util_http.ErrLicenseDenied)
		}
		lOnce.Do(func() { close(laterStarted) })
		<-releaseLater
		return nil
	}, 8, 500)

	proc2.AddSyncJob(mkEv("denied", 1000))
	proc2.AddSyncJob(mkEv("later", 2000))
	<-deniedStarted
	<-laterStarted

	proc2.Close()
	// Give denied job a moment to exit its retry loop and record abortedMinTs=1000,
	// then let "later" return nil.
	time.Sleep(15 * time.Millisecond)
	close(releaseLater)
	time.Sleep(25 * time.Millisecond)

	if wm := proc2.processedTsWatermark.Load(); wm >= 1000 {
		t.Fatalf("P1-REM-15 regression (Close race): watermark advanced to %d past aborted denied event (TsNs=1000)", wm)
	}
}

// TestComboRegression_CommandPendingWatermarkSymlinkAndCanonicalPath covers:
//   - P1 #11: Job blocked in AddSyncJob (concurrency or path conflict) holds back watermark
//   - P2 #7: resolveFilerCatTarget preserves symlinks to regular files & /dev/null
//   - P3 #11a: Remote gateway same-dest check canonicalizes "//" and "/." in Path
func TestComboRegression_CommandPendingWatermarkSymlinkAndCanonicalPath(t *testing.T) {
	origInterval := licenseDeniedRetryInterval
	licenseDeniedRetryInterval = 10 * time.Millisecond
	defer func() { licenseDeniedRetryInterval = origInterval }()

	// P1 #11: concurrency=1, active job A (TsNs=1000) holds slot while job B (TsNs=1000, denied!)
	// is blocked waiting in AddSyncJob. When A completes, watermark MUST NOT advance to 1000!
	aStarted := make(chan struct{})
	releaseA := make(chan struct{})
	bTried := make(chan struct{})
	var bOnce sync.Once
	var allowB atomic.Bool
	bDone := make(chan struct{})
	var bDoneOnce sync.Once

	proc := NewMetadataProcessor(func(resp *filer_pb.SubscribeMetadataResponse) error {
		switch resp.EventNotification.NewEntry.Name {
		case "a":
			close(aStarted)
			<-releaseA
			return nil
		case "b":
			bOnce.Do(func() { close(bTried) })
			if !allowB.Load() {
				return fmt.Errorf("denied: %w", util_http.ErrLicenseDenied)
			}
			bDoneOnce.Do(func() { close(bDone) })
			return nil
		}
		return nil
	}, 1, 500)
	defer proc.Close()

	mkEv := func(name string, ts int64) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{
			Directory: "/d", TsNs: ts,
			EventNotification: &filer_pb.EventNotification{NewParentPath: "/d", NewEntry: &filer_pb.Entry{Name: name}},
		}
	}

	proc.AddSyncJob(mkEv("a", 1000))
	<-aStarted

	bQueued := make(chan struct{})
	go func() {
		proc.AddSyncJob(mkEv("b", 1000))
		close(bQueued)
	}()
	// Wait until job B is registered in pendingJobs before releasing A.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		proc.activeJobsLock.Lock()
		nPend := len(proc.pendingJobs)
		proc.activeJobsLock.Unlock()
		if nPend == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(releaseA)
	<-bQueued
	<-bTried
	time.Sleep(25 * time.Millisecond)

	if wm := proc.processedTsWatermark.Load(); wm >= 1000 {
		t.Fatalf("P1 #11 regression: watermark advanced to %d while pending denied job 'b' (TsNs=1000) had not completed", wm)
	}
	allowB.Store(true)
	<-bDone

	// P2 #7: resolveFilerCatTarget preserves symlinks to regular files & /dev/null.
	dir := t.TempDir()
	realFile := filepath.Join(dir, "real.bin")
	if err := os.WriteFile(realFile, []byte("old"), 0644); err != nil {
		t.Fatal(err)
	}
	symToFile := filepath.Join(dir, "link-file")
	if err := os.Symlink(realFile, symToFile); err != nil {
		t.Fatal(err)
	}
	gotTarget, useTemp, resolveErr := resolveFilerCatTarget(symToFile)
	evalReal, _ := filepath.EvalSymlinks(realFile)
	if resolveErr != nil || !useTemp || gotTarget != evalReal {
		t.Fatalf("P2 #7 regression: resolveFilerCatTarget(symlink->file) = (%q, %v, %v), want (%q, true, nil)", gotTarget, useTemp, resolveErr, evalReal)
	}
	symToNull := filepath.Join(dir, "link-null")
	if err := os.Symlink(os.DevNull, symToNull); err != nil {
		t.Fatal(err)
	}
	if _, useTempNull, nullErr := resolveFilerCatTarget(symToNull); nullErr != nil || useTempNull {
		t.Fatalf("P2 #7 regression: resolveFilerCatTarget(symlink->/dev/null) = (useTemp=%v, err=%v), want (false, nil)", useTempNull, nullErr)
	}

	// Option 2A / A7: symlink loop, dangling symlink, trailing slash, missing parent/.. and empty path are rejected cleanly without clobbering links.
	loopA := filepath.Join(dir, "cat-loopA")
	loopB := filepath.Join(dir, "cat-loopB")
	_ = os.Symlink(loopB, loopA)
	_ = os.Symlink(loopA, loopB)
	if _, _, lerr := resolveFilerCatTarget(loopA); lerr == nil {
		t.Fatal("A7 regression: resolveFilerCatTarget accepted symlink loop")
	}
	dangling := filepath.Join(dir, "cat-dangling")
	_ = os.Symlink(filepath.Join(dir, "missing.bin"), dangling)
	if _, _, derr := resolveFilerCatTarget(dangling); derr == nil {
		t.Fatal("A7 regression: resolveFilerCatTarget accepted dangling symlink")
	}
	if _, useTempTrailing, terr := resolveFilerCatTarget(dangling + "/"); terr != nil || useTempTrailing {
		t.Fatalf("A7 regression: trailing slash on symlink returned (useTemp=%v, err=%v), want (false, nil)", useTempTrailing, terr)
	}
	if _, _, nerr := resolveFilerCatTarget(dir + "/no-such-dir/../escape.bin"); nerr == nil {
		t.Fatal("A7 regression: missing-dir/../escape.bin was not rejected")
	}
	if _, _, eerr := resolveFilerCatTarget(""); eerr == nil {
		t.Fatal("A7 regression: empty target path was not rejected")
	}
	subReal := filepath.Join(dir, "real-sub")
	_ = os.MkdirAll(subReal, 0755)
	linkDir := filepath.Join(dir, "link-sub")
	_ = os.Symlink(subReal, linkDir)
	viaSymDotDot := linkDir + "/../escape-real.bin"
	gotDotDot, ddTemp, ddErr := resolveFilerCatTarget(viaSymDotDot)
	if ddErr != nil || !ddTemp || gotDotDot != viaSymDotDot {
		t.Fatalf("A7 regression: symlink-dir/../newfile returned (%q, %v, %v), want (%q, true, nil)", gotDotDot, ddTemp, ddErr, viaSymDotDot)
	}
	if gotDir := util.OutputTempDir(gotDotDot); gotDir != linkDir+"/.." {
		t.Fatalf("A7 regression: OutputTempDir(%q) = %q, want %q", gotDotDot, gotDir, linkDir+"/..")
	}

	// P3 #11a: Remote gateway non-canonical mount paths ("/prefix//" vs "/prefix/.") recognized as same destination.
	const storeType = "mem-combo-canon-test"
	memClient := &memRemoteStorageClient{objects: map[string][]byte{}}
	remote_storage.RemoteStorageClientMakers[storeType] = &memRemoteStorageMaker{client: memClient}
	defer delete(remote_storage.RemoteStorageClientMakers, storeType)

	const canonicalKey = "rs2/shared-bkt/prefix/doc.txt"
	memClient.objects[canonicalKey] = []byte("keep-me")
	empty := ""
	falseVal := false
	opt := &RemoteGatewayOptions{
		createBucketAt:           &empty,
		createBucketRandomSuffix: &falseVal,
		include:                  &empty,
		exclude:                  &empty,
		bucketsDir:               "/buckets",
		mappings: &remote_pb.RemoteStorageMapping{
			Mappings: map[string]*remote_pb.RemoteStorageLocation{
				"/buckets/b1": {Name: "rs2", Bucket: "shared-bkt", Path: "/prefix//"},
				"/buckets/b2": {Name: "rs2", Bucket: "shared-bkt", Path: "/prefix/."},
			},
		},
		remoteConfs: map[string]*remote_pb.RemoteConf{
			"rs2": {Name: "rs2", Type: storeType},
		},
	}
	fn, err := opt.makeBucketedEventProcessor(&source.FilerSource{})
	if err != nil {
		t.Fatal(err)
	}
	if err := fn(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b1",
		EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "doc.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 100}},
			NewEntry: &filer_pb.Entry{
				Name:        "doc.txt",
				Attributes:  &filer_pb.FuseAttributes{Mtime: 100},
				RemoteEntry: &filer_pb.RemoteEntry{StorageName: "rs2", RemoteMtime: 100},
			},
			NewParentPath: "/buckets/b2",
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := memClient.objects[canonicalKey]; !ok {
		t.Fatalf("P3 #11a regression: non-canonical same-dest rename deleted object %s; ops=%v", canonicalKey, memClient.ops)
	}

	// Root-fix P2 #35: shouldSendToRemote==true (Mtime 200 > RemoteMtime 100) with leading-slash mismatch
	// ("prefix//" vs "/prefix/.") must STILL recognize same destination and NOT delete the object!
	lis2, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv2 := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv2, &stubRemoteGatewayFiler{})
	go gSrv2.Serve(lis2)
	defer gSrv2.Stop()
	addr2 := string(pb.NewServerAddress("127.0.0.1", 0, lis2.Addr().(*net.TCPAddr).Port))
	opt2 := &RemoteGatewayOptions{
		filerAddress:             &addr2,
		grpcDialOption:           grpc.WithTransportCredentials(insecure.NewCredentials()),
		createBucketAt:           &empty,
		createBucketRandomSuffix: &falseVal,
		include:                  &empty,
		exclude:                  &empty,
		bucketsDir:               "/buckets",
		mappings: &remote_pb.RemoteStorageMapping{
			Mappings: map[string]*remote_pb.RemoteStorageLocation{
				"/buckets/b1": {Name: "rs2", Bucket: "shared-bkt", Path: "prefix//"},
				"/buckets/b2": {Name: "rs2", Bucket: "shared-bkt", Path: "/prefix/."},
			},
		},
		remoteConfs: map[string]*remote_pb.RemoteConf{
			"rs2": {Name: "rs2", Type: storeType},
		},
	}
	fn2, err := opt2.makeBucketedEventProcessor(&source.FilerSource{})
	if err != nil {
		t.Fatal(err)
	}
	if err := fn2(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b1",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "doc.txt", Content: []byte("updated-data"), Attributes: &filer_pb.FuseAttributes{Mtime: 200}},
			NewEntry:      &filer_pb.Entry{Name: "doc.txt", Content: []byte("updated-data"), Attributes: &filer_pb.FuseAttributes{Mtime: 200}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "rs2", RemoteMtime: 100}},
			NewParentPath: "/buckets/b2",
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, ok := memClient.objects[canonicalKey]; !ok {
		t.Fatalf("P2 #35 regression: leading-slash mismatch (\"prefix//\" vs \"/prefix/.\") with shouldSendToRemote=true deleted %s; ops=%v", canonicalKey, memClient.ops)
	}

	// Root-fix P1 #25: NewMetadataProcessor with concurrency <= 0 must clamp to >= 1 and never deadlock.
	for _, badConc := range []int{0, -3} {
		done := make(chan struct{})
		procZero := NewMetadataProcessor(func(*filer_pb.SubscribeMetadataResponse) error {
			close(done)
			return nil
		}, badConc, 0)
		procZero.AddSyncJob(&filer_pb.SubscribeMetadataResponse{
			Directory: "/d",
			TsNs:      100,
			EventNotification: &filer_pb.EventNotification{
				NewParentPath: "/d",
				NewEntry:      &filer_pb.Entry{Name: "x"},
			},
		})
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			procZero.Close()
			t.Fatalf("P1 #25 regression: NewMetadataProcessor(concurrency=%d) deadlocked", badConc)
		}
		procZero.Close()
	}
}
