package filer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3bucket"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

const (
	LogFlushInterval = time.Minute
	PaginationSize   = 1024
	FilerStoreId     = "filer.store.id"
)

var (
	OS_UID = uint32(os.Getuid())
	OS_GID = uint32(os.Getgid())
)

type Filer struct {
	UniqueFilerId       int32
	UniqueFilerEpoch    int32
	Store               VirtualFilerStore
	MasterClient        *wdclient.MasterClient
	fileIdDeletionQueue *util.UnboundedQueue
	GrpcDialOption      grpc.DialOption
	DirBucketsPath      string
	Cipher              bool
	LocalMetaLogBuffer  *log_buffer.LogBuffer
	metaLogCollection   string
	metaLogReplication  string
	MetaAggregator      *MetaAggregator
	Signature           int32
	FilerConf           *FilerConf
	RemoteStorage       *FilerRemoteStorage
	Dlm                 *lock_manager.DistributedLockManager
	MaxFilenameLength   uint32
}

func NewFiler(masters pb.ServerDiscovery, grpcDialOption grpc.DialOption, filerHost pb.ServerAddress, filerGroup string, collection string, replication string, dataCenter string, maxFilenameLength uint32, notifyFn func()) *Filer {
	f := &Filer{
		MasterClient:        wdclient.NewMasterClient(grpcDialOption, filerGroup, cluster.FilerType, filerHost, dataCenter, "", masters),
		fileIdDeletionQueue: util.NewUnboundedQueue(),
		GrpcDialOption:      grpcDialOption,
		FilerConf:           NewFilerConf(),
		RemoteStorage:       NewFilerRemoteStorage(),
		UniqueFilerId:       util.RandomInt32(),
		Dlm:                 lock_manager.NewDistributedLockManager(filerHost),
		MaxFilenameLength:   maxFilenameLength,
	}
	if f.UniqueFilerId < 0 {
		f.UniqueFilerId = -f.UniqueFilerId
	}

	f.LocalMetaLogBuffer = log_buffer.NewLogBuffer("local", LogFlushInterval, f.logFlushFunc, nil, notifyFn)
	f.metaLogCollection = collection
	f.metaLogReplication = replication

	go f.loopProcessingDeletion()

	return f
}

// MaybeBootstrapFromOnePeer copies the namespace of the earliest peer into
// a fresh store (plan 1.5, 8.22 item 9). The peer may hide inline content
// until this filer holds the internal read token; such entries are never
// stored and the copy is retried every BootstrapRetryInterval, for at most
// BootstrapRetryLimit, or until ctx is cancelled (the master refused this
// filer: context.Cause). since is the bootstrap cut (BootstrapSince): the
// copy gives the namespace as of now, the metadata events from since give
// every change after the cut, so a copy interrupted and resumed later, or
// repeated after a restart, still ends complete once the events are
// replayed. The peer must still hold its persisted log from since on.
//
// A peer with this filer's store signature shares the store: there is
// nothing to copy, and copying its namespace would write an older snapshot
// over what other filers write meanwhile (8.23 item H1).
//
// A peer that does not serve gRPC yet is asked again every
// BootstrapPeerRetryInterval within the same limit (8.24 item N1).
func (f *Filer) MaybeBootstrapFromOnePeer(ctx context.Context, self pb.ServerAddress, existingNodes []*master_pb.ClusterNodeUpdate, since time.Time) (err error) {
	if len(existingNodes) == 0 {
		return
	}
	sort.Slice(existingNodes, func(i, j int) bool {
		return existingNodes[i].CreatedAtNs < existingNodes[j].CreatedAtNs
	})
	earliestNode := existingNodes[0]
	if earliestNode.Address == string(self) {
		return
	}

	glog.V(0).Infof("bootstrap from %v clientId:%d, cut at %v", earliestNode.Address, f.UniqueFilerId, since)

	deadline := time.Now().Add(BootstrapRetryLimit)
	waitingForPeer := false
	for {
		// Another filer on this store may have written its own signature
		// at the same moment as this one (SetStore): the stored one is
		// taken before the comparison with the peer, or a filer on the
		// same store would be copied (8.24 item N2).
		if err := f.AdoptStoredSignature(); err != nil {
			return err
		}
		shared, notServing := false, false
		err = pb.WithFilerClient(false, f.UniqueFilerId, pb.ServerAddress(earliestNode.Address), f.GrpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			conf, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
			if err != nil {
				notServing = status.Code(err) == codes.Unavailable
				return fmt.Errorf("read the peer's store signature: %v", err)
			}
			if conf.Signature == f.Signature {
				shared = true
				return nil
			}
			if err := checkBootstrapLogCoverage(ctx, client, since); err != nil {
				return err
			}
			return filer_pb.StreamBfsWithContext(WithInternalReadToken(ctx), client, "/", since.UnixNano(), func(parentPath util.FullPath, entry *filer_pb.Entry) error {
				if entry.ContentHidden {
					return fmt.Errorf("%s: %w", parentPath.Child(entry.Name), filer_pb.ErrContentHidden)
				}
				return f.Store.InsertEntry(ctx, FromPbEntry(string(parentPath), entry))
			})
		})
		if ctx.Err() != nil {
			return fmt.Errorf("bootstrap from %v stopped: %w", earliestNode.Address, context.Cause(ctx))
		}
		if shared {
			glog.V(0).Infof("bootstrap: %v shares this filer's store (%s %d), nothing to copy", earliestNode.Address, FilerStoreId, f.Signature)
			return nil
		}
		wait := BootstrapRetryInterval
		switch {
		case notServing:
			// A filer registers with the master before it serves gRPC, so
			// filers admitted at about the same time (a first deployment
			// on one shared store, once the license is imported) find the
			// earliest one in the master's list while it is still
			// starting. It is asked again instead of failing the start
			// (8.24 item N1).
			if time.Now().After(deadline) {
				return fmt.Errorf("bootstrap from %v: %v; the peer does not answer after %v", earliestNode.Address, err, BootstrapRetryLimit)
			}
			if !waitingForPeer {
				glog.Warningf("bootstrap from %v: %v; waiting for the peer to serve", earliestNode.Address, err)
				waitingForPeer = true
			}
			wait = BootstrapPeerRetryInterval
		case !errors.Is(err, filer_pb.ErrContentHidden):
			return err
		case time.Now().After(deadline):
			return fmt.Errorf("bootstrap from %v: %v; the peer still hides content after %v (no internal read token from the master; is this filer admitted?)", earliestNode.Address, err, BootstrapRetryLimit)
		default:
			glog.Warningf("bootstrap from %v: %v; retrying", earliestNode.Address, err)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("bootstrap from %v stopped: %w", earliestNode.Address, context.Cause(ctx))
		case <-time.After(wait):
		}
	}
}

var (
	// BootstrapRetryInterval is how long a bootstrap waits before retrying
	// when the peer hid inline content; BootstrapRetryLimit bounds the
	// retries, and the wait for a peer that does not serve yet.
	BootstrapRetryInterval = 5 * time.Second
	BootstrapRetryLimit    = 5 * time.Minute
	// BootstrapPeerRetryInterval is how long a bootstrap waits before it
	// asks a peer again that does not serve yet.
	BootstrapPeerRetryInterval = time.Second
)

// FilerBootstrapSince is the store key holding the bootstrap cut of a store
// whose bootstrap has not completed (unix nanoseconds). While it is there
// the store is fresh (SetStore).
const FilerBootstrapSince = "filer.bootstrap.since"

// BootstrapSince returns the bootstrap cut of this store: the one SetStore
// or an earlier, unfinished bootstrap persisted, or startFrom, persisted
// now. The metadata subscriptions start from it (AggregateFromPeers) so
// that nothing between the first attempt and the completed copy is missed.
func (f *Filer) BootstrapSince(startFrom time.Time) (time.Time, error) {
	ctx := context.Background()
	value, err := f.Store.KvGet(ctx, []byte(FilerBootstrapSince))
	switch {
	case err == nil && len(value) == 8:
		return time.Unix(0, int64(util.BytesToUint64(value))), nil
	case err == nil && len(value) != 0:
		return time.Time{}, fmt.Errorf("read %s: unexpected value %x", FilerBootstrapSince, value)
	case err != nil && err != ErrKvNotFound:
		return time.Time{}, fmt.Errorf("read %s: %v", FilerBootstrapSince, err)
	}
	value = make([]byte, 8)
	util.Uint64toBytes(value, uint64(startFrom.UnixNano()))
	if err := f.Store.KvPut(ctx, []byte(FilerBootstrapSince), value); err != nil {
		return time.Time{}, fmt.Errorf("write %s: %v", FilerBootstrapSince, err)
	}
	return startFrom, nil
}

// FinishBootstrap marks the store initialized by dropping the bootstrap
// cut. Until then a restart finds the store fresh and bootstraps again from
// the same cut.
func (f *Filer) FinishBootstrap() error {
	ctx := context.Background()
	if err := f.Store.KvDelete(ctx, []byte(FilerBootstrapSince)); err != nil && err != ErrKvNotFound {
		return fmt.Errorf("delete %s: %v", FilerBootstrapSince, err)
	}
	return nil
}

// checkBootstrapLogCoverage refuses a bootstrap whose cut the peer's
// persisted metadata log no longer reaches back to: the events from the cut
// would silently start later and deletions made meanwhile would stay in
// this store. The log is kept in UTC day directories (YYYY-MM-DD/HH-MM); a
// peer without any has nothing to replay. The lookback tolerance matches
// LogFlushInterval so a fresh filer starting just after UTC midnight (whose
// cut = now - LogFlushInterval falls on the previous UTC day) still bootstraps
// cleanly against a peer whose earliest log is today's UTC day.
func checkBootstrapLogCoverage(ctx context.Context, client filer_pb.SeaweedFilerClient, since time.Time) error {
	const pageSize = uint32(1000)
	listNames := func(dir string, dirsOnly bool) ([]string, error) {
		var names []string
		startFrom := ""
		for {
			stream, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{
				Directory:          dir,
				StartFromFileName:  startFrom,
				InclusiveStartFrom: false,
				Limit:              pageSize,
			})
			if err != nil {
				return nil, err
			}
			var pageCount uint32
			var lastName string
			for {
				resp, err := stream.Recv()
				if err == io.EOF {
					break
				}
				if err != nil {
					return nil, err
				}
				if resp.Entry == nil {
					continue
				}
				pageCount++
				lastName = resp.Entry.Name
				if !dirsOnly || resp.Entry.IsDirectory {
					names = append(names, resp.Entry.Name)
				}
			}
			if pageCount < pageSize || lastName == "" || lastName == startFrom {
				return names, nil
			}
			startFrom = lastName
		}
	}

	dayNames, err := listNames(SystemLogDir, true)
	if err != nil && status.Code(err) != codes.NotFound && !strings.Contains(err.Error(), filer_pb.ErrNotFound.Error()) {
		return fmt.Errorf("list the peer's metadata log %s: %v", SystemLogDir, err)
	}
	type logDay struct {
		name string
		ts   time.Time
	}
	var days []logDay
	for _, name := range dayNames {
		t, parseErr := time.Parse("2006-01-02", name)
		if parseErr != nil {
			continue
		}
		days = append(days, logDay{name: name, ts: t})
	}
	if len(days) == 0 {
		return nil
	}
	sort.Slice(days, func(i, j int) bool { return days[i].name < days[j].name })
	effectiveCut := since.UTC().Add(LogFlushInterval)
	for _, d := range days {
		if effectiveCut.Before(d.ts) {
			return fmt.Errorf("the peer's metadata log starts on %s, after the bootstrap cut %v of an earlier attempt; changes since then cannot be replayed: empty this filer's store and start again", d.name, since.UTC().Format(time.RFC3339))
		}
		fileNames, err := listNames(SystemLogDir+"/"+d.name, false)
		if err != nil {
			if status.Code(err) == codes.NotFound || strings.Contains(err.Error(), filer_pb.ErrNotFound.Error()) {
				// A day directory removed concurrently by log rotation must
				// not short-circuit coverage verification for later days.
				continue
			}
			return fmt.Errorf("list the peer's metadata log %s/%s: %v", SystemLogDir, d.name, err)
		}
		var earliestFile string
		var earliestFileTime time.Time
		for _, name := range fileNames {
			// Real metadata log files are named "HH-MM.%08x" (filer_notify.go:97),
			// matching filer_notify_read.go:204 which strips the suffix via FileNameBase.
			hourMinute := util.FileNameBase(name)
			t, parseErr := time.Parse("2006-01-02/15-04", d.name+"/"+hourMinute)
			if parseErr != nil {
				continue
			}
			if earliestFile == "" || hourMinute < earliestFile {
				earliestFile = hourMinute
				earliestFileTime = t
			}
		}
		if earliestFile == "" {
			// Pruned day directories may remain empty after log rotation;
			// continue to the next day directory to find the earliest actual log.
			continue
		}
		if effectiveCut.Before(earliestFileTime) {
			return fmt.Errorf("the peer's metadata log starts at %s/%s, after the bootstrap cut %v of an earlier attempt; changes since then cannot be replayed: empty this filer's store and start again", d.name, earliestFile, since.UTC().Format(time.RFC3339))
		}
		return nil
	}
	return nil
}

func (f *Filer) AggregateFromPeers(self pb.ServerAddress, existingNodes []*master_pb.ClusterNodeUpdate, startFrom time.Time) {

	var snapshot []pb.ServerAddress
	for _, node := range existingNodes {
		address := pb.ServerAddress(node.Address)
		snapshot = append(snapshot, address)
	}
	f.Dlm.LockRing.SetSnapshot(snapshot)
	glog.V(0).Infof("%s aggregate from peers %+v", self, snapshot)

	f.MetaAggregator = NewMetaAggregator(f, self, f.GrpcDialOption)
	f.MasterClient.SetOnPeerUpdateFn(func(update *master_pb.ClusterNodeUpdate, startFrom time.Time) {
		if update.NodeType != cluster.FilerType {
			return
		}
		address := pb.ServerAddress(update.Address)

		if update.IsAdd {
			f.Dlm.LockRing.AddServer(address)
		} else {
			f.Dlm.LockRing.RemoveServer(address)
		}
		f.MetaAggregator.OnPeerUpdate(update, startFrom)
	})

	for _, peerUpdate := range existingNodes {
		f.MetaAggregator.OnPeerUpdate(peerUpdate, startFrom)
	}

}

func (f *Filer) ListExistingPeerUpdates(ctx context.Context) (existingNodes []*master_pb.ClusterNodeUpdate) {
	return cluster.ListExistingPeerUpdates(f.GetMaster(ctx), f.GrpcDialOption, f.MasterClient.FilerGroup, cluster.FilerType)
}

// SetStore installs the store. A store is fresh while it holds a bootstrap
// cut (FilerBootstrapSince), until FinishBootstrap drops it, so a bootstrap
// cut short by a restart leaves the store fresh instead of half a namespace
// that passes for a complete one.
//
// A store without a signature gets the cut and then a signature at once,
// as upstream writes the signature here: filers sharing the store load the
// same one however long this filer then waits for the master (8.23 item
// H1). The cut goes first, so a restart between the two writes still finds
// the store fresh.
func (f *Filer) SetStore(store FilerStore) (isFresh bool) {
	f.Store = NewFilerStoreWrapper(store)

	return f.setOrLoadFilerStoreSignature(store)
}

func (f *Filer) setOrLoadFilerStoreSignature(store FilerStore) (isFresh bool) {
	ctx := context.Background()
	storeIdBytes, err := store.KvGet(ctx, []byte(FilerStoreId))
	switch {
	case err == ErrKvNotFound || err == nil && len(storeIdBytes) == 0:
		if _, err := f.BootstrapSince(time.Now().Add(-LogFlushInterval)); err != nil {
			glog.Fatalf("fresh store: %v", err)
		}
		f.Signature = util.RandomInt32()
		if err := f.persistStoreSignature(); err != nil {
			glog.Fatalf("fresh store: %v", err)
		}
		return true
	case err == nil && len(storeIdBytes) == 4:
		f.Signature = int32(util.BytesToUint32(storeIdBytes))
		glog.V(0).Infof("existing %s = %d", FilerStoreId, f.Signature)
	default:
		glog.Fatalf("read %v=%v : %v", FilerStoreId, string(storeIdBytes), err)
	}
	cut, err := store.KvGet(ctx, []byte(FilerBootstrapSince))
	switch {
	case err == nil && len(cut) > 0:
		glog.V(0).Infof("the bootstrap of this store has not finished")
		return true
	case err != nil && err != ErrKvNotFound:
		glog.Fatalf("read %s: %v", FilerBootstrapSince, err)
	}
	return false
}

// AdoptStoredSignature reads the store signature again and takes the stored
// one when another filer sharing the store wrote its own at the same moment
// (both found the store without one). Called before this filer follows its
// peers and serves requests, so no event carries the replaced signature.
func (f *Filer) AdoptStoredSignature() error {
	v, err := f.Store.KvGet(context.Background(), []byte(FilerStoreId))
	if err != nil {
		return fmt.Errorf("read %s: %v", FilerStoreId, err)
	}
	if len(v) != 4 {
		return fmt.Errorf("read %s: unexpected value %x", FilerStoreId, v)
	}
	if sig := int32(util.BytesToUint32(v)); sig != f.Signature {
		glog.Warningf("%s is %d, not %d: another filer on this store wrote it at the same time; using the stored one", FilerStoreId, sig, f.Signature)
		f.Signature = sig
	}
	return nil
}

// persistStoreSignature writes the signature SetStore generated for a fresh
// store; peers read it (filer.store.id) to follow this filer.
func (f *Filer) persistStoreSignature() error {
	storeIdBytes := make([]byte, 4)
	util.Uint32toBytes(storeIdBytes, uint32(f.Signature))
	if err := f.Store.KvPut(context.Background(), []byte(FilerStoreId), storeIdBytes); err != nil {
		return fmt.Errorf("set %s=%d : %v", FilerStoreId, f.Signature, err)
	}
	glog.V(0).Infof("create %s to %d", FilerStoreId, f.Signature)
	return nil
}

func (f *Filer) GetStore() (store FilerStore) {
	return f.Store
}

func (fs *Filer) GetMaster(ctx context.Context) pb.ServerAddress {
	return fs.MasterClient.GetMaster(ctx)
}

func (fs *Filer) KeepMasterClientConnected(ctx context.Context) {
	fs.MasterClient.KeepConnectedToMaster(ctx)
}

func (f *Filer) BeginTransaction(ctx context.Context) (context.Context, error) {
	return f.Store.BeginTransaction(ctx)
}

func (f *Filer) CommitTransaction(ctx context.Context) error {
	return f.Store.CommitTransaction(ctx)
}

func (f *Filer) RollbackTransaction(ctx context.Context) error {
	return f.Store.RollbackTransaction(ctx)
}

func (f *Filer) CreateEntry(ctx context.Context, entry *Entry, o_excl bool, isFromOtherCluster bool, signatures []int32, skipCreateParentDir bool, maxFilenameLength uint32) error {

	if string(entry.FullPath) == "/" {
		return nil
	}

	if entry.FullPath.IsLongerFileName(maxFilenameLength) {
		return fmt.Errorf("entry name too long")
	}

	oldEntry, _ := f.FindEntry(ctx, entry.FullPath)

	/*
		if !hasWritePermission(lastDirectoryEntry, entry) {
			glog.V(0).Infof("directory %s: %v, entry: uid=%d gid=%d",
				lastDirectoryEntry.FullPath, lastDirectoryEntry.Attr, entry.Uid, entry.Gid)
			return fmt.Errorf("no write permission in folder %v", lastDirectoryEntry.FullPath)
		}
	*/

	if oldEntry == nil {

		if !skipCreateParentDir {
			dirParts := strings.Split(string(entry.FullPath), "/")
			if err := f.ensureParentDirectoryEntry(ctx, entry, dirParts, len(dirParts)-1, isFromOtherCluster); err != nil {
				return err
			}
		}

		glog.V(4).Infof("InsertEntry %s: new entry: %v", entry.FullPath, entry.Name())
		if err := f.Store.InsertEntry(ctx, entry); err != nil {
			glog.Errorf("insert entry %s: %v", entry.FullPath, err)
			return fmt.Errorf("insert entry %s: %v", entry.FullPath, err)
		}
	} else {
		if o_excl {
			glog.V(3).Infof("EEXIST: entry %s already exists", entry.FullPath)
			return fmt.Errorf("EEXIST: entry %s already exists", entry.FullPath)
		}
		glog.V(4).Infof("UpdateEntry %s: old entry: %v", entry.FullPath, oldEntry.Name())
		if err := f.UpdateEntry(ctx, oldEntry, entry); err != nil {
			glog.Errorf("update entry %s: %v", entry.FullPath, err)
			return fmt.Errorf("update entry %s: %v", entry.FullPath, err)
		}
	}

	f.NotifyUpdateEvent(ctx, oldEntry, entry, true, isFromOtherCluster, signatures)

	f.deleteChunksIfNotNew(oldEntry, entry)

	glog.V(4).Infof("CreateEntry %s: created", entry.FullPath)

	return nil
}

func (f *Filer) ensureParentDirectoryEntry(ctx context.Context, entry *Entry, dirParts []string, level int, isFromOtherCluster bool) (err error) {

	if level == 0 {
		return nil
	}

	dirPath := "/" + util.Join(dirParts[:level]...)
	// fmt.Printf("%d dirPath: %+v\n", level, dirPath)

	// check the store directly
	glog.V(4).Infof("find uncached directory: %s", dirPath)
	dirEntry, _ := f.FindEntry(ctx, util.FullPath(dirPath))

	// no such existing directory
	if dirEntry == nil {

		// fmt.Printf("dirParts: %v %v %v\n", dirParts[0], dirParts[1], dirParts[2])
		// dirParts[0] == "" and dirParts[1] == "buckets"
		if len(dirParts) >= 3 && dirParts[1] == "buckets" {
			if err := s3bucket.VerifyS3BucketName(dirParts[2]); err != nil {
				return fmt.Errorf("invalid bucket name %s: %v", dirParts[2], err)
			}
		}

		// ensure parent directory
		if err = f.ensureParentDirectoryEntry(ctx, entry, dirParts, level-1, isFromOtherCluster); err != nil {
			return err
		}

		// create the directory
		now := time.Now()

		dirEntry = &Entry{
			FullPath: util.FullPath(dirPath),
			Attr: Attr{
				Mtime:      now,
				Crtime:     now,
				Mode:       os.ModeDir | entry.Mode | 0111,
				Uid:        entry.Uid,
				Gid:        entry.Gid,
				UserName:   entry.UserName,
				GroupNames: entry.GroupNames,
			},
		}

		glog.V(2).Infof("create directory: %s %v", dirPath, dirEntry.Mode)
		mkdirErr := f.Store.InsertEntry(ctx, dirEntry)
		if mkdirErr != nil {
			if _, err := f.FindEntry(ctx, util.FullPath(dirPath)); err == filer_pb.ErrNotFound {
				glog.V(3).Infof("mkdir %s: %v", dirPath, mkdirErr)
				return fmt.Errorf("mkdir %s: %v", dirPath, mkdirErr)
			}
		} else {
			if !strings.HasPrefix("/"+util.Join(dirParts[:]...), SystemLogDir) {
				f.NotifyUpdateEvent(ctx, nil, dirEntry, false, isFromOtherCluster, nil)
			}
		}

	} else if !dirEntry.IsDirectory() {
		glog.Errorf("CreateEntry %s: %s should be a directory", entry.FullPath, dirPath)
		return fmt.Errorf("%s is a file", dirPath)
	}

	return nil
}

func (f *Filer) UpdateEntry(ctx context.Context, oldEntry, entry *Entry) (err error) {
	if oldEntry != nil {
		entry.Attr.Crtime = oldEntry.Attr.Crtime
		if oldEntry.IsDirectory() && !entry.IsDirectory() {
			glog.Errorf("existing %s is a directory", oldEntry.FullPath)
			return fmt.Errorf("existing %s is a directory", oldEntry.FullPath)
		}
		if !oldEntry.IsDirectory() && entry.IsDirectory() {
			glog.Errorf("existing %s is a file", oldEntry.FullPath)
			return fmt.Errorf("existing %s is a file", oldEntry.FullPath)
		}
	}
	return f.Store.UpdateEntry(ctx, entry)
}

var (
	Root = &Entry{
		FullPath: "/",
		Attr: Attr{
			Mtime:  time.Now(),
			Crtime: time.Now(),
			Mode:   os.ModeDir | 0755,
			Uid:    OS_UID,
			Gid:    OS_GID,
		},
	}
)

func (f *Filer) FindEntry(ctx context.Context, p util.FullPath) (entry *Entry, err error) {

	if string(p) == "/" {
		return Root, nil
	}
	entry, err = f.Store.FindEntry(ctx, p)
	if entry != nil && entry.TtlSec > 0 {
		if entry.Crtime.Add(time.Duration(entry.TtlSec) * time.Second).Before(time.Now()) {
			f.Store.DeleteOneEntry(ctx, entry)
			return nil, filer_pb.ErrNotFound
		}
	}
	return

}

func (f *Filer) doListDirectoryEntries(ctx context.Context, p util.FullPath, startFileName string, inclusive bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (expiredCount int64, lastFileName string, err error) {
	lastFileName, err = f.Store.ListDirectoryPrefixedEntries(ctx, p, startFileName, inclusive, limit, prefix, func(entry *Entry) bool {
		select {
		case <-ctx.Done():
			return false
		default:
			if entry.TtlSec > 0 {
				if entry.Crtime.Add(time.Duration(entry.TtlSec) * time.Second).Before(time.Now()) {
					f.Store.DeleteOneEntry(ctx, entry)
					expiredCount++
					return true
				}
			}
			return eachEntryFunc(entry)
		}
	})
	if err != nil {
		return expiredCount, lastFileName, err
	}
	return
}

func (f *Filer) Shutdown() {
	f.LocalMetaLogBuffer.ShutdownLogBuffer()
	f.Store.Shutdown()
}
