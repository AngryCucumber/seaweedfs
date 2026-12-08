package mount

import (
	"bytes"
	"context"
	"crypto/md5"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// ============================================================================
// Phase 3 Stateful Reference-Model Property Tests for weed/mount
// Covers historical mount bug fixes across reviews 1-16:
//   7b7bca195, 77027e59a, 4c20fddd1, 3e1273c66, 39a9ff360, 3d9b55b1d,
//   9b9da1949, 1698cc663, 7319db63d, c00783ec7, 64539d29c, 21dfab3ac,
//   27a6863f9, d0877ae36, ceb81f639, e4fac9826, 33be10c79, d401bcfcf,
//   6fd94385a, d7a09bb30, 38be48d68.
// ============================================================================

// TestProperty_MountHiddenInlineStateMachine runs a randomized stateful model
// over hidden-content inline files against a pure POSIX oracle, exercising
// chmod/chown/xattr, truncate(0), shrink, shrink-then-regrow, write,
// CopyFileRange, failed lookup retries, license renewal refetch, stale refetch
// cancellation, and flush-refusal invariants.
func TestProperty_MountHiddenInlineStateMachine(t *testing.T) {
	defer func() { lookupEntry = filer_pb.GetEntry }()
	rng := rand.New(rand.NewPCG(20261207, 40))

	for trial := 0; trial < 80; trial++ {
		origLen := 1 + rng.IntN(32)
		origData := make([]byte, origLen)
		for i := range origData {
			origData[i] = byte('a' + rng.IntN(26))
		}
		origSize := uint64(origLen)

		// Reference POSIX model for this handle.
		modelData := append([]byte(nil), origData...)
		modelMode := uint32(0644)
		modelUid := uint32(1000)
		modelHidden := true
		modelCut := uint64(0)
		modelWritten := false

		wfs := testWFS(t)
		fh := wfs.testOpen("/d/f", &filer_pb.Entry{
			Name:          "f",
			ContentHidden: true,
			Attributes:    &filer_pb.FuseAttributes{FileMode: modelMode, Uid: modelUid, Gid: 1000, FileSize: origSize},
		})

		steps := 10 + rng.IntN(15)
		for step := 0; step < steps; step++ {
			switch rng.IntN(8) {
			case 0: // chmod/chown (7b7bca195, 77027e59a)
				modelMode = 0600 | uint32(rng.IntN(077))
				modelUid = 1000 + uint32(rng.IntN(500))
				in := &fuse.SetAttrIn{
					SetAttrInCommon: fuse.SetAttrInCommon{
						InHeader: fuse.InHeader{NodeId: fh.inode},
						Valid:    fuse.FATTR_MODE | fuse.FATTR_UID | fuse.FATTR_FH,
						Fh:       uint64(fh.fh),
						Mode:     modelMode,
						Owner:    fuse.Owner{Uid: modelUid},
					},
				}
				if code := wfs.SetAttr(nil, in, &fuse.AttrOut{}); code != fuse.OK {
					t.Fatalf("trial %d step %d: SetAttr mode/uid failed: %v", trial, step, code)
				}

			case 1: // Shrink, regrow, or extend past origSize (both hidden and visible)
				maxTarget := origLen + 16
				target := uint64(rng.IntN(maxTarget + 1))
				setSize(t, wfs, fh, target)
				if target == 0 {
					modelData = nil
					modelHidden = false
					modelCut = 0
				} else {
					if uint64(len(modelData)) > target {
						modelData = modelData[:target]
					} else if uint64(len(modelData)) < target {
						modelData = append(modelData, make([]byte, target-uint64(len(modelData)))...)
					}
					if modelHidden && target < origSize && (modelCut == 0 || target < modelCut) {
						modelCut = target
					}
				}
				// Verify hiddenFlushError invariant (4c20fddd1).
				wantFlushErr := modelHidden && modelCut != 0 && modelCut < uint64(len(modelData))
				gotFlushErr := fh.hiddenFlushError() != nil
				if gotFlushErr != wantFlushErr {
					t.Fatalf("trial %d step %d: hiddenFlushError=%v want=%v (hidden=%v cut=%d size=%d)",
						trial, step, gotFlushErr, wantFlushErr, modelHidden, modelCut, len(modelData))
				}

			case 2: // Failed lookup must keep hidden retry flag (39a9ff360)
				if !modelHidden {
					continue
				}
				lookupEntry = func(filer_pb.FilerClient, util.FullPath) (*filer_pb.Entry, error) {
					return nil, fmt.Errorf("temporary filer rpc error")
				}
				// Expire throttle timestamp so retry actually fires.
				if f := fh.readFailure.Load(); f != nil {
					fh.readFailure.Store(&readFailure{err: f.err, at: time.Now().Add(-readRetryInterval - time.Second), hidden: f.hidden})
				}
				fh.maybeRetryRead()
				f := fh.readFailure.Load()
				if f == nil || !f.hidden {
					t.Fatalf("trial %d step %d: failed lookup dropped hidden flag: %+v", trial, step, f)
				}

			case 3: // License renewal refetch (7b7bca195, 77027e59a, 4c20fddd1, 3d9b55b1d, e4fac9826)
				if !modelHidden {
					continue
				}
				lookupEntry = func(filer_pb.FilerClient, util.FullPath) (*filer_pb.Entry, error) {
					sum := md5.Sum(origData)
					return &filer_pb.Entry{
						Name:       "f",
						Content:    append([]byte(nil), origData...),
						Attributes: &filer_pb.FuseAttributes{FileMode: 0644, Uid: 9999, Gid: 9999, FileSize: origSize, Md5: sum[:]},
					}, nil
				}
				if f := fh.readFailure.Load(); f != nil {
					fh.readFailure.Store(&readFailure{err: f.err, at: time.Now().Add(-readRetryInterval - time.Second), hidden: f.hidden})
				}
				fh.maybeRetryRead()
				modelHidden = false
				modelCut = 0

				e := fh.GetEntry().GetEntry()
				if e.ContentHidden || fh.readError() != nil {
					t.Fatalf("trial %d step %d: renewal refetch left hidden=%v err=%v", trial, step, e.ContentHidden, fh.readError())
				}
				if !bytes.Equal(e.Content, modelData) {
					t.Fatalf("trial %d step %d: refetched content=%q != model=%q", trial, step, e.Content, modelData)
				}
				if e.Attributes.FileSize != uint64(len(modelData)) {
					t.Fatalf("trial %d step %d: refetched size=%d != model=%d", trial, step, e.Attributes.FileSize, len(modelData))
				}
				wantMD5 := md5.Sum(modelData)
				if len(modelData) == 0 {
					if len(e.Attributes.Md5) != 0 {
						t.Fatalf("trial %d step %d: empty file md5=%x want empty", trial, step, e.Attributes.Md5)
					}
				} else if !bytes.Equal(e.Attributes.Md5, wantMD5[:]) {
					t.Fatalf("trial %d step %d: refetched md5=%x != want %x", trial, step, e.Attributes.Md5, wantMD5)
				}
				if fh.dirtyMetadata && (e.Attributes.FileMode != modelMode || e.Attributes.Uid != modelUid) {
					t.Fatalf("trial %d step %d: local attrs lost on refetch: mode=%o uid=%d want mode=%o uid=%d",
						trial, step, e.Attributes.FileMode, e.Attributes.Uid, modelMode, modelUid)
				}

			case 4: // CopyFileRange clears hidden flag (4c20fddd1)
				if !modelHidden {
					continue
				}
				payload := []byte("copied!")
				src := wfs.testOpen(fmt.Sprintf("/d/src-%d-%d", trial, step), &filer_pb.Entry{
					Name:       "src",
					Content:    payload,
					Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(payload))},
				})
				n, code := wfs.CopyFileRange(nil, &fuse.CopyFileRangeIn{
					FhIn:  uint64(src.fh),
					FhOut: uint64(fh.fh),
					Len:   uint64(len(payload)),
				})
				if code != fuse.OK || n != uint32(len(payload)) {
					t.Fatalf("trial %d step %d: CopyFileRange failed: code=%v n=%d", trial, step, code, n)
				}
				modelHidden = false
				modelCut = 0
				modelWritten = true
				if fh.GetEntry().GetEntry().ContentHidden || fh.readError() != nil {
					t.Fatalf("trial %d step %d: CopyFileRange did not clear hidden/readError", trial, step)
				}
				if got := readHandle(t, fh, len(payload)); got != string(payload) {
					t.Fatalf("trial %d step %d: read after CopyFileRange = %q, want %q", trial, step, got, payload)
				}

			case 5: // Read check matches hidden vs visible oracle
				if modelWritten {
					continue
				}
				bufLen := len(modelData)
				if bufLen < 1 {
					bufLen = 1
				}
				buf := make([]byte, bufLen)
				if modelHidden {
					// With filer still hiding, read must return error (not zeros).
					lookupEntry = func(filer_pb.FilerClient, util.FullPath) (*filer_pb.Entry, error) {
						return &filer_pb.Entry{
							Name:          "f",
							ContentHidden: true,
							Attributes:    &filer_pb.FuseAttributes{FileMode: 0644, FileSize: origSize},
						}, nil
					}
					_, err := readDataByFileHandle(buf, fh, 0)
					if err == nil {
						t.Fatalf("trial %d step %d: read of hidden file succeeded instead of failing", trial, step)
					}
				} else {
					n, err := readDataByFileHandle(buf, fh, 0)
					if err != nil {
						t.Fatalf("trial %d step %d: read of visible file failed: %v", trial, step, err)
					}
					if !bytes.Equal(buf[:n], modelData) {
						t.Fatalf("trial %d step %d: read=%q != model=%q", trial, step, buf[:n], modelData)
					}
				}

			case 6: // Stale refetch result dropped if handle truncated to 0 during lookup (3e1273c66)
				if !modelHidden {
					continue
				}
				staleF := fh.readFailure.Load()
				setSize(t, wfs, fh, 0)
				modelData = nil
				modelHidden = false
				modelCut = 0
				replaced, err := fh.takeRefetchedEntry(staleF, &filer_pb.Entry{
					Name:       "f",
					Content:    origData,
					Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: origSize},
				}, nil)
				if err != nil || replaced || len(fh.GetEntry().GetEntry().Content) != 0 {
					t.Fatalf("trial %d step %d: stale refetch resurrected content after truncate(0): replaced=%v err=%v content=%q",
						trial, step, replaced, err, fh.GetEntry().GetEntry().Content)
				}

			case 7: // Write timestamp monotonicity strictly > all chunk timestamps & prior writes (7319db63d, c00783ec7, 64539d29c)
				futureTs := time.Now().UnixNano() + int64(5+rng.IntN(60))*int64(time.Second)
				fh.noteChunks([]*filer_pb.FileChunk{{FileId: "1,01", ModifiedTsNs: futureTs}}, nil)
				ts1 := fh.writeTsNs()
				ts2 := fh.writeTsNs()
				if ts1 <= futureTs || ts2 <= ts1 {
					t.Fatalf("trial %d step %d: writeTsNs not strictly increasing above future chunk ts: future=%d ts1=%d ts2=%d",
						trial, step, futureTs, ts1, ts2)
				}
			}
		}
	}
}

// TestProperty_MountDownloadMarkAndRealEventShape (fixes 1698cc663, e4fac9826, 6fd94385a, d7a09bb30, 38be48d68)
// Verifies across randomized paths, sizes, and open-handle states that:
//  1. Download events shaped as filer.NotifyUpdateEvent sends them (NewParentPath == dir)
//     are recognized and skipped once (including when a handle opened since).
//  2. Expired marks (> remoteDownloadMarkTTL) are NOT skipped.
//  3. Handle-less SetAttr on hidden meta-cache entries asks the filer first (38be48d68).
func TestProperty_MountDownloadMarkAndRealEventShape(t *testing.T) {
	defer func() { lookupEntry = filer_pb.GetEntry }()
	rng := rand.New(rand.NewPCG(20261207, 41))

	for trial := 0; trial < 30; trial++ {
		wfs := testWFS(t)
		dir := fmt.Sprintf("/d%d", trial)
		name := fmt.Sprintf("r%d", trial)
		full := util.NewFullPath(dir, name)
		origSize := uint64(50 + rng.IntN(500))
		cutSize := uint64(1 + rng.IntN(int(origSize)-1))
		remote := &filer_pb.RemoteEntry{StorageName: "s3", RemoteMtime: 100, RemoteSize: int64(origSize)}
		orig := &filer_pb.Entry{Name: name, RemoteEntry: remote, Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: origSize}}
		cached := &filer_pb.Entry{
			Name:        name,
			RemoteEntry: &filer_pb.RemoteEntry{StorageName: "s3", RemoteMtime: 100, RemoteSize: int64(origSize), LastLocalSyncTsNs: 999},
			Chunks:      []*filer_pb.FileChunk{{FileId: "1,01", Size: origSize}},
			Attributes:  &filer_pb.FuseAttributes{FileMode: 0644, FileSize: origSize},
		}
		saved := &filer_pb.Entry{
			Name:       name,
			Chunks:     []*filer_pb.FileChunk{{FileId: "1,01", Size: cutSize}},
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: cutSize},
		}
		if err := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry(dir, saved)); err != nil {
			t.Fatal(err)
		}

		// Optionally open a handle AFTER the handle-less truncation saved (6fd94385a).
		var opened *FileHandle
		if rng.IntN(2) == 0 {
			opened = wfs.testOpen(string(full), proto.Clone(saved).(*filer_pb.Entry))
		}

		wfs.markRemoteDownload(full, remote)
		// Real NotifyUpdateEvent sets NewParentPath == dir (d7a09bb30).
		ev := &filer_pb.SubscribeMetadataResponse{
			Directory: dir,
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      orig,
				NewEntry:      cached,
				NewParentPath: dir,
			},
		}
		if err := wfs.metaCache.ApplyEvent(ev, wfs.signature); err != nil {
			t.Fatal(err)
		}
		got, err := wfs.metaCache.FindEntry(context.Background(), full)
		if err != nil || got.FileSize != cutSize {
			t.Fatalf("trial %d: download event overwrote saved size %d with %d (err=%v)", trial, cutSize, got.FileSize, err)
		}
		if opened != nil && opened.GetEntry().Attributes.FileSize != cutSize {
			t.Fatalf("trial %d: opened handle reverted from %d to %d", trial, cutSize, opened.GetEntry().Attributes.FileSize)
		}

		// Mark is consumed once; a second identical event (or an expired mark) MUST apply.
		wfs.markRemoteDownload(full, remote)
		wfs.remoteDownloadsMu.Lock()
		d := wfs.remoteDownloads[full]
		d.at = time.Now().Add(-remoteDownloadMarkTTL - time.Second)
		wfs.remoteDownloads[full] = d
		wfs.remoteDownloadsMu.Unlock()
		if err := wfs.metaCache.ApplyEvent(ev, wfs.signature); err != nil {
			t.Fatal(err)
		}
		got, _ = wfs.metaCache.FindEntry(context.Background(), full)
		if got.FileSize != origSize {
			t.Fatalf("trial %d: expired download mark still suppressed event (size=%d, want %d)", trial, got.FileSize, origSize)
		}

		// Path-based refetchHiddenByPath refreshes hidden meta cache entries (38be48d68).
		hidden := hiddenEntry(name, 5)
		lookupEntry = func(filer_pb.FilerClient, util.FullPath) (*filer_pb.Entry, error) {
			return &filer_pb.Entry{Name: name, Content: []byte("hello"), Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5}}, nil
		}
		refreshed := wfs.refetchHiddenByPath(full, hidden)
		if refreshed.ContentHidden || string(refreshed.Content) != "hello" {
			t.Fatalf("trial %d: refetchHiddenByPath did not return unhidden entry: %+v", trial, refreshed)
		}
	}
}

// TestProperty_MountConcurrentEntryLockAndFirstLookupWait (fixes 21dfab3ac, 27a6863f9, ceb81f639, 33be10c79, d401bcfcf)
// Stress-tests concurrent addUploadedChunk, Lseek, invalidateHandle, reopen
// AcquireFileHandle, and simultaneous first-lookup hidden readers under -race.
func TestProperty_MountConcurrentEntryLockAndFirstLookupWait(t *testing.T) {
	defer func() { lookupEntry = filer_pb.GetEntry }()

	// 1. Concurrent first-lookup readers wait and all succeed together (d401bcfcf).
	t.Run("FirstLookupWaitersAllSucceed", func(t *testing.T) {
		wfs := testWFS(t)
		fh := wfs.testOpen("/d/wait", hiddenEntry("wait", 5))
		lookupEntry = func(filer_pb.FilerClient, util.FullPath) (*filer_pb.Entry, error) {
			time.Sleep(15 * time.Millisecond)
			return &filer_pb.Entry{
				Name:       "wait",
				Content:    []byte("hello"),
				Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 5},
			}, nil
		}
		var wg sync.WaitGroup
		errs := make([]error, 8)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				buf := make([]byte, 5)
				n, err := readDataByFileHandle(buf, fh, 0)
				if err != nil {
					errs[i] = err
				} else if string(buf[:n]) != "hello" {
					errs[i] = fmt.Errorf("got %q", buf[:n])
				}
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("reader %d failed on first lookup after renewal: %v", i, err)
			}
		}
	})

	// 2. Concurrent addUploadedChunk + reopen with same entry + Lseek + resolveChunksAgain
	// (21dfab3ac, 27a6863f9, 33be10c79, and Prop-2).
	t.Run("ConcurrentUploadsReopenAndLseekVsResolveRaceFree", func(t *testing.T) {
		wfs := testWFS(t)
		entry := &filer_pb.Entry{
			Name:       "big",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10000},
		}
		fh := wfs.testOpen("/d/big", entry)
		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				fh.addUploadedChunk(&filer_pb.FileChunk{
					FileId:       fmt.Sprintf("1,%02x", i+1),
					Offset:       int64(i * 100),
					Size:         100,
					ModifiedTsNs: time.Now().UnixNano(),
				})
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				// Reopen with same entry pointer must not take entryLock under fhMap.Lock() (33be10c79).
				got := wfs.fhMap.AcquireFileHandle(wfs, fh.inode, fh.GetEntry().GetEntry())
				_ = got
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				out := &fuse.LseekOut{}
				_ = wfs.Lseek(nil, &fuse.LseekIn{
					InHeader: fuse.InHeader{NodeId: fh.inode},
					Fh:       uint64(fh.fh),
					Offset:   uint64((i % 10) * 100),
					Whence:   3, // SEEK_DATA
				}, out)
			}
		}()
		wg.Wait()

		// Now verify Lseek concurrently with resolveChunksAgain (27a6863f9).
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				f := &readFailure{err: fmt.Errorf("retry")}
				fh.readFailure.Store(f)
				_ = fh.resolveChunksAgain(f)
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				out := &fuse.LseekOut{}
				_ = wfs.Lseek(nil, &fuse.LseekIn{
					InHeader: fuse.InHeader{NodeId: fh.inode},
					Fh:       uint64(fh.fh),
					Offset:   uint64((i % 10) * 100),
					Whence:   3, // SEEK_DATA
				}, out)
			}
		}()
		wg.Wait()
	})
}
