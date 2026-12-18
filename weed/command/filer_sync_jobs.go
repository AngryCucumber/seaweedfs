package command

import (
	"errors"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"sync"
	"sync/atomic"
	"time"
)

// licenseDeniedRetryInterval is how long a job whose data the license
// denies waits before it tries again; tests shorten it.
var licenseDeniedRetryInterval = 5 * time.Second

type MetadataProcessor struct {
	activeJobs           map[uint64]*filer_pb.SubscribeMetadataResponse
	pendingJobs          map[uint64]int64
	nextJobID            uint64
	hasAborted           bool
	abortedMinTs         int64
	activeJobsLock       sync.Mutex
	activeJobsCond       *sync.Cond
	concurrencyLimit     int
	fn                   pb.ProcessMetadataFunc
	processedTsWatermark atomic.Int64
	stopCh               chan struct{}
	stopOnce             sync.Once
}

func NewMetadataProcessor(fn pb.ProcessMetadataFunc, concurrency int, offsetTsNs int64) *MetadataProcessor {
	if concurrency <= 0 {
		concurrency = 1
	}
	t := &MetadataProcessor{
		fn:               fn,
		activeJobs:       make(map[uint64]*filer_pb.SubscribeMetadataResponse),
		pendingJobs:      make(map[uint64]int64),
		concurrencyLimit: concurrency,
		stopCh:           make(chan struct{}),
	}
	t.processedTsWatermark.Store(offsetTsNs)
	t.activeJobsCond = sync.NewCond(&t.activeJobsLock)
	return t
}

// Close cancels all pending license-denied retry loops and unblocks AddSyncJob
// so reconnecting FollowMetadata never leaks worker goroutines.
func (t *MetadataProcessor) Close() {
	t.stopOnce.Do(func() {
		close(t.stopCh)
		t.activeJobsLock.Lock()
		t.activeJobsCond.Broadcast()
		t.activeJobsLock.Unlock()
	})
}

func (t *MetadataProcessor) stopped() bool {
	select {
	case <-t.stopCh:
		return true
	default:
		return false
	}
}

func (t *MetadataProcessor) AddSyncJob(resp *filer_pb.SubscribeMetadataResponse) {
	if filer_pb.IsEmpty(resp) {
		return
	}

	t.activeJobsLock.Lock()
	defer t.activeJobsLock.Unlock()

	if t.stopped() {
		return
	}
	t.nextJobID++
	jobID := t.nextJobID
	// Register pending TsNs BEFORE waiting for a concurrency/path slot so an
	// active job with equal or larger TsNs completing while we wait cannot
	// advance processedTsWatermark past this queued event.
	t.pendingJobs[jobID] = resp.TsNs
	for !t.stopped() && (len(t.activeJobs) >= t.concurrencyLimit || t.conflictsWith(resp)) {
		t.activeJobsCond.Wait()
	}
	delete(t.pendingJobs, jobID)
	if t.stopped() {
		if !t.hasAborted || resp.TsNs < t.abortedMinTs {
			t.hasAborted = true
			t.abortedMinTs = resp.TsNs
		}
		return
	}
	t.activeJobs[jobID] = resp
	go func() {
		completed := false
		defer func() {
			t.activeJobsLock.Lock()
			delete(t.activeJobs, jobID)
			if !completed {
				if !t.hasAborted || resp.TsNs < t.abortedMinTs {
					t.hasAborted = true
					t.abortedMinTs = resp.TsNs
				}
			} else if !t.stopped() && (!t.hasAborted || resp.TsNs < t.abortedMinTs) {
				// Advance watermark only when no active or pending job has an
				// older or equal TsNs, and never past any aborted/unfinished job.
				isOldest := true
				for _, other := range t.activeJobs {
					if resp.TsNs >= other.TsNs {
						isOldest = false
						break
					}
				}
				if isOldest {
					for _, pendingTs := range t.pendingJobs {
						if resp.TsNs >= pendingTs {
							isOldest = false
							break
						}
					}
				}
				if isOldest && resp.TsNs > t.processedTsWatermark.Load() {
					t.processedTsWatermark.Store(resp.TsNs)
				}
			}
			t.activeJobsCond.Broadcast()
			t.activeJobsLock.Unlock()
		}()

		// A job whose data the license denies is retried until reads are
		// allowed again: as the oldest job it holds the watermark, so the
		// offset does not pass an event that was not copied (plan 8.23,
		// review item A). Bail out of util.Retry immediately on ErrLicenseDenied
		// to avoid 16x retry amplification, and exit cleanly on Close().
		for attempt := 0; ; attempt++ {
			var licenseErr error
			err := util.Retry("metadata processor", func() error {
				if t.stopped() {
					return nil
				}
				callErr := t.fn(resp)
				if errors.Is(callErr, util_http.ErrLicenseDenied) {
					licenseErr = callErr
					return nil
				}
				return callErr
			})
			if t.stopped() {
				return
			}
			if licenseErr != nil {
				if attempt == 0 {
					glog.Warningf("process %v: %v; retrying every %v until the license allows reads", resp, licenseErr, licenseDeniedRetryInterval)
				}
				select {
				case <-t.stopCh:
					return
				case <-time.After(licenseDeniedRetryInterval):
				}
				continue
			}
			if err != nil {
				glog.Errorf("process %v: %v", resp, err)
			}
			completed = true
			break
		}
	}()
}

func (t *MetadataProcessor) conflictsWith(resp *filer_pb.SubscribeMetadataResponse) bool {
	for _, r := range t.activeJobs {
		if shouldWaitFor(resp, r) {
			return true
		}
	}
	return false
}

// a is one possible job to schedule
// b is one existing active job
func shouldWaitFor(a *filer_pb.SubscribeMetadataResponse, b *filer_pb.SubscribeMetadataResponse) bool {
	aPath, aNewPath, aIsDirectory := extractPathsFromMetadata(a)
	bPath, bNewPath, bIsDirectory := extractPathsFromMetadata(b)

	if pairShouldWaitFor(aPath, bPath, aIsDirectory, bIsDirectory) {
		return true
	}
	if aNewPath != "" {
		if pairShouldWaitFor(aNewPath, bPath, aIsDirectory, bIsDirectory) {
			return true
		}
	}
	if bNewPath != "" {
		if pairShouldWaitFor(aPath, bNewPath, aIsDirectory, bIsDirectory) {
			return true
		}
	}
	if aNewPath != "" && bNewPath != "" {
		if pairShouldWaitFor(aNewPath, bNewPath, aIsDirectory, bIsDirectory) {
			return true
		}
	}
	return false
}

func pairShouldWaitFor(aPath, bPath util.FullPath, aIsDirectory, bIsDirectory bool) bool {
	if bIsDirectory {
		if aIsDirectory {
			return aPath.IsUnder(bPath) || bPath.IsUnder(aPath)
		} else {
			return aPath.IsUnder(bPath)
		}
	} else {
		if aIsDirectory {
			return bPath.IsUnder(aPath)
		} else {
			return aPath == bPath
		}
	}
}

func extractPathsFromMetadata(resp *filer_pb.SubscribeMetadataResponse) (path, newPath util.FullPath, isDirectory bool) {
	oldEntry := resp.EventNotification.OldEntry
	newEntry := resp.EventNotification.NewEntry
	// create
	if filer_pb.IsCreate(resp) {
		path = util.FullPath(resp.Directory).Child(newEntry.Name)
		isDirectory = newEntry.IsDirectory
		return
	}
	if filer_pb.IsDelete(resp) {
		path = util.FullPath(resp.Directory).Child(oldEntry.Name)
		isDirectory = oldEntry.IsDirectory
		return
	}
	if filer_pb.IsUpdate(resp) {
		path = util.FullPath(resp.Directory).Child(newEntry.Name)
		isDirectory = newEntry.IsDirectory
		return
	}
	// renaming
	path = util.FullPath(resp.Directory).Child(oldEntry.Name)
	isDirectory = oldEntry.IsDirectory
	newPath = util.FullPath(resp.EventNotification.NewParentPath).Child(newEntry.Name)
	return
}
