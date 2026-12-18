package repl_util

import (
	"context"
	"errors"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// StreamEntryToWriter streams entry's inline content or resolved chunk views
// into a destination opened lazily on the first byte (or at the end for an
// empty file). If manifest resolution or a chunk read fails (such as license
// denial), the destination is never opened—preserving any existing object—or,
// once opened, ctx is cancelled before Close so partial uploads are aborted.
func StreamEntryToWriter(entry *filer_pb.Entry, filerSource *source.FilerSource, openWriter func(context.Context) (io.WriteCloser, error)) error {
	totalSize := filer.FileSize(entry)
	var chunkViews *filer.IntervalList[*filer.ChunkView]
	if len(entry.Content) == 0 {
		visibles, err := filer.NonOverlappingVisibleIntervals(filerSource.LookupFileId, entry.GetChunks(), 0, int64(totalSize))
		if err != nil {
			return err
		}
		chunkViews = filer.ViewFromVisibleIntervals(visibles, 0, int64(totalSize))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var dst io.WriteCloser
	open := func() error {
		if dst != nil {
			return nil
		}
		w, err := openWriter(ctx)
		if err != nil {
			return err
		}
		dst = w
		return nil
	}
	abort := func() {
		cancel()
		if dst != nil {
			_ = dst.Close()
			dst = nil
		}
	}
	writeFunc := func(data []byte) error {
		if err := open(); err != nil {
			return err
		}
		_, err := dst.Write(data)
		return err
	}

	if len(entry.Content) > 0 {
		if err := writeFunc(entry.Content); err != nil {
			abort()
			return err
		}
	} else {
		if err := CopyFromChunkViews(chunkViews, filerSource, writeFunc); err != nil {
			abort()
			return err
		}
		if err := open(); err != nil {
			return err
		}
	}
	return dst.Close()
}

// CopyFromChunkViews writes the chunk views to writeFunc in order. A chunk
// that cannot be read for a client error, such as one deleted at the source
// meanwhile, is skipped, as upstream does; a read the license denies fails
// the copy, so the event stays unprocessed and is replayed once reads are
// allowed again (plan 8.23, review item A).
func CopyFromChunkViews(chunkViews *filer.IntervalList[*filer.ChunkView], filerSource *source.FilerSource, writeFunc func(data []byte) error) error {

	for x := chunkViews.Front(); x != nil; x = x.Next {
		chunk := x.Value

		fileUrls, err := filerSource.LookupFileId(chunk.FileId)
		if err != nil {
			return err
		}

		var writeErr, deniedErr, retryableErr error
		var shouldRetry, emitted bool

		for _, fileUrl := range fileUrls {
			shouldRetry, err = util_http.ReadUrlAsStream(fileUrl, chunk.CipherKey, chunk.IsGzipped, chunk.IsFullChunk(), chunk.OffsetInChunk, int(chunk.ViewSize), func(data []byte) {
				emitted = true
				if writeErr == nil {
					writeErr = writeFunc(data)
				}
			})
			if err != nil {
				glog.V(1).Infof("read from %s: %v", fileUrl, err)
				if errors.Is(err, util_http.ErrLicenseDenied) {
					deniedErr = err
				}
				if shouldRetry && retryableErr == nil {
					retryableErr = err
				}
				if emitted {
					// Bytes from this replica were already written downstream;
					// never switch to another replica (which would duplicate
					// bytes) or skip a mid-stream corruption/IO error.
					return err
				}
			} else if writeErr != nil {
				glog.V(1).Infof("copy from %s: %v", fileUrl, writeErr)
				if emitted {
					return writeErr
				}
			} else {
				break
			}
		}
		if err != nil {
			if deniedErr != nil {
				return deniedErr
			}
			if retryableErr != nil {
				return retryableErr
			}
		}
		if writeErr != nil {
			return writeErr
		}
	}
	return nil
}
