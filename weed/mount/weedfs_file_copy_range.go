package mount

import (
	"github.com/seaweedfs/seaweedfs/weed/util"
	"net/http"

	"github.com/hanwen/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// CopyFileRange copies data from one file to another from and to specified offsets.
//
// See https://man7.org/linux/man-pages/man2/copy_file_range.2.html
// See https://github.com/libfuse/libfuse/commit/fe4f9428fc403fa8b99051f52d84ea5bd13f3855
/**
 * Copy a range of data from one file to another
 *
 * Niels de Vos: • libfuse: add copy_file_range() support
 *
 * Performs an optimized copy between two file descriptors without the
 * additional cost of transferring data through the FUSE kernel module
 * to user space (glibc) and then back into the FUSE filesystem again.
 *
 * In case this method is not implemented, applications are expected to
 * fall back to a regular file copy.   (Some glibc versions did this
 * emulation automatically, but the emulation has been removed from all
 * glibc release branches.)
 */
func (wfs *WFS) CopyFileRange(cancel <-chan struct{}, in *fuse.CopyFileRangeIn) (written uint32, code fuse.Status) {
	// flags must equal 0 for this syscall as of now
	if in.Flags != 0 {
		return 0, fuse.EINVAL
	}

	// files must exist
	fhOut := wfs.GetHandle(FileHandleId(in.FhOut))
	if fhOut == nil {
		return 0, fuse.EBADF
	}
	fhIn := wfs.GetHandle(FileHandleId(in.FhIn))
	if fhIn == nil {
		return 0, fuse.EBADF
	}

	// Lock source and target file handles in canonical ascending FileHandleId
	// order so concurrent opposing CopyFileRange(A->B) and CopyFileRange(B->A)
	// calls cannot AB-BA deadlock.
	if fhIn.fh == fhOut.fh {
		fhOutActiveLock := fhOut.wfs.fhLockTable.AcquireLock("CopyFileRange", fhOut.fh, util.ExclusiveLock)
		defer fhOut.wfs.fhLockTable.ReleaseLock(fhOut.fh, fhOutActiveLock)
	} else if fhIn.fh < fhOut.fh {
		fhInActiveLock := fhIn.wfs.fhLockTable.AcquireLock("CopyFileRange", fhIn.fh, util.SharedLock)
		defer fhIn.wfs.fhLockTable.ReleaseLock(fhIn.fh, fhInActiveLock)
		fhOutActiveLock := fhOut.wfs.fhLockTable.AcquireLock("CopyFileRange", fhOut.fh, util.ExclusiveLock)
		defer fhOut.wfs.fhLockTable.ReleaseLock(fhOut.fh, fhOutActiveLock)
	} else {
		fhOutActiveLock := fhOut.wfs.fhLockTable.AcquireLock("CopyFileRange", fhOut.fh, util.ExclusiveLock)
		defer fhOut.wfs.fhLockTable.ReleaseLock(fhOut.fh, fhOutActiveLock)
		fhInActiveLock := fhIn.wfs.fhLockTable.AcquireLock("CopyFileRange", fhIn.fh, util.SharedLock)
		defer fhIn.wfs.fhLockTable.ReleaseLock(fhIn.fh, fhInActiveLock)
	}

	fhOut.entryLock.RLock()
	outEntry := fhOut.GetEntry().GetEntry()
	outIsDir := outEntry != nil && outEntry.IsDirectory
	fhOut.entryLock.RUnlock()
	if outEntry == nil {
		return 0, fuse.ENOENT
	}

	var inIsDir bool
	if fhIn.fh == fhOut.fh {
		inIsDir = outIsDir
	} else {
		fhIn.entryLock.RLock()
		inEntry := fhIn.GetEntry().GetEntry()
		inIsDir = inEntry != nil && inEntry.IsDirectory
		fhIn.entryLock.RUnlock()
		if inEntry == nil {
			return 0, fuse.ENOENT
		}
	}

	// directories are not supported
	if inIsDir || outIsDir {
		return 0, fuse.EISDIR
	}

	glog.V(4).Infof(
		"CopyFileRange %s fhIn %d -> %s fhOut %d, [%d,%d) -> [%d,%d)",
		fhIn.FullPath(), fhIn.fh,
		fhOut.FullPath(), fhOut.fh,
		in.OffIn, in.OffIn+in.Len,
		in.OffOut, in.OffOut+in.Len,
	)

	data := make([]byte, in.Len)
	totalRead, err := readDataByFileHandle(data, fhIn, int64(in.OffIn))
	if err != nil {
		glog.Warningf("file handle read %s %d: %v", fhIn.FullPath(), totalRead, err)
		return 0, fuse.EIO
	}
	data = data[:totalRead]

	if totalRead == 0 {
		return 0, fuse.OK
	}

	if err := fhOut.cacheRemoteBeforeChange(); err != nil {
		glog.Warningf("copy to %s: %v", fhOut.FullPath(), err)
		return 0, fuse.EIO
	}

	// put data at the specified offset in target file
	fhOut.dirtyPages.writerPattern.MonitorWriteAt(int64(in.OffOut), int(in.Len))
	var inlineBytes []byte
	fhOut.entryLock.Lock()
	if existing := fhOut.entry.Content; len(existing) > 0 && (in.OffOut > 0 || int64(len(existing)) > totalRead) {
		// Promote existing inline bytes to dirtyPages with an older timestamp
		// before clearing Content so bytes outside [OffOut, OffOut+totalRead)
		// are preserved rather than silently zeroed.
		inlineBytes = append([]byte(nil), existing...)
	}
	fhOut.entry.Content = nil
	fhOut.clearHiddenContent(fhOut.entry.GetEntry())
	if fhOut.entry.Attributes != nil {
		fhOut.entry.Attributes.Md5 = nil
		fhOut.entry.Attributes.FileSize = uint64(max(int64(in.OffOut)+totalRead, int64(fhOut.entry.Attributes.FileSize)))
	}
	fhOut.dirtyMetadata = true
	if totalRead > 0 && in.OffOut <= 512 {
		fhOut.contentType = http.DetectContentType(data)
	}
	fhOut.entryLock.Unlock()
	if len(inlineBytes) > 0 {
		inlineTsNs := fhOut.writeTsNs()
		fhOut.dirtyPages.AddPage(0, inlineBytes, false, inlineTsNs)
	}
	copyTsNs := fhOut.writeTsNs()
	fhOut.dirtyPages.AddPage(int64(in.OffOut), data, fhOut.dirtyPages.writerPattern.IsSequentialMode(), copyTsNs)
	written = uint32(totalRead)

	return written, fuse.OK
}
