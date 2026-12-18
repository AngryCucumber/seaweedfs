package mount

import (
	"github.com/hanwen/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (wfs *WFS) AcquireHandle(inode uint64, flags, uid, gid uint32) (fileHandle *FileHandle, status fuse.Status) {
	var entry *filer_pb.Entry
	var fh *FileHandle
	var path util.FullPath
	path, fh, entry, status = wfs.maybeReadEntry(inode)
	if status == fuse.OK {
		var wormEnforced bool
		if fh != nil {
			fh.entryLock.RLock()
			le := fh.GetEntry()
			le.RLock()
			wormEnforced, _ = wfs.wormEnforcedForEntry(path, le.Entry)
			le.RUnlock()
			fh.entryLock.RUnlock()
		} else {
			wormEnforced, _ = wfs.wormEnforcedForEntry(path, entry)
		}
		if wormEnforced && flags&fuse.O_ANYWRITE != 0 {
			return nil, fuse.EPERM
		}
		// need to AcquireFileHandle again to ensure correct handle counter
		fileHandle = wfs.fhMap.AcquireFileHandle(wfs, inode, entry)
	}
	return
}

func (wfs *WFS) ReleaseHandle(handleId FileHandleId) {
	wfs.fhMap.ReleaseByHandle(handleId)
}

func (wfs *WFS) GetHandle(handleId FileHandleId) *FileHandle {
	return wfs.fhMap.GetFileHandle(handleId)
}
