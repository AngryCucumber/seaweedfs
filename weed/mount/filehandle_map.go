package mount

import (
	"github.com/seaweedfs/seaweedfs/weed/util"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type FileHandleToInode struct {
	sync.RWMutex
	inode2fh map[uint64]*FileHandle
	fh2inode map[FileHandleId]uint64
}

func NewFileHandleToInode() *FileHandleToInode {
	return &FileHandleToInode{
		inode2fh: make(map[uint64]*FileHandle),
		fh2inode: make(map[FileHandleId]uint64),
	}
}

func (i *FileHandleToInode) GetFileHandle(fh FileHandleId) *FileHandle {
	i.RLock()
	defer i.RUnlock()
	inode, found := i.fh2inode[fh]
	if found {
		return i.inode2fh[inode]
	}
	return nil
}

func (i *FileHandleToInode) FindFileHandle(inode uint64) (fh *FileHandle, found bool) {
	i.RLock()
	defer i.RUnlock()
	fh, found = i.inode2fh[inode]
	return
}

func (i *FileHandleToInode) AcquireFileHandle(wfs *WFS, inode uint64, entry *filer_pb.Entry) *FileHandle {
	i.Lock()
	fh, found := i.inode2fh[inode]
	if !found {
		fh = newFileHandle(wfs, FileHandleId(util.RandomUint64()), inode, entry)
		i.inode2fh[inode] = fh
		i.fh2inode[fh.fh] = inode
	} else {
		fh.counter++
	}
	i.Unlock()
	// A handle reused by a new open takes the new entry under the entry
	// lock: uploads of the handle add chunks to the entry and its chunk
	// group under the read lock (addUploadedChunk). Reads hold that lock
	// across the network, so it is taken only for a different entry and
	// after the table lock is released: the open of a file with a handle
	// passes the handle's own entry (maybeReadEntry) and does not wait,
	// and no open waits for the reads of another file (8.23 item M2). The
	// counter taken above keeps the handle from being released meanwhile.
	if found && fh.GetEntry().GetEntry() != entry {
		fh.entryLock.Lock()
		// Never overwrite a reused handle holding uncommitted local mutations
		// (dirty metadata or pending hidden-content truncations) with a stale
		// entry read concurrently from metaCache before those mutations, and
		// never regress an unhidden handle back to ContentHidden=true.
		cur := fh.GetEntry().GetEntry()
		if cur != entry && !fh.dirtyMetadata && fh.hiddenCut.Load() == 0 &&
			!(cur != nil && !cur.ContentHidden && entry != nil && entry.ContentHidden) {
			fh.SetEntry(entry)
		}
		fh.entryLock.Unlock()
	}
	return fh
}

func (i *FileHandleToInode) ReleaseByInode(inode uint64) {
	i.Lock()
	defer i.Unlock()
	fh, found := i.inode2fh[inode]
	if found {
		fh.counter--
		if fh.counter <= 0 {
			delete(i.inode2fh, inode)
			delete(i.fh2inode, fh.fh)
			fh.ReleaseHandle()
		}
	}
}
func (i *FileHandleToInode) ReleaseByHandle(fh FileHandleId) {
	i.Lock()
	defer i.Unlock()
	inode, found := i.fh2inode[fh]
	if found {
		fhHandle, fhFound := i.inode2fh[inode]
		if !fhFound {
			delete(i.fh2inode, fh)
		} else {
			fhHandle.counter--
			if fhHandle.counter <= 0 {
				delete(i.inode2fh, inode)
				delete(i.fh2inode, fhHandle.fh)
				fhHandle.ReleaseHandle()
			}
		}

	}
}
