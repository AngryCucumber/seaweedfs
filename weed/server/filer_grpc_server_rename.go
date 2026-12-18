package weed_server

import (
	"context"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (fs *FilerServer) AtomicRenameEntry(ctx context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {

	glog.V(1).Infof("AtomicRenameEntry %v", req)

	rawOldStr := filepath.ToSlash(req.OldDirectory)
	rawNewStr := filepath.ToSlash(req.NewDirectory)
	if !strings.HasPrefix(rawOldStr, "/") || !strings.HasPrefix(rawNewStr, "/") {
		return nil, status.Errorf(codes.InvalidArgument, "rename directories must be absolute: %q => %q", req.OldDirectory, req.NewDirectory)
	}
	rawOldParent := util.FullPath(rawOldStr)
	rawNewParent := util.FullPath(rawNewStr)

	if err := fs.filer.CanRenameEntry(rawOldParent, req.OldName, rawNewParent, req.NewName); err != nil {
		return nil, err
	}

	oldFull := util.FullPath(path.Clean(string(rawOldParent.Child(req.OldName))))
	newFull := util.FullPath(path.Clean(string(rawNewParent.Child(req.NewName))))
	oldDir, oldName := oldFull.DirAndName()
	newDir, newName := newFull.DirAndName()
	if oldFull == "/" || newFull == "/" || oldName == "" || newName == "" {
		return nil, status.Errorf(codes.InvalidArgument, "invalid rename path: %q => %q", oldFull, newFull)
	}
	oldParent := util.FullPath(oldDir)
	newParent := util.FullPath(newDir)

	ctx, err := fs.filer.BeginTransaction(ctx)
	if err != nil {
		return nil, err
	}

	oldEntry, err := fs.filer.FindEntry(ctx, oldFull)
	if err != nil {
		fs.filer.RollbackTransaction(ctx)
		return nil, fmt.Errorf("%s/%s not found: %v", req.OldDirectory, req.OldName, err)
	}

	if err := fs.licenseCanRenameEntry(oldParent, oldName, oldEntry.IsDirectory(), newParent, newName); err != nil {
		fs.filer.RollbackTransaction(ctx)
		return nil, err
	}

	moveErr := fs.moveEntry(ctx, nil, nil, oldParent, oldEntry, newParent, newName, req.Signatures)
	if moveErr != nil {
		fs.filer.RollbackTransaction(ctx)
		return nil, fmt.Errorf("%s/%s move error: %v", req.OldDirectory, req.OldName, moveErr)
	} else {
		if commitError := fs.filer.CommitTransaction(ctx); commitError != nil {
			fs.filer.RollbackTransaction(ctx)
			return nil, fmt.Errorf("%s/%s move commit error: %v", req.OldDirectory, req.OldName, commitError)
		}
	}

	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func (fs *FilerServer) StreamRenameEntry(req *filer_pb.StreamRenameEntryRequest, stream filer_pb.SeaweedFiler_StreamRenameEntryServer) (err error) {

	glog.V(1).Infof("StreamRenameEntry %v", req)

	rawOldStr := filepath.ToSlash(req.OldDirectory)
	rawNewStr := filepath.ToSlash(req.NewDirectory)
	if !strings.HasPrefix(rawOldStr, "/") || !strings.HasPrefix(rawNewStr, "/") {
		return status.Errorf(codes.InvalidArgument, "rename directories must be absolute: %q => %q", req.OldDirectory, req.NewDirectory)
	}
	rawOldParent := util.FullPath(rawOldStr)
	rawNewParent := util.FullPath(rawNewStr)

	if err := fs.filer.CanRenameEntry(rawOldParent, req.OldName, rawNewParent, req.NewName); err != nil {
		return err
	}

	oldFull := util.FullPath(path.Clean(string(rawOldParent.Child(req.OldName))))
	newFull := util.FullPath(path.Clean(string(rawNewParent.Child(req.NewName))))
	oldDir, oldName := oldFull.DirAndName()
	newDir, newName := newFull.DirAndName()
	if oldFull == "/" || newFull == "/" || oldName == "" || newName == "" {
		return status.Errorf(codes.InvalidArgument, "invalid rename path: %q => %q", oldFull, newFull)
	}
	oldParent := util.FullPath(oldDir)
	newParent := util.FullPath(newDir)

	ctx := context.Background()

	ctx, err = fs.filer.BeginTransaction(ctx)
	if err != nil {
		return err
	}

	oldEntry, err := fs.filer.FindEntry(ctx, oldFull)
	if err != nil {
		fs.filer.RollbackTransaction(ctx)
		return fmt.Errorf("%s/%s not found: %v", req.OldDirectory, req.OldName, err)
	}

	if err := fs.licenseCanRenameEntry(oldParent, oldName, oldEntry.IsDirectory(), newParent, newName); err != nil {
		fs.filer.RollbackTransaction(ctx)
		return err
	}

	if oldEntry.IsDirectory() {
		// follow https://pubs.opengroup.org/onlinepubs/000095399/functions/rename.html
		targetDir := newFull
		newEntry, err := fs.filer.FindEntry(ctx, targetDir)
		if err == nil {
			if !newEntry.IsDirectory() {
				fs.filer.RollbackTransaction(ctx)
				return fmt.Errorf("%s is not directory", targetDir)
			}
			if entries, _, _ := fs.filer.ListDirectoryEntries(context.Background(), targetDir, "", false, 1, "", "", ""); len(entries) > 0 {
				fs.filer.RollbackTransaction(ctx)
				return fmt.Errorf("%s is not empty", targetDir)
			}
		}
	}

	contentFilter := fs.newLicenseContentFilter(stream.Context())
	moveErr := fs.moveEntry(ctx, stream, contentFilter, oldParent, oldEntry, newParent, newName, req.Signatures)
	if moveErr != nil {
		fs.filer.RollbackTransaction(ctx)
		return fmt.Errorf("%s/%s move error: %v", req.OldDirectory, req.OldName, moveErr)
	} else {
		if commitError := fs.filer.CommitTransaction(ctx); commitError != nil {
			fs.filer.RollbackTransaction(ctx)
			return fmt.Errorf("%s/%s move commit error: %v", req.OldDirectory, req.OldName, commitError)
		}
	}

	return nil
}

func (fs *FilerServer) moveEntry(ctx context.Context, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, contentFilter *licenseContentFilter, oldParent util.FullPath, entry *filer.Entry, newParent util.FullPath, newName string, signatures []int32) error {

	if err := fs.moveSelfEntry(ctx, stream, contentFilter, oldParent, entry, newParent, newName, func() error {
		if entry.IsDirectory() {
			if err := fs.moveFolderSubEntries(ctx, stream, contentFilter, oldParent, entry, newParent, newName, signatures); err != nil {
				return err
			}
		}
		return nil
	}, signatures); err != nil {
		return fmt.Errorf("fail to move %s => %s: %v", oldParent.Child(entry.Name()), newParent.Child(newName), err)
	}

	return nil
}

func (fs *FilerServer) moveFolderSubEntries(ctx context.Context, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, contentFilter *licenseContentFilter, oldParent util.FullPath, entry *filer.Entry, newParent util.FullPath, newName string, signatures []int32) error {

	currentDirPath := oldParent.Child(entry.Name())
	newDirPath := newParent.Child(newName)

	glog.V(1).Infof("moving folder %s => %s", currentDirPath, newDirPath)

	lastFileName := ""
	includeLastFile := false
	for {

		entries, hasMore, err := fs.filer.ListDirectoryEntries(ctx, currentDirPath, lastFileName, includeLastFile, 1024, "", "", "")
		if err != nil {
			return err
		}

		// println("found", len(entries), "entries under", currentDirPath)

		for _, item := range entries {
			lastFileName = item.Name()
			// println("processing", lastFileName)
			err := fs.moveEntry(ctx, stream, contentFilter, currentDirPath, item, newDirPath, item.Name(), signatures)
			if err != nil {
				return err
			}
		}
		if !hasMore {
			break
		}
	}
	return nil
}

func (fs *FilerServer) moveSelfEntry(ctx context.Context, stream filer_pb.SeaweedFiler_StreamRenameEntryServer, contentFilter *licenseContentFilter, oldParent util.FullPath, entry *filer.Entry, newParent util.FullPath, newName string, moveFolderSubEntries func() error, signatures []int32) error {

	oldPath := util.FullPath(path.Clean(string(oldParent.Child(entry.Name()))))
	newPath := util.FullPath(path.Clean(string(newParent.Child(newName))))
	cleanNewDir, _ := newPath.DirAndName()

	glog.V(1).Infof("moving entry %s => %s", oldPath, newPath)

	if oldPath == newPath {
		glog.V(1).Infof("skip moving entry %s => %s", oldPath, newPath)
		return nil
	}

	// add to new directory
	newEntry := &filer.Entry{
		FullPath:        newPath,
		Attr:            entry.Attr,
		Chunks:          entry.GetChunks(),
		Extended:        entry.Extended,
		Content:         entry.Content,
		HardLinkCounter: entry.HardLinkCounter,
		HardLinkId:      entry.HardLinkId,
		Remote:          entry.Remote,
		Quota:           entry.Quota,
	}
	if createErr := fs.filer.CreateEntry(ctx, newEntry, false, false, signatures, false, fs.filer.MaxFilenameLength); createErr != nil {
		return createErr
	}
	if stream != nil {
		pbEntry := newEntry.ToProtoEntry()
		contentFilter.apply(cleanNewDir, pbEntry)
		if err := stream.Send(&filer_pb.StreamRenameEntryResponse{
			Directory: string(oldParent),
			EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{
					Name: entry.Name(),
				},
				NewEntry:           pbEntry,
				DeleteChunks:       false,
				NewParentPath:      cleanNewDir,
				IsFromOtherCluster: false,
				Signatures:         nil,
			},
			TsNs: time.Now().UnixNano(),
		}); err != nil {
			return err
		}
	}

	if moveFolderSubEntries != nil {
		if moveChildrenErr := moveFolderSubEntries(); moveChildrenErr != nil {
			return moveChildrenErr
		}
	}

	// delete old entry
	ctx = context.WithValue(ctx, "OP", "MV")
	deleteErr := fs.filer.DeleteEntryMetaAndData(ctx, oldPath, false, false, false, false, signatures, 0)
	if deleteErr != nil {
		return deleteErr
	}
	if stream != nil {
		if err := stream.Send(&filer_pb.StreamRenameEntryResponse{
			Directory: string(oldParent),
			EventNotification: &filer_pb.EventNotification{
				OldEntry: &filer_pb.Entry{
					Name: entry.Name(),
				},
				NewEntry:           nil,
				DeleteChunks:       false,
				NewParentPath:      "",
				IsFromOtherCluster: false,
				Signatures:         nil,
			},
			TsNs: time.Now().UnixNano(),
		}); err != nil {
			return err
		}
	}

	return nil

}
