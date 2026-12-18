package filer

import (
	"fmt"
	"path"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (f *Filer) CanRename(source, target util.FullPath, oldName string) error {
	if !strings.HasPrefix(string(source), "/") || !strings.HasPrefix(string(target), "/") {
		return fmt.Errorf("mv: paths must be absolute")
	}
	return f.canRenamePaths(util.FullPath(path.Clean(string(source.Child(oldName)))), util.FullPath(path.Clean(string(target))), false)
}

// CanRenameEntry validates a rename using both source and destination entry
// names so path separators, relative paths, or ".." segments in newName cannot
// bypass bucket isolation, root protection, or self-subdirectory checks.
func (f *Filer) CanRenameEntry(source util.FullPath, oldName string, target util.FullPath, newName string) error {
	if !strings.HasPrefix(string(source), "/") || !strings.HasPrefix(string(target), "/") {
		return fmt.Errorf("mv: paths must be absolute")
	}
	sourcePath := util.FullPath(path.Clean(string(source.Child(oldName))))
	targetFull := util.FullPath(path.Clean(string(target.Child(newName))))
	if targetFull == "/" {
		return fmt.Errorf("mv: can not move to root directory")
	}
	return f.canRenamePaths(sourcePath, targetFull, true)
}

func (f *Filer) canRenamePaths(sourcePath, targetPath util.FullPath, targetIsFull bool) error {
	if !strings.HasPrefix(string(sourcePath), "/") || !strings.HasPrefix(string(targetPath), "/") {
		return fmt.Errorf("mv: paths must be absolute")
	}
	if sourcePath == "/" {
		return fmt.Errorf("mv: can not move root directory")
	}
	checkDir := targetPath
	if targetIsFull {
		if targetPath == "/" {
			return fmt.Errorf("mv: can not move to root directory")
		}
		dir, _ := targetPath.DirAndName()
		checkDir = util.FullPath(dir)
	}
	if checkDir == sourcePath || strings.HasPrefix(string(checkDir), string(sourcePath)+"/") {
		return fmt.Errorf("mv: can not move directory to a subdirectory of itself")
	}
	if f.DirBucketsPath != "" {
		bucketsPath := strings.TrimRight(path.Clean(f.DirBucketsPath), "/")
		if bucketsPath != "" {
			if string(sourcePath) == bucketsPath || strings.HasPrefix(bucketsPath, string(sourcePath)+"/") {
				return fmt.Errorf("can not move buckets directory %s", f.DirBucketsPath)
			}
			if string(targetPath) == bucketsPath {
				return fmt.Errorf("can not move onto buckets directory %s", f.DirBucketsPath)
			}
		}
	}

	sourceBucket := f.DetectBucket(sourcePath)
	targetBucket := f.DetectBucket(targetPath)
	if sourceBucket != targetBucket {
		return fmt.Errorf("can not move across collection %s => %s", sourceBucket, targetBucket)
	}

	return nil
}

func (f *Filer) DetectBucket(source util.FullPath) (bucket string) {
	if f.DirBucketsPath == "" {
		return ""
	}
	bucketsPath := strings.TrimRight(path.Clean(f.DirBucketsPath), "/")
	if bucketsPath == "" {
		return ""
	}
	cleanSource := path.Clean(string(source))
	if strings.HasPrefix(cleanSource, bucketsPath+"/") {
		bucketAndObjectKey := cleanSource[len(bucketsPath)+1:]
		t := strings.Index(bucketAndObjectKey, "/")
		if t < 0 {
			bucket = bucketAndObjectKey
		}
		if t > 0 {
			bucket = bucketAndObjectKey[:t]
		}
	}
	return bucket
}
