package filer

import (
	"fmt"
	"path"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (f *Filer) CanRename(source, target util.FullPath, oldName string) error {
	sourcePath := util.FullPath(path.Clean(string(source.Child(oldName))))
	targetPath := util.FullPath(path.Clean(string(target)))
	if sourcePath == "/" {
		return fmt.Errorf("mv: can not move root directory")
	}
	if targetPath == sourcePath || strings.HasPrefix(string(targetPath), string(sourcePath)+"/") {
		return fmt.Errorf("mv: can not move directory to a subdirectory of itself")
	}
	if f.DirBucketsPath != "" {
		bucketsPath := strings.TrimRight(path.Clean(f.DirBucketsPath), "/")
		if bucketsPath != "" && (string(sourcePath) == bucketsPath || strings.HasPrefix(bucketsPath, string(sourcePath)+"/")) {
			return fmt.Errorf("can not move buckets directory %s", f.DirBucketsPath)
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
