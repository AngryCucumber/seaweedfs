package util

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

// ResolveOutputTarget resolves a CLI output path for safe atomic writes.
//   - Regular files (or non-existent targets) return useTemp=true so callers
//     write to a sibling temp file and atomically os.Rename onto targetPath.
//   - Existing non-regular targets (e.g. /dev/null, FIFOs, sockets, dirs)
//     return useTemp=false so callers open targetPath directly.
//   - Symlinks (including multi-hop dangling symlink chains and symlinked
//     parent directories) are resolved up to maxSymlinkHops so os.Rename
//     creates or replaces the final target while preserving every symlink in
//     the chain; symlink loops and permission errors return an explicit error.
func ResolveOutputTarget(fileName string) (targetPath string, useTemp bool, err error) {
	const maxSymlinkHops = 40
	if realPath, evalErr := filepath.EvalSymlinks(fileName); evalErr == nil {
		fi, statErr := os.Stat(realPath)
		if statErr != nil {
			return "", false, statErr
		}
		return realPath, fi.Mode().IsRegular(), nil
	} else if !errors.Is(evalErr, os.ErrNotExist) {
		return "", false, evalErr
	}

	cur := fileName
	for hops := 0; hops < maxSymlinkHops; hops++ {
		dir := filepath.Dir(cur)
		base := filepath.Base(cur)
		if realDir, dirErr := filepath.EvalSymlinks(dir); dirErr == nil {
			cur = filepath.Join(realDir, base)
		} else if !errors.Is(dirErr, os.ErrNotExist) {
			return "", false, dirErr
		}
		lfi, lerr := os.Lstat(cur)
		if lerr != nil {
			if errors.Is(lerr, os.ErrNotExist) {
				return filepath.Clean(cur), true, nil
			}
			return "", false, lerr
		}
		if lfi.Mode()&os.ModeSymlink == 0 {
			return filepath.Clean(cur), lfi.Mode().IsRegular(), nil
		}
		linkDst, rerr := os.Readlink(cur)
		if rerr != nil {
			return "", false, rerr
		}
		if !filepath.IsAbs(linkDst) {
			linkDst = filepath.Join(filepath.Dir(cur), linkDst)
		}
		cur = filepath.Clean(linkDst)
	}
	return "", false, &os.PathError{Op: "resolve", Path: fileName, Err: syscall.ELOOP}
}
