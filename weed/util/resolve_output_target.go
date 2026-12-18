package util

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
)

// ResolveOutputTarget resolves a CLI output path for safe atomic writes so
// failed or license-denied reads never truncate or destroy an existing file.
//   - Existing regular files and non-existent paths under an existing parent
//     directory return useTemp=true (write sibling temp file + os.Rename).
//   - Existing symlinks to regular files resolve via filepath.EvalSymlinks so
//     the symlink itself is preserved.
//   - Non-regular targets (/dev/null, FIFOs, directories, trailing slash)
//     return useTemp=false so callers open targetPath directly.
//   - Broken/looping symlinks and paths with missing parent components return
//     an explicit error without creating or clobbering any file or symlink.
func ResolveOutputTarget(fileName string) (targetPath string, useTemp bool, err error) {
	if fileName == "" {
		return "", false, &os.PathError{Op: "resolve", Path: fileName, Err: os.ErrInvalid}
	}
	if strings.HasSuffix(fileName, string(os.PathSeparator)) {
		return fileName, false, nil
	}
	lfi, lerr := os.Lstat(fileName)
	if lerr != nil {
		if !errors.Is(lerr, os.ErrNotExist) {
			return "", false, lerr
		}
		parent := rawParentDir(fileName)
		if _, err := os.Stat(parent); err != nil {
			return "", false, err
		}
		return fileName, true, nil
	}
	if lfi.Mode().IsRegular() {
		return fileName, true, nil
	}
	if lfi.Mode()&os.ModeSymlink != 0 {
		realPath, evalErr := filepath.EvalSymlinks(fileName)
		if evalErr != nil {
			return "", false, evalErr
		}
		fi, statErr := os.Stat(realPath)
		if statErr != nil {
			return "", false, statErr
		}
		return realPath, fi.Mode().IsRegular(), nil
	}
	return fileName, false, nil
}

// OutputTempDir returns the parent directory of targetPath without lexically
// collapsing ".." across symlinks.
func OutputTempDir(targetPath string) string {
	return rawParentDir(targetPath)
}

func rawParentDir(p string) string {
	idx := strings.LastIndexByte(p, os.PathSeparator)
	if idx < 0 {
		return "."
	}
	if idx == 0 {
		return string(os.PathSeparator)
	}
	return p[:idx]
}
