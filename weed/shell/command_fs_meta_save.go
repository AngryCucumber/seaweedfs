package shell

import (
	"flag"
	"fmt"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	Commands = append(Commands, &commandFsMetaSave{})
}

type commandFsMetaSave struct {
}

func (c *commandFsMetaSave) Name() string {
	return "fs.meta.save"
}

func (c *commandFsMetaSave) Help() string {
	return `save all directory and file meta data to a local file for metadata backup.

	fs.meta.save /               # save from the root
	fs.meta.save -v -o t.meta /  # save from the root, output to t.meta file.
	fs.meta.save /path/to/save   # save from the directory /path/to/save
	fs.meta.save .               # save from current directory
	fs.meta.save                 # save from current directory

	The meta data will be saved into a local <filer_host>-<port>-<time>.meta file.
	These meta data can be later loaded by fs.meta.load command

`
}

func (c *commandFsMetaSave) HasTag(CommandTag) bool {
	return false
}

func (c *commandFsMetaSave) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	fsMetaSaveCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	verbose := fsMetaSaveCommand.Bool("v", false, "print out each processed files")
	outputFileName := fsMetaSaveCommand.String("o", "", "output the meta data to this file")
	isObfuscate := fsMetaSaveCommand.Bool("obfuscate", false, "obfuscate the file names")
	// chunksFileName := fsMetaSaveCommand.String("chunks", "", "output all the chunks to this file")
	if err = fsMetaSaveCommand.Parse(args); err != nil {
		return err
	}

	path, parseErr := commandEnv.parseUrl(findInputDirectory(fsMetaSaveCommand.Args()))
	if parseErr != nil {
		return parseErr
	}

	fileName := *outputFileName
	if fileName == "" {
		t := time.Now()
		fileName = fmt.Sprintf("%s-%4d%02d%02d-%02d%02d%02d.meta",
			commandEnv.option.FilerAddress.ToHttpAddress(), t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second())
	}

	// For regular files (or paths not yet created), write to a sibling temp
	// file and atomically rename on success so a failed/hidden dump never
	// clobbers an existing -o backup. Symlinks are resolved to their target so
	// the symlink itself is preserved; non-regular targets (e.g. /dev/null or
	// FIFOs) are opened directly without temp files or rename.
	targetPath, useTemp := resolveMetaSaveTarget(fileName)
	var dst *os.File
	var tmpFileName string
	var openErr error
	if useTemp {
		dst, openErr = os.CreateTemp(filepath.Dir(targetPath), ".fs-meta-save-*.tmp")
		if openErr != nil {
			return fmt.Errorf("failed to create temp file for %s: %v", targetPath, openErr)
		}
		tmpFileName = dst.Name()
	} else {
		dst, openErr = os.OpenFile(targetPath, os.O_WRONLY, 0)
		if openErr != nil {
			return fmt.Errorf("failed to open output %s: %v", targetPath, openErr)
		}
	}
	keepTmp := !useTemp
	defer func() {
		if dst != nil {
			_ = dst.Close()
		}
		if !keepTmp && tmpFileName != "" {
			_ = os.Remove(tmpFileName)
		}
	}()

	var cipherKey util.CipherKey
	if *isObfuscate {
		cipherKey = util.GenCipherKey()
	}

	// An entry whose inline content the license hides cannot be saved
	// faithfully, so the dump is discarded.
	var hiddenOnce sync.Once
	var hiddenErr error

	err = doTraverseBfsAndSaving(commandEnv, writer, path, *verbose, func(entry *filer_pb.FullEntry, outputChan chan interface{}) (err error) {
		if entry.Entry.ContentHidden {
			hiddenOnce.Do(func() {
				hiddenErr = fmt.Errorf("%s: %w", util.NewFullPath(entry.Dir, entry.Entry.Name), filer_pb.ErrContentHidden)
			})
			return nil
		}
		if !entry.Entry.IsDirectory {
			ext := filepath.Ext(entry.Entry.Name)
			if encrypted, encErr := util.Encrypt([]byte(entry.Entry.Name), cipherKey); encErr == nil {
				entry.Entry.Name = util.Base64Encode(encrypted)[:len(entry.Entry.Name)] + ext
				entry.Entry.Name = strings.ReplaceAll(entry.Entry.Name, "/", "x")
			}
		}
		bytes, err := proto.Marshal(entry)
		if err != nil {
			fmt.Fprintf(writer, "marshall error: %v\n", err)
			return
		}

		outputChan <- bytes
		return nil
	}, func(outputChan chan interface{}) {
		sizeBuf := make([]byte, 4)
		for item := range outputChan {
			b := item.([]byte)
			util.Uint32toBytes(sizeBuf, uint32(len(b)))
			dst.Write(sizeBuf)
			dst.Write(b)
		}
	})

	if err == nil && hiddenErr != nil {
		err = hiddenErr
	}
	if err == nil {
		if closeErr := dst.Close(); closeErr != nil {
			dst = nil
			return closeErr
		}
		dst = nil
		if useTemp {
			if chmodErr := os.Chmod(tmpFileName, 0644); chmodErr != nil {
				return chmodErr
			}
			if renameErr := os.Rename(tmpFileName, targetPath); renameErr != nil {
				return renameErr
			}
			keepTmp = true
		}
		fmt.Fprintf(writer, "meta data for http://%s%s is saved to %s\n", commandEnv.option.FilerAddress.ToHttpAddress(), path, fileName)
	}

	return err

}

func resolveMetaSaveTarget(fileName string) (targetPath string, useTemp bool) {
	if lfi, lerr := os.Lstat(fileName); lerr == nil && lfi.Mode()&os.ModeSymlink != 0 {
		if realPath, evalErr := filepath.EvalSymlinks(fileName); evalErr == nil {
			if fi, statErr := os.Stat(realPath); statErr == nil && !fi.Mode().IsRegular() {
				return realPath, false
			}
			return realPath, true
		}
		// Dangling symlink: resolve its link target so atomic rename creates the
		// target file while preserving the symlink itself.
		if linkDst, rerr := os.Readlink(fileName); rerr == nil {
			if !filepath.IsAbs(linkDst) {
				linkDst = filepath.Join(filepath.Dir(fileName), linkDst)
			}
			return filepath.Clean(linkDst), true
		}
		return fileName, false
	}
	if fi, statErr := os.Stat(fileName); statErr == nil && !fi.Mode().IsRegular() {
		return fileName, false
	}
	return fileName, true
}

func doTraverseBfsAndSaving(filerClient filer_pb.FilerClient, writer io.Writer, path string, verbose bool, genFn func(entry *filer_pb.FullEntry, outputChan chan interface{}) error, saveFn func(outputChan chan interface{})) error {

	var wg sync.WaitGroup
	wg.Add(1)
	outputChan := make(chan interface{}, 1024)
	go func() {
		saveFn(outputChan)
		wg.Done()
	}()

	var dirCount, fileCount uint64

	err := filer_pb.TraverseBfs(filerClient, util.FullPath(path), func(parentPath util.FullPath, entry *filer_pb.Entry) {

		if strings.HasPrefix(string(parentPath), filer.SystemLogDir) {
			return
		}

		protoMessage := &filer_pb.FullEntry{
			Dir:   string(parentPath),
			Entry: entry,
		}

		if err := genFn(protoMessage, outputChan); err != nil {
			fmt.Fprintf(writer, "marshall error: %v\n", err)
			return
		}

		if entry.IsDirectory {
			atomic.AddUint64(&dirCount, 1)
		} else {
			atomic.AddUint64(&fileCount, 1)
		}

		if verbose {
			println(parentPath.Child(entry.Name))
		}

	})

	close(outputChan)

	wg.Wait()

	if err == nil && writer != nil {
		fmt.Fprintf(writer, "total %d directories, %d files\n", dirCount, fileCount)
	}
	return err
}
