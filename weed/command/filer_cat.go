package command

import (
	"context"
	"fmt"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	filerCat FilerCatOptions
)

type FilerCatOptions struct {
	grpcDialOption grpc.DialOption
	filerAddress   pb.ServerAddress
	filerClient    filer_pb.SeaweedFilerClient
	output         *string
}

func (fco *FilerCatOptions) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return func(fileId string) (targetUrls []string, err error) {
		vid := filer.VolumeId(fileId)
		resp, err := fco.filerClient.LookupVolume(context.Background(), &filer_pb.LookupVolumeRequest{
			VolumeIds: []string{vid},
		})
		if err != nil {
			return nil, err
		}
		locations := resp.LocationsMap[vid]
		for _, loc := range locations.Locations {
			targetUrls = append(targetUrls, fmt.Sprintf("http://%s/%s", loc.Url, fileId))
		}
		return
	}
}

func init() {
	cmdFilerCat.Run = runFilerCat // break init cycle
	filerCat.output = cmdFilerCat.Flag.String("o", "", "write to file instead of stdout")
}

var cmdFilerCat = &Command{
	UsageLine: "filer.cat [-o <file>] http://localhost:8888/path/to/file",
	Short:     "copy one file to local",
	Long: `read one file to stdout or write to a file

`,
}

func runFilerCat(cmd *Command, args []string) bool {

	util.LoadSecurityConfiguration()

	if len(args) == 0 {
		return false
	}
	filerSource := args[len(args)-1]

	filerUrl, err := url.Parse(filerSource)
	if err != nil {
		fmt.Printf("The last argument should be a URL on filer: %v\n", err)
		return false
	}
	urlPath := filerUrl.Path
	if strings.HasSuffix(urlPath, "/") {
		fmt.Printf("The last argument should be a file: %v\n", err)
		return false
	}

	filerCat.filerAddress = pb.ServerAddress(filerUrl.Host)
	filerCat.grpcDialOption = security.LoadClientTLS(util.GetViper(), "grpc.client")

	dir, name := util.FullPath(urlPath).DirAndName()

	var outFile *os.File
	var tmpPath string
	var targetPath string
	openWriter := func() (io.Writer, error) {
		if *filerCat.output == "" {
			return os.Stdout, nil
		}
		if outFile != nil {
			return outFile, nil
		}
		fmt.Printf("saving %s to %s\n", filerSource, *filerCat.output)
		var useTemp bool
		targetPath, useTemp = resolveFilerCatTarget(*filerCat.output)
		if !useTemp {
			// Non-regular targets (e.g. /dev/null or FIFOs) are opened directly
			// without sibling temp files or os.Rename.
			f, err := os.OpenFile(targetPath, os.O_WRONLY, 0)
			if err != nil {
				return nil, fmt.Errorf("open output %s: %w", targetPath, err)
			}
			outFile = f
			return f, nil
		}
		f, err := os.CreateTemp(filepath.Dir(targetPath), ".filer-cat-*.tmp")
		if err != nil {
			return nil, fmt.Errorf("open temp file for %s: %w", targetPath, err)
		}
		outFile = f
		tmpPath = f.Name()
		return f, nil
	}

	err = pb.WithFilerClient(false, util.RandomInt32(), filerCat.filerAddress, filerCat.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {

		request := &filer_pb.LookupDirectoryEntryRequest{
			Name:      name,
			Directory: dir,
		}
		respLookupEntry, err := filer_pb.LookupEntry(client, request)
		if err != nil {
			return err
		}

		if respLookupEntry.Entry.ContentHidden {
			return filer_pb.ErrContentHidden
		}
		writer, err := openWriter()
		if err != nil {
			return err
		}
		if len(respLookupEntry.Entry.Content) > 0 {
			_, err = writer.Write(respLookupEntry.Entry.Content)
			return err
		}

		filerCat.filerClient = client

		return filer.StreamContent(&filerCat, writer, respLookupEntry.Entry.GetChunks(), 0, int64(filer.FileSize(respLookupEntry.Entry)))

	})
	if outFile != nil {
		closeErr := outFile.Close()
		if err == nil {
			err = closeErr
		}
		if tmpPath != "" {
			if err == nil {
				if chmodErr := os.Chmod(tmpPath, 0644); chmodErr == nil {
					err = os.Rename(tmpPath, targetPath)
				} else {
					err = chmodErr
				}
			}
			if err != nil {
				_ = os.Remove(tmpPath)
			}
		}
	}
	if err != nil {
		// Fail loudly, e.g. on license: CONTENT_HIDDEN, instead of
		// leaving an empty or partial output that looks complete.
		fmt.Fprintf(os.Stderr, "read %s: %v\n", filerSource, err)
		os.Exit(1)
	}

	return true
}

func resolveFilerCatTarget(fileName string) (targetPath string, useTemp bool) {
	if lfi, lerr := os.Lstat(fileName); lerr == nil && lfi.Mode()&os.ModeSymlink != 0 {
		if realPath, evalErr := filepath.EvalSymlinks(fileName); evalErr == nil {
			if fi, statErr := os.Stat(realPath); statErr == nil && !fi.Mode().IsRegular() {
				return realPath, false
			}
			return realPath, true
		}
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
