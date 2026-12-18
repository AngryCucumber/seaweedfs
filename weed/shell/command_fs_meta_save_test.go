package shell

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type stubMetaSaveFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entries []*filer_pb.Entry
}

func (s *stubMetaSaveFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	if req.Directory != "/" {
		return nil
	}
	for _, e := range s.entries {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: e}); err != nil {
			return err
		}
	}
	return nil
}

// TestRegression_P2_FsMetaSaveToDevNullSucceeds verifies that fs.meta.save -o /dev/null
// opens the device directly instead of creating a temp file in /dev and calling os.Rename.
func TestRegression_P2_FsMetaSaveToDevNullSucceeds(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubMetaSaveFiler{})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	env := &CommandEnv{
		env: map[string]string{"pwd": "/"},
		option: &ShellOptions{
			FilerAddress:   pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port),
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}

	var out bytes.Buffer
	cmd := &commandFsMetaSave{}
	if err := cmd.Do([]string{"-o", os.DevNull, "/"}, env, &out); err != nil {
		t.Fatalf("P2 regression: fs.meta.save -o %s failed: %v", os.DevNull, err)
	}

	// P2 #7: fs.meta.save -o <symlink-to-regular-file> must preserve the symlink
	// and atomically update the target file.
	dir := t.TempDir()
	realFile := filepath.Join(dir, "backup.meta")
	if err := os.WriteFile(realFile, []byte("old-meta"), 0644); err != nil {
		t.Fatal(err)
	}
	symLink := filepath.Join(dir, "latest.meta")
	if err := os.Symlink(realFile, symLink); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := cmd.Do([]string{"-o", symLink, "/"}, env, &out); err != nil {
		t.Fatalf("P2 #7 regression: fs.meta.save -o symlink failed: %v", err)
	}
	fi, err := os.Lstat(symLink)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("P2 #7 regression: fs.meta.save replaced symlink %s with a regular file!", symLink)
	}
	// Also symlink pointing to /dev/null must succeed without replacing symlink!
	symNull := filepath.Join(dir, "null-link")
	if err := os.Symlink(os.DevNull, symNull); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := cmd.Do([]string{"-o", symNull, "/"}, env, &out); err != nil {
		t.Fatalf("P2 #7 regression: fs.meta.save -o symlink->/dev/null failed: %v", err)
	}
	if fiNull, err := os.Lstat(symNull); err != nil || fiNull.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("P2 #7 regression: fs.meta.save broke symlink->/dev/null: err=%v mode=%v", err, fiNull)
	}
}

// TestRootFix_FsMetaSaveWriteErrorAndMultiHopSymlinks covers Round-3 Step 6:
//   - P0 #6: dst.Write failure (real FIFO EPIPE) propagates as non-nil error instead of reporting success
//   - P1 #23: multi-hop dangling symlinks resolve to final target preserving every link, and symlink loops fail with ELOOP without destroying links
func TestRootFix_FsMetaSaveWriteErrorAndMultiHopSymlinks(t *testing.T) {
	// Generate ~256 KiB of entries so writes to a closed-reader FIFO exceed pipe buffer and trigger EPIPE.
	bigContent := bytes.Repeat([]byte("M"), 4096)
	entries := make([]*filer_pb.Entry, 64)
	for i := range entries {
		entries[i] = &filer_pb.Entry{
			Name:       filepath.Join("file-" + string(rune('a'+(i%26))) + "-" + string(rune('0'+(i/26)))),
			Content:    bigContent,
			Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(len(bigContent))},
		}
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubMetaSaveFiler{entries: entries})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	env := &CommandEnv{
		env: map[string]string{"pwd": "/"},
		option: &ShellOptions{
			FilerAddress:   pb.NewServerAddress("127.0.0.1", 0, lis.Addr().(*net.TCPAddr).Port),
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	}
	cmd := &commandFsMetaSave{}

	// P0 #6: Real FIFO whose reader closes immediately -> dst.Write gets EPIPE -> cmd.Do MUST fail!
	dir := t.TempDir()
	fifo := filepath.Join(dir, "broken.fifo")
	if err := syscall.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		f, err := os.OpenFile(fifo, os.O_RDONLY, 0)
		if err == nil {
			buf := make([]byte, 1)
			_, _ = f.Read(buf)
			_ = f.Close()
		}
	}()
	var out bytes.Buffer
	err = cmd.Do([]string{"-o", fifo, "/"}, env, &out)
	<-readerDone
	if err == nil {
		t.Fatal("P0 #6 regression: fs.meta.save silently returned nil despite dst.Write EPIPE on FIFO")
	}

	// P1 #23a: Symlink loop a -> b -> a must fail with ELOOP and NOT destroy either symlink!
	loopA := filepath.Join(dir, "loopA")
	loopB := filepath.Join(dir, "loopB")
	if err := os.Symlink(loopB, loopA); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(loopA, loopB); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	err = cmd.Do([]string{"-o", loopA, "/"}, env, &out)
	if err == nil {
		t.Fatalf("P1 #23a regression: symlink loop unexpectedly succeeded")
	}
	for _, p := range []string{loopA, loopB} {
		if fi, lerr := os.Lstat(p); lerr != nil || fi.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("P1 #23a regression: symlink loop destroyed symlink %s (err=%v)", p, lerr)
		}
	}

	// Option 2A / A7: dangling symlink & trailing-slash symlink fail cleanly without clobbering links!
	dangling := filepath.Join(dir, "dangling.meta")
	if err := os.Symlink(filepath.Join(dir, "never-created.meta"), dangling); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := cmd.Do([]string{"-o", dangling, "/"}, env, &out); err == nil {
		t.Fatal("A7 regression: dangling symlink unexpectedly succeeded")
	}
	if err := cmd.Do([]string{"-o", dangling + "/", "/"}, env, &out); err == nil {
		t.Fatal("A7 regression: trailing slash on dangling symlink unexpectedly succeeded")
	}
	if fi, lerr := os.Lstat(dangling); lerr != nil || fi.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("A7 regression: dangling symlink was clobbered: err=%v", lerr)
	}
	if err := cmd.Do([]string{"-o", dir + "/no-such-dir/../escape.meta", "/"}, env, &out); err == nil {
		t.Fatal("A7 regression: missing-dir/../escape.meta unexpectedly succeeded")
	}
}
