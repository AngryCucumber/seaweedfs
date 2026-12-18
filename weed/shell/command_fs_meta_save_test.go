package shell

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type stubMetaSaveFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (s *stubMetaSaveFiler) ListEntries(*filer_pb.ListEntriesRequest, filer_pb.SeaweedFiler_ListEntriesServer) error {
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
