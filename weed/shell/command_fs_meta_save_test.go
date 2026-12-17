package shell

import (
	"bytes"
	"net"
	"os"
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
}
