package command

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// downloadMaster locates volume 3 on a test volume server.
type downloadMaster struct {
	master_pb.UnimplementedSeaweedServer
	volume string
}

func (m *downloadMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{}
	for _, id := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{
			VolumeOrFileId: id, Locations: []*master_pb.Location{{Url: m.volume, PublicUrl: m.volume}}})
	}
	return resp, nil
}

// weed download refuses a read the license denies before it creates or
// truncates the output file, instead of saving the 403 body as the file
// (plan 8.23, review).
func TestDownloadStopsOnLicenseDenied(t *testing.T) {
	util_http.InitGlobalHttpClient()
	var denied atomic.Bool
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if denied.Load() {
			w.Header().Set(license.ReasonHeader, "EXPIRED")
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"error":"license_denied","reason":"EXPIRED"}`))
			return
		}
		w.Header().Set("Content-Disposition", `inline; filename="a.txt"`)
		w.Write([]byte("hello"))
	}))
	t.Cleanup(volume.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	master_pb.RegisterSeaweedServer(server, &downloadMaster{volume: strings.TrimPrefix(volume.URL, "http://")})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	master := pb.NewServerAddress("127.0.0.1", 1, listener.Addr().(*net.TCPAddr).Port)
	masterFn := func(context.Context) pb.ServerAddress { return master }
	dial := grpc.WithTransportCredentials(insecure.NewCredentials())
	dir := t.TempDir()
	saved := filepath.Join(dir, "a.txt")

	if err := downloadToFile(masterFn, dial, "3,01637037d6", dir); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(saved); string(b) != "hello" {
		t.Fatalf("downloaded %q", b)
	}
	if err := os.WriteFile(saved, []byte("kept"), 0644); err != nil {
		t.Fatal(err)
	}
	denied.Store(true)
	if err := downloadToFile(masterFn, dial, "3,01637037d6", dir); !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("denied download: %v", err)
	}
	if b, _ := os.ReadFile(saved); string(b) != "kept" {
		t.Fatalf("the file is %q after a denied download", b)
	}
	// The 403 has no Content-Disposition, so upstream saved its body under
	// the file id.
	if b, err := os.ReadFile(filepath.Join(dir, "3,01637037d6")); err == nil {
		t.Fatalf("a denied download saved %q", b)
	}
	if _, _, err := fetchContent(masterFn, dial, "3,01637037d6"); !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("denied part of a file list: %v", err)
	}
}
