package azuresink

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-storage-blob-go/azblob"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// azuriteKey is the well-known key of Azurite's devstoreaccount1.
const azuriteKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

// sourceFiler locates volume 3 on a volume server that serves one needle or
// denies it as a volume server without a valid license does.
type sourceFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volume *httptest.Server
}

func (s *sourceFiler) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	host := strings.TrimPrefix(s.volume.URL, "http://")
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{"3": {Locations: []*filer_pb.Location{{Url: host}}}}}, nil
}

// The blob of an entry is created at the first byte read: a read the
// license denies leaves the stored blob as it was, and the event can be
// replayed (plan 8.23, review item A). Runs against Azurite when
// SEAWEEDFS_AZURITE_BLOB_URL is set, e.g. http://127.0.0.1:10000/devstoreaccount1.
func TestAzureSinkKeepsBlobWhenLicenseDenies(t *testing.T) {
	endpoint := os.Getenv("SEAWEEDFS_AZURITE_BLOB_URL")
	if endpoint == "" {
		t.Skip("SEAWEEDFS_AZURITE_BLOB_URL is not set")
	}
	util_http.InitGlobalHttpClient()
	var denied atomic.Bool
	var data atomic.Value
	data.Store([]byte("hello"))
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if denied.Load() {
			w.Header().Set(license.ReasonHeader, "EXPIRED")
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"error":"license_denied","reason":"EXPIRED"}`))
			return
		}
		w.Write(data.Load().([]byte))
	}))
	t.Cleanup(volume.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &sourceFiler{volume: volume})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	src := &source.FilerSource{}
	if err := src.DoInitialize("", listener.Addr().String(), "/", false); err != nil {
		t.Fatal(err)
	}

	credential, err := azblob.NewSharedKeyCredential("devstoreaccount1", azuriteKey)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(endpoint)
	container := "license-" + time.Now().Format("150405")
	containerURL := azblob.NewServiceURL(*u, azblob.NewPipeline(credential, azblob.PipelineOptions{})).NewContainerURL(container)
	ctx := context.Background()
	if _, err := containerURL.Create(ctx, azblob.Metadata{}, azblob.PublicAccessNone); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { containerURL.Delete(ctx, azblob.ContainerAccessConditions{}) })
	g := &AzureSink{containerURL: containerURL, container: container, filerSource: src}
	read := func(key string) string {
		t.Helper()
		resp, err := containerURL.NewBlobURL(key).Download(ctx, 0, 0, azblob.BlobAccessConditions{}, false, azblob.ClientProvidedKeyOptions{})
		if err != nil {
			t.Fatalf("download %s: %v", key, err)
		}
		var b bytes.Buffer
		body := resp.Body(azblob.RetryReaderOptions{})
		defer body.Close()
		b.ReadFrom(body)
		return b.String()
	}
	entry := func(size int, mtime int64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(size), Mtime: mtime},
			Chunks: []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: uint64(size)}}}
	}

	if err := g.CreateEntry("/d/a", entry(5, 0), nil); err != nil {
		t.Fatal(err)
	}
	if got := read("d/a"); got != "hello" {
		t.Fatalf("first copy %q", got)
	}
	denied.Store(true)
	if err := g.CreateEntry("/d/a", entry(5, 0), nil); !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("denied read: %v", err)
	}
	if got := read("d/a"); got != "hello" {
		t.Fatalf("the blob is %q after a denied read", got)
	}
	denied.Store(false)
	data.Store([]byte("world"))
	if err := g.CreateEntry("/d/a", entry(5, 0), nil); err != nil {
		t.Fatal(err)
	}
	if got := read("d/a"); got != "world" {
		t.Fatalf("after the replay %q", got)
	}
	// An entry older than the blob is not written over. (Upstream means to
	// skip it, but azblob returns the 412 as an error with a nil response,
	// so the copy fails instead; that is unchanged here.)
	if err := g.CreateEntry("/d/a", entry(5, time.Now().Add(-time.Hour).Unix()), nil); err == nil {
		t.Log("an older entry was skipped")
	}
	if got := read("d/a"); got != "world" {
		t.Fatalf("an older entry replaced the blob: %q", got)
	}
	// An empty file still gets a blob.
	if err := g.CreateEntry("/d/empty", &filer_pb.Entry{Name: "empty", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}, nil); err != nil {
		t.Fatal(err)
	}
	if got := read("d/empty"); got != "" {
		t.Fatalf("empty blob %q", got)
	}
}
