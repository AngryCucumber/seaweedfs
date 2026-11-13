package replication_test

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
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/filersink"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/localsink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// licenseCluster is a source cluster for the sinks: a filer that locates
// volume 3 and holds no entries (it also stands for the target filer of the
// filer sink), and a volume server that serves one needle or denies it the
// way a volume server without a valid license does.
type licenseCluster struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volume  *httptest.Server
	mode    atomic.Value // "ok", "denied" or "unauthorized"
	data    []byte
	grpcURL string
}

func (c *licenseCluster) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	host := strings.TrimPrefix(c.volume.URL, "http://")
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{
		"3": {Locations: []*filer_pb.Location{{Url: host, PublicUrl: host}}},
	}}, nil
}

func (c *licenseCluster) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, filer_pb.ErrNotFound
}

func startLicenseCluster(t *testing.T) *licenseCluster {
	t.Helper()
	util_http.InitGlobalHttpClient()
	c := &licenseCluster{data: []byte("world")}
	c.mode.Store("ok")
	c.volume = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch c.mode.Load().(string) {
		case "denied":
			w.Header().Set(license.ReasonHeader, "EXPIRED")
			w.WriteHeader(http.StatusForbidden)
			w.Write([]byte(`{"error":"license_denied","reason":"EXPIRED"}`))
		case "unauthorized":
			w.WriteHeader(http.StatusUnauthorized)
		default:
			w.Write(c.data)
		}
	}))
	t.Cleanup(c.volume.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, c)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	c.grpcURL = listener.Addr().String()
	return c
}

func (c *licenseCluster) source(t *testing.T) *source.FilerSource {
	src := &source.FilerSource{}
	if err := src.DoInitialize("", c.grpcURL, "/", false); err != nil {
		t.Fatal(err)
	}
	return src
}

func chunkedEntry(size int) *filer_pb.Entry {
	return &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(size)},
		Chunks: []*filer_pb.FileChunk{{FileId: "3,01637037d6", Offset: 0, Size: uint64(size)}}}
}

// A read the license denies fails the copy and leaves the local copy as it
// was, so the event is replayed once reads are allowed; other client errors
// (below 499, but 404) are skipped as upstream does (plan 8.23, review item
// A).
func TestLocalSinkStopsOnLicenseDenied(t *testing.T) {
	c := startLicenseCluster(t)
	sink := &localsink.LocalSink{Dir: t.TempDir()}
	sink.SetSourceFiler(c.source(t))
	key := filepath.Join(sink.Dir, "d", "a")
	if err := os.MkdirAll(filepath.Dir(key), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, []byte("hello"), 0644); err != nil {
		t.Fatal(err)
	}
	content := func() string {
		b, err := os.ReadFile(key)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}

	c.mode.Store("denied")
	if err := sink.CreateEntry(key, chunkedEntry(5), nil); !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("denied read: %v", err)
	}
	if got := content(); got != "hello" {
		t.Fatalf("the backup is %q after a denied read", got)
	}
	if _, err := sink.UpdateEntry(key, chunkedEntry(5), "", chunkedEntry(5), false, nil); !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("denied update: %v", err)
	}
	if got := content(); got != "hello" {
		t.Fatalf("the backup is %q after a denied update", got)
	}

	// The replay after a renewal.
	c.mode.Store("ok")
	if err := sink.CreateEntry(key, chunkedEntry(5), nil); err != nil {
		t.Fatal(err)
	}
	if got := content(); got != "world" {
		t.Fatalf("after the replay %q", got)
	}

	// Another client error is skipped, as upstream.
	c.mode.Store("unauthorized")
	if err := sink.CreateEntry(key, chunkedEntry(5), nil); err != nil {
		t.Fatalf("unauthorized read: %v", err)
	}
	// An empty file is still created.
	empty := filepath.Join(sink.Dir, "d", "empty")
	if err := sink.CreateEntry(empty, &filer_pb.Entry{Name: "empty", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}, nil); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(empty); err != nil || fi.Size() != 0 {
		t.Fatalf("empty file %v %v", fi, err)
	}
}

// The filer sink neither stores the 403 body as the chunk nor skips the
// entry when the license denies the read (plan 8.23, review item A).
func TestFilerSinkStopsOnLicenseDenied(t *testing.T) {
	c := startLicenseCluster(t)
	sink := &filersink.FilerSink{}
	if err := sink.DoInitialize("", c.grpcURL, "/backup", "", "", 0, "", grpc.WithTransportCredentials(insecure.NewCredentials()), false); err != nil {
		t.Fatal(err)
	}
	sink.SetSourceFiler(c.source(t))
	c.mode.Store("denied")
	err := sink.CreateEntry("/backup/d/a", chunkedEntry(5), nil)
	if !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("denied read: %v", err)
	}
}

// partialCluster is a licenseCluster whose volume server denies the needle
// of one chunk at once and serves the other after a delay, as when the
// license ends while an entry is being copied; it also takes the uploads of
// the filer sink and records the entries the sink creates.
type partialCluster struct {
	licenseCluster
	uploads atomic.Int32
	created atomic.Int32
}

func (c *partialCluster) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	host := strings.TrimPrefix(c.volume.URL, "http://")
	return &filer_pb.AssignVolumeResponse{FileId: "9,01637037d6", Count: 1, Location: &filer_pb.Location{Url: host, PublicUrl: host}}, nil
}

func (c *partialCluster) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	c.created.Add(1)
	return &filer_pb.CreateEntryResponse{}, nil
}

func startPartialCluster(t *testing.T) *partialCluster {
	t.Helper()
	util_http.InitGlobalHttpClient()
	c := &partialCluster{}
	c.volume = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method != http.MethodGet:
			c.uploads.Add(1)
			w.WriteHeader(http.StatusCreated)
			w.Write([]byte(`{"size":5}`))
		case strings.Contains(r.URL.Path, "3,01"):
			w.Header().Set(license.ReasonHeader, "EXPIRED")
			w.WriteHeader(http.StatusForbidden)
		default:
			time.Sleep(200 * time.Millisecond)
			w.Write([]byte("world"))
		}
	}))
	t.Cleanup(c.volume.Close)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, c)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	c.grpcURL = listener.Addr().String()
	return c
}

// A chunk copied after another chunk of the entry was denied does not
// clear the denial: the entry is not created without the denied chunk and
// the event stays unprocessed (plan 8.24 item N3).
func TestFilerSinkKeepsDenialOfOneChunk(t *testing.T) {
	c := startPartialCluster(t)
	sink := &filersink.FilerSink{}
	if err := sink.DoInitialize("", c.grpcURL, "/backup", "", "", 0, "", grpc.WithTransportCredentials(insecure.NewCredentials()), false); err != nil {
		t.Fatal(err)
	}
	sink.SetSourceFiler(c.source(t))
	entry := &filer_pb.Entry{Name: "a", Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 10},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "3,01637037d6", Offset: 0, Size: 5},
			{FileId: "3,02637037d6", Offset: 5, Size: 5},
		}}
	err := sink.CreateEntry("/backup/d/a", entry, nil)
	if !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("one chunk denied, the other copied later: %v", err)
	}
	if n := c.created.Load(); n != 0 {
		t.Fatalf("created the entry %d times without its denied chunk", n)
	}
}
