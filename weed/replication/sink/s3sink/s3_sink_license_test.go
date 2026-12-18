package S3Sink

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc"
)

type stubLookupFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volHost string
}

func (s *stubLookupFiler) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return &filer_pb.LookupVolumeResponse{LocationsMap: map[string]*filer_pb.Locations{
		"3": {Locations: []*filer_pb.Location{{Url: s.volHost, PublicUrl: s.volHost}}},
	}}, nil
}

// TestRegression_P0_S3SinkCreateEntryPreservesErrLicenseDenied covers P0-REM-1b:
// When a volume server returns HTTP 403 X-MassDB-License-Reason: EXPIRED while
// S3Sink uploads a chunked object via aws-sdk-go s3manager.Uploader, CreateEntry
// must preserve errors.Is(err, util_http.ErrLicenseDenied).
func TestRegression_P0_S3SinkCreateEntryPreservesErrLicenseDenied(t *testing.T) {
	util_http.InitGlobalHttpClient()

	volSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(license.ReasonHeader, string(license.ReasonExpired))
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"license_denied","reason":"EXPIRED"}`))
	}))
	defer volSrv.Close()
	volHost := strings.TrimPrefix(volSrv.URL, "http://")

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()

	sess, err := session.NewSession(&aws.Config{
		Region:           aws.String("us-east-1"),
		Endpoint:         aws.String(s3Srv.URL),
		S3ForcePathStyle: aws.Bool(true),
		Credentials:      credentials.NewStaticCredentials("ak", "sk", ""),
	})
	if err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(gSrv, &stubLookupFiler{volHost: volHost})
	go gSrv.Serve(lis)
	defer gSrv.Stop()

	src := &source.FilerSource{}
	if err := src.DoInitialize("", lis.Addr().String(), "/", false); err != nil {
		t.Fatal(err)
	}

	s3sink := &S3Sink{
		conn:                   s3.New(sess),
		filerSource:            src,
		bucket:                 "test-bucket",
		dir:                    "/",
		uploaderPartSizeMb:     8,
		uploaderConcurrency:    1,
		uploaderMaxUploadParts: 1000,
	}

	entry := &filer_pb.Entry{
		Name:       "denied.bin",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: 16},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "3,01020304", Offset: 0, Size: 16},
		},
	}

	err = s3sink.CreateEntry("/denied.bin", entry, nil)
	if err == nil {
		t.Fatal("expected S3Sink.CreateEntry to fail on volume 403 EXPIRED")
	}
	if !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("P0-REM-1 regression: S3Sink.CreateEntry lost ErrLicenseDenied through awserr: %v", err)
	}
	var ae awserr.Error
	if !errors.As(err, &ae) {
		t.Fatalf("P3 #11b regression: S3Sink.CreateEntry broke awserr.Error chain: %v", err)
	}

	// P1 #10 end-to-end: Concurrent multipart S3Sink upload where chunk 1 succeeds
	// and chunk 2 returns 403 EXPIRED must preserve ErrLicenseDenied reliably.
	const partSize = 5 * 1024 * 1024
	chunk1Data := bytes.Repeat([]byte("A"), partSize)
	mpVolSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "3,01020301") {
			_, _ = w.Write(chunk1Data)
			return
		}
		w.Header().Set(license.ReasonHeader, string(license.ReasonExpired))
		w.WriteHeader(http.StatusForbidden)
	}))
	defer mpVolSrv.Close()
	mpS3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method == http.MethodPost && r.URL.Query().Has("uploads") {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`))
			return
		}
		if r.Method == http.MethodPut {
			w.Header().Set("ETag", fmt.Sprintf(`"%s"`, r.URL.Query().Get("partNumber")))
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer mpS3Srv.Close()

	mpSess, err := session.NewSession(&aws.Config{
		Region: aws.String("us-east-1"), Endpoint: aws.String(mpS3Srv.URL),
		S3ForcePathStyle: aws.Bool(true), Credentials: credentials.NewStaticCredentials("ak", "sk", ""),
	})
	if err != nil {
		t.Fatal(err)
	}
	mpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	mpGSrv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(mpGSrv, &stubLookupFiler{volHost: strings.TrimPrefix(mpVolSrv.URL, "http://")})
	go mpGSrv.Serve(mpLis)
	defer mpGSrv.Stop()
	mpSrc := &source.FilerSource{}
	if err := mpSrc.DoInitialize("", mpLis.Addr().String(), "/", false); err != nil {
		t.Fatal(err)
	}
	mpSink := &S3Sink{
		conn: s3.New(mpSess), filerSource: mpSrc, bucket: "test-bucket", dir: "/",
		uploaderPartSizeMb: 5, uploaderConcurrency: 4, uploaderMaxUploadParts: 1000,
	}
	mpEntry := &filer_pb.Entry{
		Name:       "mp-denied.bin",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0644, FileSize: uint64(partSize + 1024)},
		Chunks: []*filer_pb.FileChunk{
			{FileId: "3,01020301", Offset: 0, Size: partSize},
			{FileId: "3,01020302", Offset: partSize, Size: 1024},
		},
	}
	if err := mpSink.CreateEntry("/mp-denied.bin", mpEntry, nil); !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("P1 #10 regression: concurrent multipart S3Sink.CreateEntry lost ErrLicenseDenied: %v", err)
	}

	// Root-fix: S3Sink.CreateEntry with entry.Attributes == nil must not panic.
	if err := s3sink.CreateEntry("/nil-attrs.bin", &filer_pb.Entry{Name: "nil-attrs.bin", Content: []byte("ok")}, nil); err != nil {
		t.Fatalf("S3Sink.CreateEntry with nil Attributes failed: %v", err)
	}
}
