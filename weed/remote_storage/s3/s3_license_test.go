package s3

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

type deniedReader struct{}

func (deniedReader) Read([]byte) (int, error) {
	return 0, fmt.Errorf("volume 403 EXPIRED: %w", util_http.ErrLicenseDenied)
}

// TestRegression_P0_S3WriteFilePreservesErrLicenseDenied covers P0-REM-1a:
// aws-sdk-go v1 wraps reader errors inside awserr.baseError (which implements
// OrigErr() without Unwrap()). s3RemoteStorageClient.WriteFile must preserve
// errors.Is(err, util_http.ErrLicenseDenied).
func TestRegression_P0_S3WriteFilePreservesErrLicenseDenied(t *testing.T) {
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

	client := &s3RemoteStorageClient{
		conf: &remote_pb.RemoteConf{Name: "s3test"},
		conn: s3.New(sess),
	}
	loc := &remote_pb.RemoteStorageLocation{
		Name:   "s3test",
		Bucket: "test-bucket",
		Path:   "/dir/file.bin",
	}
	entry := &filer_pb.Entry{
		Name:       "file.bin",
		Attributes: &filer_pb.FuseAttributes{FileSize: 16},
	}

	_, err = client.WriteFile(loc, entry, deniedReader{})
	if err == nil {
		t.Fatal("expected WriteFile error when reader returns ErrLicenseDenied")
	}
	if !errors.Is(err, util_http.ErrLicenseDenied) {
		t.Fatalf("P0-REM-1 regression: s3RemoteStorageClient.WriteFile lost ErrLicenseDenied through awserr: %v", err)
	}

	// Also verify batched awserr wrapping preserves ErrLicenseDenied AND awserr.Error chain,
	// and errors.Join multi-unwrap works.
	batched := awserr.NewBatchError("BatchedUploadError", "upload failed", []error{
		awserr.New("ReadRequestBody", "unable to read body", fmt.Errorf("403: %w", util_http.ErrLicenseDenied)),
	})
	wrapped := preserveAwsLicenseDenied(batched)
	if !errors.Is(wrapped, util_http.ErrLicenseDenied) {
		t.Fatalf("preserveAwsLicenseDenied lost ErrLicenseDenied inside BatchedErrors: %v", wrapped)
	}
	var ae awserr.Error
	if !errors.As(wrapped, &ae) || ae.Code() != "BatchedUploadError" {
		t.Fatalf("P3 #11b regression: preserveAwsLicenseDenied broke awserr.Error chain: %v", wrapped)
	}
	joined := errors.Join(errors.New("other"), awserr.New("ReadBody", "read failed", util_http.ErrLicenseDenied))
	wrappedJoined := preserveAwsLicenseDenied(joined)
	if !errors.Is(wrappedJoined, util_http.ErrLicenseDenied) {
		t.Fatalf("P3 #11b regression: awsErrContains missed multi-unwrap errors.Join: %v", wrappedJoined)
	}
}
