package weed_server

import (
	"context"
	"net"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/license/licensetest"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func BenchmarkLicenseContentExempt_NonExempt(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if licenseContentExempt("/buckets/prod/2026/12/07", "object-00012345.parquet") {
			b.Fatal("unexpected exempt")
		}
	}
}

func BenchmarkLicenseContentExempt_Exempt(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if !licenseContentExempt("/etc/iam", "identity.json") {
			b.Fatal("expected exempt")
		}
	}
}

func BenchmarkLicenseContentFilter_Valid(b *testing.B) {
	fs := &FilerServer{license: licensetest.ValidNode(b)}
	f := fs.newLicenseContentFilter(context.Background())
	e := &filer_pb.Entry{Name: "a.txt", Content: []byte("payload"), Attributes: &filer_pb.FuseAttributes{FileSize: 7}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f.apply("/buckets/prod/sub", e)
	}
}

func BenchmarkLicenseContentFilter_Denied(b *testing.B) {
	fs := &FilerServer{license: licensetest.DeniedNode(b)}
	f := fs.newLicenseContentFilter(context.Background())
	payload := []byte("payload")
	e := &filer_pb.Entry{Name: "a.txt", Attributes: &filer_pb.FuseAttributes{FileSize: 7}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		e.Content = payload
		e.ContentHidden = false
		f.apply("/buckets/prod/sub", e)
	}
}

func BenchmarkPeerGuardAllows_LiteralIP(b *testing.B) {
	g := newLicensePeerGuard(pb.ServerAddress("10.0.0.1:9333"), map[string]pb.ServerAddress{
		"m2": pb.ServerAddress("10.0.0.2:9333"),
		"m3": pb.ServerAddress("10.0.0.3:9333"),
	}, "")
	ip := net.ParseIP("10.0.0.3")
	hosts := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.1", "10.0.0.2", "10.0.0.3"}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !g.allows(ctx, ip, hosts) {
			b.Fatal("denied")
		}
	}
}
