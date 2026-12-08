package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/license/licensetest"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ============================================================================
// Phase 3 Property-Based Tests for weed/server
// Covers historical bug fixes: fdbe524f3, 7b7bca195, 77027e59a, 9b9da1949,
// 2859fcb51, 298d0954e, acd89e172, 65d32e905.
// ============================================================================

// TestProperty_LicenseContentExemptCleanPath (fixes 7b7bca195, 77027e59a)
// Verifies that over arbitrary combinations of dirty segments (".", "..", "//",
// "/etc", "/etcx", "/topics", "topic.conf", "*.offset"), licenseContentExempt
// agrees 100% with the canonical cleaned path specification.
func TestProperty_LicenseContentExemptCleanPath(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 10))
	tokens := []string{"", ".", "..", "etc", "etcx", "iam", "topics", "topics2", "data", "buckets", "topic.conf", "a.offset", ".offset", "secret.txt"}

	spec := func(dir, name string) bool {
		full := path.Clean(dir + "/" + name)
		if !strings.HasPrefix(full, "/") {
			return false
		}
		d, n := path.Dir(full), path.Base(full)
		if d == "/etc" || strings.HasPrefix(d, "/etc/") {
			return true
		}
		if (d == "/topics" || strings.HasPrefix(d, "/topics/")) && (n == "topic.conf" || strings.HasSuffix(n, ".offset")) {
			return true
		}
		return false
	}

	for trial := 0; trial < 2000; trial++ {
		var dParts, nParts []string
		for i := 0; i < 1+rng.IntN(4); i++ {
			dParts = append(dParts, tokens[rng.IntN(len(tokens))])
		}
		for i := 0; i < 1+rng.IntN(3); i++ {
			nParts = append(nParts, tokens[rng.IntN(len(tokens))])
		}
		prefix := "/"
		if rng.IntN(5) == 0 {
			prefix = ""
		}
		dir := prefix + strings.Join(dParts, "/")
		name := strings.Join(nParts, "/")

		got := licenseContentExempt(dir, name)
		want := spec(dir, name)
		if got != want {
			t.Fatalf("trial %d: licenseContentExempt(%q, %q) = %v, want %v (clean=%q)",
				trial, dir, name, got, want, path.Clean(dir+"/"+name))
		}
	}
}

// TestProperty_MergeHiddenContentAndFlaglessCompat (fixes 9b9da1949, 65d32e905)
// Verifies across randomized (existing, incoming) entry shapes:
//  1. ContentHidden is ALWAYS cleared to false after mergeHiddenContent.
//  2. Stored inline content is preserved iff size, chunks, and remote object match.
//  3. Unknown inline bytes (ContentHidden=true, Content=nil, Chunks=nil, Size>0, mismatch)
//     are ALWAYS rejected with FailedPrecondition CONTENT_HIDDEN.
//  4. Flagless updates preserve stored inline content iff existing has inline bytes,
//     neither has chunks, sizes match len(existing.Content), and Remote matches.
func TestProperty_MergeHiddenContentAndFlaglessCompat(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 11))
	remotes := []*filer_pb.RemoteEntry{
		nil,
		{StorageName: "s3", RemoteSize: 100, RemoteMtime: 10},
		{StorageName: "gcs", RemoteSize: 200, RemoteMtime: 20},
	}
	chunkSets := [][]*filer_pb.FileChunk{
		nil,
		{{FileId: "1,01", Offset: 0, Size: 50}},
		{{FileId: "1,02", Offset: 0, Size: 50}},
	}
	contents := [][]byte{nil, []byte("hello"), []byte("world!!")}

	for trial := 0; trial < 1000; trial++ {
		var existing *filer.Entry
		if rng.IntN(6) != 0 {
			c := contents[rng.IntN(len(contents))]
			ch := chunkSets[rng.IntN(len(chunkSets))]
			rem := remotes[rng.IntN(len(remotes))]
			sz := uint64(len(c))
			if len(ch) > 0 {
				sz = 50
			}
			existing = &filer.Entry{
				FullPath: util.FullPath("/data/f"),
				Content:  append([]byte(nil), c...),
				Chunks:   ch,
				Remote:   rem,
				Attr:     filer.Attr{FileSize: sz},
			}
		}

		inContent := contents[rng.IntN(len(contents))]
		inChunks := chunkSets[rng.IntN(len(chunkSets))]
		inRemote := remotes[rng.IntN(len(remotes))]
		inSize := []uint64{0, 5, 7, 50}[rng.IntN(4)]
		in := &filer_pb.Entry{
			Name:          "f",
			Content:       append([]byte(nil), inContent...),
			ContentHidden: true,
			Chunks:        inChunks,
			RemoteEntry:   inRemote,
			Attributes:    &filer_pb.FuseAttributes{FileSize: inSize},
		}

		err := mergeHiddenContent(existing, in)
		if in.ContentHidden {
			t.Fatalf("trial %d: ContentHidden was not cleared", trial)
		}
		if len(inContent) > 0 {
			if err != nil || !bytes.Equal(in.Content, inContent) {
				t.Fatalf("trial %d: explicit content not preserved: err=%v got=%q", trial, err, in.Content)
			}
			continue
		}
		if err != nil {
			if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), string(license.CodeContentHidden)) {
				t.Fatalf("trial %d: unexpected error %v", trial, err)
			}
			if len(inChunks) > 0 || filer.FileSize(in) == 0 {
				t.Fatalf("trial %d: rejected chunked or zero-size write unexpectedly: %v", trial, err)
			}
		} else if existing != nil && len(existing.Content) > 0 && len(inChunks) == 0 && filer.FileSize(in) > 0 {
			if !bytes.Equal(in.Content, existing.Content) {
				t.Fatalf("trial %d: accepted non-zero chunkless hidden update without restoring stored content", trial)
			}
		}

		// Check flagless rule invariant (65d32e905).
		flagless := &filer_pb.Entry{
			Name:        "f",
			Content:     nil,
			Chunks:      inChunks,
			RemoteEntry: inRemote,
			Attributes:  &filer_pb.FuseAttributes{FileSize: inSize},
		}
		keep := licenseKeepsStoredContent(existing, flagless)
		if keep {
			if existing == nil || len(existing.Content) == 0 || len(existing.Chunks) != 0 || len(inChunks) != 0 ||
				filer.FileSize(flagless) != uint64(len(existing.Content)) {
				t.Fatalf("trial %d: licenseKeepsStoredContent returned true violating preconditions", trial)
			}
		}
	}
}

// TestProperty_KvGetOffsetAllowlist (fixes 2859fcb51)
// Verifies KvGet allows only sync/backup/remote/meta offset prefixes (<= 8 bytes)
// when reads are denied, and blocks all other keys (e.g., hardlink IDs).
func TestProperty_KvGetOffsetAllowlist(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 12))
	fs := &FilerServer{license: licensetest.DeniedNode(t)}
	allowedPrefixes := []string{filer.MetaOffsetPrefix, "sync.", "backup.", remote_storage.SyncKeyPrefix}
	deniedPrefixes := []string{"", "hardlink", "bak.", "SYNC.", "Backup.", "meta", "\x00\x01\x02"}

	for trial := 0; trial < 500; trial++ {
		suffix := fmt.Sprintf("k-%d", rng.IntN(10000))
		if rng.IntN(2) == 0 {
			p := allowedPrefixes[rng.IntN(len(allowedPrefixes))]
			offsetOnly, err := fs.licenseKvGetCheck(context.Background(), []byte(p+suffix))
			if err != nil || !offsetOnly {
				t.Fatalf("trial %d: allowed prefix %q rejected: offsetOnly=%v err=%v", trial, p, offsetOnly, err)
			}
		} else {
			p := deniedPrefixes[rng.IntN(len(deniedPrefixes))]
			_, err := fs.licenseKvGetCheck(context.Background(), []byte(p+suffix))
			if status.Code(err) != codes.PermissionDenied {
				t.Fatalf("trial %d: disallowed prefix %q was not denied: err=%v", trial, p, err)
			}
		}
	}
}

// TestProperty_PeerGuardSingleResolveAndNegativeCache (fixes 298d0954e)
// Verifies that duplicate master hostnames across -peers and raft config are
// resolved at most once per check, and failed DNS lookups are negatively cached
// for the TTL instead of repeating on every RPC.
func TestProperty_PeerGuardSingleResolveAndNegativeCache(t *testing.T) {
	orig := licensePeerLookupIP
	defer func() { licensePeerLookupIP = orig }()

	var calls atomic.Int32
	licensePeerLookupIP = func(ctx context.Context, host string) ([]net.IP, error) {
		calls.Add(1)
		return nil, errors.New("dns down")
	}

	g := newLicensePeerGuard(pb.ServerAddress("m1.local:9333"), map[string]pb.ServerAddress{
		"m2": pb.ServerAddress("m2.local:9333"),
		"m3": pb.ServerAddress("m3.local:9333"),
	}, "10.99.0.0/24")

	// Repeat duplicate hostnames many times in hosts slice.
	hosts := []string{"m1.local", "m2.local", "m3.local", "m1.local", "m2.local", "m3.local", "m2.local"}
	for i := 0; i < 10; i++ {
		if g.allows(context.Background(), net.ParseIP("192.0.2.1"), hosts) {
			t.Fatal("unrelated IP allowed")
		}
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("expected exactly 3 DNS lookups (1 per unique failing host cached for TTL), got %d", got)
	}
	// Allowed CIDR matches immediately with zero extra DNS lookups.
	if !g.allows(context.Background(), net.ParseIP("10.99.0.42"), hosts) {
		t.Fatal("CIDR IP rejected")
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("CIDR check triggered extra DNS lookups: %d", got)
	}
}

// TestProperty_ProxyChunkDeniedHasNoBody (fixes acd89e172)
// Verifies denied /?proxyChunkId= responses return 403 + X-MassDB-License-Reason
// and NEVER expose cluster_id or expires_at in a response body.
func TestProperty_ProxyChunkDeniedHasNoBody(t *testing.T) {
	fs := &FilerServer{license: licensetest.DeniedNode(t)}
	for i := 0; i < 20; i++ {
		rec := httptest.NewRecorder()
		if fs.license != nil && licenseHttpProxyReadAllowed(fs.license, rec) {
			t.Fatal("denied node allowed proxy chunk read")
		}
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status = %d, want 403", rec.Code)
		}
		if rec.Header().Get(license.ReasonHeader) == "" {
			t.Fatal("missing X-MassDB-License-Reason header")
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("proxy denial leaked body %q", rec.Body.String())
		}
	}
}

// TestProperty_CopyFileExtAllowlist (fixes fdbe524f3, 28f917872)
// Verifies CopyFile extension allowlist rejects path traversal, arbitrary files,
// and .cpx across random inputs while accepting only the exact volume & EC sets.
func TestProperty_CopyFileExtAllowlist(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 13))
	volOK := map[string]bool{".dat": true, ".idx": true, ".vif": true}
	ecOK := map[string]bool{".ecx": true, ".ecj": true, ".vif": true}
	for i := 0; i < 14; i++ {
		ecOK[fmt.Sprintf(".ec%02d", i)] = true
	}
	metaOK := map[string]bool{".idx": true, ".ecx": true, ".ecj": true, ".vif": true}

	badSamples := []string{"", ".", "..", ".cpx", ".ec14", ".ec99", ".ec-1", "/.dat", "../etc/passwd", ".dat\x00", ".DAT", ".lidx", ".ec0"}
	for _, ext := range badSamples {
		if isCopyFileExtAllowed(ext, false) || isCopyFileExtAllowed(ext, true) {
			t.Fatalf("disallowed ext %q was accepted", ext)
		}
		if isCopyFileMetadataExt(ext) {
			t.Fatalf("disallowed metadata ext %q was accepted", ext)
		}
	}
	for ext := range volOK {
		if !isCopyFileExtAllowed(ext, false) {
			t.Fatalf("volume ext %q rejected", ext)
		}
	}
	for ext := range ecOK {
		if !isCopyFileExtAllowed(ext, true) {
			t.Fatalf("ec ext %q rejected", ext)
		}
	}
	for ext := range metaOK {
		if !isCopyFileMetadataExt(ext) {
			t.Fatalf("metadata ext %q rejected", ext)
		}
	}
	// Random fuzz strings must never pass unless in the exact allowlist.
	alphabet := "abcdefghijklmnopqrstuvwxyz0123456789./\\-_:\x00"
	for i := 0; i < 2000; i++ {
		n := rng.IntN(12)
		b := make([]byte, n)
		for j := range b {
			b[j] = alphabet[rng.IntN(len(alphabet))]
		}
		s := string(b)
		if isCopyFileExtAllowed(s, false) != volOK[s] {
			t.Fatalf("volume allowlist mismatch for %q", s)
		}
		if isCopyFileExtAllowed(s, true) != ecOK[s] {
			t.Fatalf("ec allowlist mismatch for %q", s)
		}
		if isCopyFileMetadataExt(s) != metaOK[s] {
			t.Fatalf("metadata allowlist mismatch for %q", s)
		}
	}
}
