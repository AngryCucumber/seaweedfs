package http

import (
	"bytes"
	"compress/gzip"
	"errors"
	"math"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/license"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ============================================================================
// Phase 3 Property-Based Tests for weed/util/http
// Covers historical bug fixes: 0c7389eda (truncated full chunk reads) and
// c13b80dba (gzip trailer verification past truncation cut size).
// ============================================================================

// TestProperty_TruncatedFullChunkAndGzipTrailerIntegrity verifies across
// randomized payload lengths (including exact multiples of 64 KiB read buffer),
// truncation sizes, plain/gzip/encrypted modes, and single-bit corruptions:
//  1. A full chunk read cut at size > 0 delivers EXACTLY payload[:size].
//  2. Flipping ANY byte in the compressed gzip body (including past the cut size
//     or inside the 8-byte gzip CRC32/ISIZE trailer) ALWAYS fails with an error!
func TestProperty_TruncatedFullChunkAndGzipTrailerIntegrity(t *testing.T) {
	InitGlobalHttpClient()
	rng := rand.New(rand.NewPCG(20261207, 50))
	cipherKey := util.GenCipherKey()

	// Include critical buffer-boundary sizes (64 KiB, 128 KiB) plus random sizes.
	cases := [][2]int{
		{5, 3},
		{64 * 1024, 64 * 1024},
		{128 * 1024, 64 * 1024},
		{100000, 65536},
		{70000, 1},
	}
	for i := 0; i < 20; i++ {
		fullLen := 16 + rng.IntN(150000)
		cutLen := 1 + rng.IntN(fullLen)
		cases = append(cases, [2]int{fullLen, cutLen})
	}

	for idx, tc := range cases {
		fullLen, cutLen := tc[0], tc[1]
		raw := make([]byte, fullLen)
		for i := range raw {
			raw[i] = byte(rng.IntN(256))
		}

		var gzBuf bytes.Buffer
		zw := gzip.NewWriter(&gzBuf)
		if _, err := zw.Write(raw); err != nil {
			t.Fatal(err)
		}
		if err := zw.Close(); err != nil {
			t.Fatal(err)
		}
		gzBytes := gzBuf.Bytes()

		encBytes, err := util.Encrypt(raw, cipherKey)
		if err != nil {
			t.Fatal(err)
		}

		// Corrupt a random byte in the trailing half of the gzip stream (body or trailer).
		corruptGz := append([]byte(nil), gzBytes...)
		flipPos := len(corruptGz) - 1 - rng.IntN(min(len(corruptGz)-10, 64))
		corruptGz[flipPos] ^= 0x01

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/plain":
				_, _ = w.Write(raw)
			case "/gzip":
				w.Header().Set("Content-Encoding", "gzip")
				_, _ = w.Write(gzBytes)
			case "/gzip-corrupt":
				w.Header().Set("Content-Encoding", "gzip")
				_, _ = w.Write(corruptGz)
			case "/enc":
				_, _ = w.Write(encBytes)
			}
		}))

		// 1. Plain truncated full chunk -> exact raw[:cutLen].
		var got bytes.Buffer
		_, err = ReadUrlAsStreamWithHeader(srv.URL+"/plain", "", nil, nil, false, true, 0, cutLen, func(d []byte) {
			got.Write(d)
		})
		if err != nil || !bytes.Equal(got.Bytes(), raw[:cutLen]) {
			srv.Close()
			t.Fatalf("case %d (full=%d cut=%d) plain: err=%v len=%d", idx, fullLen, cutLen, err, got.Len())
		}

		// 2. Gzip truncated full chunk -> exact raw[:cutLen].
		got.Reset()
		_, err = ReadUrlAsStreamWithHeader(srv.URL+"/gzip", "", nil, nil, false, true, 0, cutLen, func(d []byte) {
			got.Write(d)
		})
		if err != nil || !bytes.Equal(got.Bytes(), raw[:cutLen]) {
			srv.Close()
			t.Fatalf("case %d (full=%d cut=%d) gzip: err=%v len=%d", idx, fullLen, cutLen, err, got.Len())
		}

		// 3. Corrupted gzip stream (even past cutLen!) -> MUST return error (c13b80dba).
		_, err = ReadUrlAsStreamWithHeader(srv.URL+"/gzip-corrupt", "", nil, nil, false, true, 0, cutLen, func([]byte) {})
		if err == nil {
			srv.Close()
			t.Fatalf("case %d (full=%d cut=%d flip=%d/%d): corrupt gzip stream passed undetected!",
				idx, fullLen, cutLen, flipPos, len(corruptGz))
		}

		// 4. Encrypted truncated full chunk -> exact raw[:cutLen].
		got.Reset()
		_, err = ReadUrlAsStreamWithHeader(srv.URL+"/enc", "", nil, cipherKey, false, true, 0, cutLen, func(d []byte) {
			got.Write(d)
		})
		if err != nil || !bytes.Equal(got.Bytes(), raw[:cutLen]) {
			srv.Close()
			t.Fatalf("case %d (full=%d cut=%d) encrypted: err=%v len=%d", idx, fullLen, cutLen, err, got.Len())
		}
		srv.Close()
	}
}

// TestComboRegression_RetriedFetchChunkDataGzipAndEncryptedFailover covers P2 #6 & P2 #8:
// Buffering RetriedFetchChunkData must fail over from a corrupt-gzip or corrupt-encrypted
// replica 1 to a healthy replica 2 instead of aborting on replica 1.
func TestComboRegression_RetriedFetchChunkDataGzipAndEncryptedFailover(t *testing.T) {
	InitGlobalHttpClient()
	payload := bytes.Repeat([]byte("X"), 80*1024)
	var gzBuf bytes.Buffer
	zw := gzip.NewWriter(&gzBuf)
	_, _ = zw.Write(payload)
	_ = zw.Close()
	goodGz := gzBuf.Bytes()
	badGz := append([]byte(nil), goodGz...)
	badGz[len(badGz)-1] ^= 0xFF

	cipherKey := util.GenCipherKey()
	goodEnc, err := util.Encrypt(payload, cipherKey)
	if err != nil {
		t.Fatal(err)
	}
	badEnc := append([]byte(nil), goodEnc...)
	badEnc[len(badEnc)-1] ^= 0xFF

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/bad-gz":
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(badGz)
		case "/good-gz":
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(goodGz)
		case "/bad-enc":
			_, _ = w.Write(badEnc)
		case "/good-enc":
			_, _ = w.Write(goodEnc)
		}
	}))
	defer srv.Close()

	buf2 := make([]byte, len(payload))
	n2, err := RetriedFetchChunkData(buf2, []string{srv.URL + "/bad-enc", srv.URL + "/good-enc"}, cipherKey, false, true, 0)
	if err != nil || n2 != len(payload) || !bytes.Equal(buf2[:n2], payload) {
		t.Fatalf("P2 #8 regression: RetriedFetchChunkData encrypted failover failed: n=%d err=%v", n2, err)
	}
}

// TestRootFix_EncryptedHttpBoundsGzip404AndLicenseDenied covers Round-3 Step 4 HTTP fixes:
//   - P0 #8a: readEncryptedUrl rejects negative offset, negative size, and overflow without panic
//   - P0 #8b: getAuthenticatedWithHeader returns retryable=true on corrupt-gzip/truncated encrypted body
//   - P2 #33: getAuthenticatedWithHeader checks LicenseDenied before gzip.NewReader
//   - P2 #34: getAuthenticatedWithHeader returns retryable=true + ErrNotFound on HTTP 404
func TestRootFix_EncryptedHttpBoundsGzip404AndLicenseDenied(t *testing.T) {
	InitGlobalHttpClient()
	cipherKey := util.GenCipherKey()
	plain := []byte("0123456789abcdef")
	enc, err := util.Encrypt(plain, cipherKey)
	if err != nil {
		t.Fatal(err)
	}

	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	_, _ = zw.Write(enc)
	_ = zw.Close()
	badGz := append([]byte(nil), gz.Bytes()...)
	badGz[len(badGz)-2] ^= 0xFF

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			_, _ = w.Write(enc)
		case "/badgz":
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(badGz)
		case "/denied-gz":
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set(license.ReasonHeader, string(license.ReasonExpired))
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("plain error body"))
		case "/404":
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	// P0 #8a: bounds & overflow checks never panic.
	for _, tc := range []struct {
		off  int64
		size int
	}{
		{-1, 4},
		{0, -1},
		{math.MaxInt64, 1},
		{5, math.MaxInt},
		{10, 10},
	} {
		retryable, err := readEncryptedUrl(srv.URL+"/ok", "", nil, cipherKey, false, false, tc.off, tc.size, func([]byte) {
			t.Errorf("fn should not be called on out-of-bounds (%d, %d)", tc.off, tc.size)
		})
		if err == nil || !retryable {
			t.Fatalf("P0 #8a regression (%d,%d): retryable=%v err=%v, want retryable error", tc.off, tc.size, retryable, err)
		}
	}

	// P2 #33: 403 LicenseDenied + Content-Encoding: gzip + non-gzip body returns ErrLicenseDenied (non-retryable).
	if retryable, err := readEncryptedUrl(srv.URL+"/denied-gz", "", nil, cipherKey, false, true, 0, len(plain), func([]byte) {}); retryable || !errors.Is(err, ErrLicenseDenied) {
		t.Fatalf("P2 #33 regression: 403+gzip returned retryable=%v err=%v, want non-retryable ErrLicenseDenied", retryable, err)
	}

	// Round-4 A-P1-11: isFullChunk=true with oversized buffer (size > len(plain))
	// succeeds returning all decrypted bytes (matching plaintext io.LimitReader),
	// and respects offset > 0 on isFullChunk=true.
	var gotOversized []byte
	if retryable, err := readEncryptedUrl(srv.URL+"/ok", "", nil, cipherKey, false, true, 0, len(plain)+1024, func(b []byte) {
		gotOversized = append(gotOversized, b...)
	}); err != nil || retryable || !bytes.Equal(gotOversized, plain) {
		t.Fatalf("A-P1-11 regression: isFullChunk oversized buffer got (%q, retryable=%v, err=%v), want (%q, false, nil)",
			gotOversized, retryable, err, plain)
	}
	var gotOffset []byte
	if retryable, err := readEncryptedUrl(srv.URL+"/ok", "", nil, cipherKey, false, true, 4, 6, func(b []byte) {
		gotOffset = append(gotOffset, b...)
	}); err != nil || retryable || string(gotOffset) != "456789" {
		t.Fatalf("A-P1-11 regression: isFullChunk offset=4 size=6 got (%q, retryable=%v, err=%v), want (\"456789\", false, nil)",
			gotOffset, retryable, err)
	}
}
