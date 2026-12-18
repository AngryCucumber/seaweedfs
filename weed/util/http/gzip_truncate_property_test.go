package http

import (
	"bytes"
	"compress/gzip"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"testing"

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

	buf := make([]byte, len(payload))
	n, err := RetriedFetchChunkData(buf, []string{srv.URL + "/bad-gz", srv.URL + "/good-gz"}, nil, true, true, 0)
	if err != nil || n != len(payload) || !bytes.Equal(buf[:n], payload) {
		t.Fatalf("P2 #6 regression: RetriedFetchChunkData gzip failover failed: n=%d err=%v", n, err)
	}

	buf2 := make([]byte, len(payload))
	n2, err := RetriedFetchChunkData(buf2, []string{srv.URL + "/bad-enc", srv.URL + "/good-enc"}, cipherKey, false, true, 0)
	if err != nil || n2 != len(payload) || !bytes.Equal(buf2[:n2], payload) {
		t.Fatalf("P2 #8 regression: RetriedFetchChunkData encrypted failover failed: n=%d err=%v", n2, err)
	}
}
