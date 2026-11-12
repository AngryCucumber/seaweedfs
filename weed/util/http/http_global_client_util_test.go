package http

import (
	"bytes"
	"compress/gzip"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/license"
)

// A full chunk read of a gzip needle checks the gzip trailer also when the
// read stops at the chunk size: at a multiple of the 64 KiB read buffer the
// size limit ends the read before the gzip reader reaches the trailer, and a
// needle truncated in place holds more than size bytes (8.23 item L1).
func TestReadFullChunkChecksGzipTrailer(t *testing.T) {
	InitGlobalHttpClient()
	var needle []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Write(needle)
	}))
	t.Cleanup(srv.Close)
	gzipped := func(data []byte, corrupt bool) []byte {
		var b bytes.Buffer
		w := gzip.NewWriter(&b)
		w.Write(data)
		w.Close()
		gz := b.Bytes()
		if corrupt {
			gz[len(gz)-6] ^= 0xff // the CRC32 of the trailer
		}
		return gz
	}
	for _, c := range []struct {
		name         string
		needle, size int
	}{
		{"small", 100, 100},
		{"64KiB", 64 << 10, 64 << 10},
		{"4MiB", 4 << 20, 4 << 20},
		{"truncated", 200000, 64 << 10},
		{"truncated small", 5, 3},
	} {
		data := make([]byte, c.needle)
		rand.Read(data[:c.needle/2])
		for _, corrupt := range []bool{false, true} {
			needle = gzipped(data, corrupt)
			var got bytes.Buffer
			_, err := ReadUrlAsStream(srv.URL+"/3,01637037d6", nil, false, true, 0, c.size, func(b []byte) { got.Write(b) })
			switch {
			case corrupt && err == nil:
				t.Errorf("%s: a corrupt gzip trailer was not detected", c.name)
			case !corrupt && err != nil:
				t.Errorf("%s: %v", c.name, err)
			case !corrupt && !bytes.Equal(got.Bytes(), data[:c.size]):
				t.Errorf("%s: read %d bytes, want the first %d", c.name, got.Len(), c.size)
			}
		}
	}
}

// A 403 with the license reason header is ErrLicenseDenied, plain or
// encrypted; one without it is an ordinary client error (plan 8.23, review
// item A).
func TestReadLicenseDenied(t *testing.T) {
	InitGlobalHttpClient()
	withReason := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if withReason {
			w.Header().Set(license.ReasonHeader, "EXPIRED")
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	for _, cipher := range [][]byte{nil, make([]byte, 32)} {
		withReason = true
		retryable, err := ReadUrlAsStream(srv.URL+"/3,01637037d6", cipher, false, true, 0, 5, func([]byte) {})
		if !errors.Is(err, ErrLicenseDenied) || retryable {
			t.Errorf("cipher %v: %v retryable %v", cipher != nil, err, retryable)
		}
		withReason = false
		if _, err := ReadUrlAsStream(srv.URL+"/3,01637037d6", cipher, false, true, 0, 5, func([]byte) {}); err == nil || errors.Is(err, ErrLicenseDenied) {
			t.Errorf("cipher %v without the header: %v", cipher != nil, err)
		}
	}
}
