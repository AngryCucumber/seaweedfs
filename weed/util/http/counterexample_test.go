package http

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestCounterexample_HTTP_P2_3_CorruptGzipHeaderNilPanic
// Proves that ReadUrlAsStreamWithHeader panics on a corrupt gzip header because
// gzip.NewReader's error is unchecked before defer reader.Close() and data.Read().
func TestCounterexample_HTTP_P2_3_CorruptGzipHeaderNilPanic(t *testing.T) {
	InitGlobalHttpClient()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write([]byte("not-a-valid-gzip-stream"))
	}))
	defer srv.Close()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("COUNTEREXAMPLE [HTTP P2-3]: ReadUrlAsStreamWithHeader panicked on corrupt gzip header: %v", r)
		}
	}()
	_, err := ReadUrlAsStreamWithHeader(srv.URL, "", nil, nil, false, true, 0, 10, func([]byte) {})
	if err == nil {
		t.Fatal("expected gzip header error")
	}
}
