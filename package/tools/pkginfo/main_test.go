package main

import (
	"os"
	"path/filepath"
	"testing"
)

// TestRegression_P3_CheckBinaryRejectsEmptyCommit verifies checkBinary rejects a
// package.json whose commit field is empty (since bytes.Contains(bin, "") is always true).
func TestRegression_P3_CheckBinaryRejectsEmptyCommit(t *testing.T) {
	dir := t.TempDir()
	binPath := filepath.Join(dir, "oss")
	pkgJSON := filepath.Join(dir, "package.json")

	if err := os.WriteFile(binPath, []byte("TRUST-TOKEN github.com/seaweedfs/seaweedfs/weed"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(pkgJSON, []byte(`{"commit":"","trust":"TRUST-TOKEN","trust_encoding":"raw"}`), 0644); err != nil {
		t.Fatal(err)
	}
	if err := checkBinary([]string{binPath, pkgJSON}); err == nil {
		t.Fatal("P3 regression: checkBinary accepted package.json with empty commit")
	}
}
