package storage

import (
	"math/rand/v2"
	"path/filepath"
	"strings"
	"testing"
)

// ============================================================================
// Phase 3 Property-Based & Fuzz Tests for weed/storage
// Covers historical bug fix: fdbe524f3 (path traversal in collection names).
// ============================================================================

// TestProperty_ValidateCollectionName_PathTraversal verifies that any accepted
// collection name produces a volume path strictly contained within the target
// volume directory (zero path escape, zero separator, zero NUL).
func TestProperty_ValidateCollectionName_PathTraversal(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 30))
	alphabet := "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-/\\\x00 :"
	baseDir := "/var/lib/seaweedfs/vol"

	for i := 0; i < 5000; i++ {
		n := rng.IntN(24)
		b := make([]byte, n)
		for j := range b {
			b[j] = alphabet[rng.IntN(len(alphabet))]
		}
		col := string(b)
		err := ValidateCollectionName(col)
		hasBad := strings.ContainsAny(col, "/\\\x00")
		if hasBad && err == nil {
			t.Fatalf("ValidateCollectionName accepted dangerous collection %q", col)
		}
		if !hasBad && err != nil {
			t.Fatalf("ValidateCollectionName rejected safe collection %q: %v", col, err)
		}
		if err == nil {
			// Verify resulting on-disk filename stays strictly inside baseDir.
			filePath := filepath.Clean(VolumeFileName(baseDir, col, 42) + ".dat")
			rel, relErr := filepath.Rel(baseDir, filePath)
			if relErr != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.Dir(filePath) != baseDir {
				t.Fatalf("accepted collection %q escaped baseDir: filePath=%q rel=%q", col, filePath, rel)
			}
		}
	}
}

func FuzzValidateCollectionName(f *testing.F) {
	for _, s := range []string{"", "default", "../etc/passwd", "a/b", `a\b`, "a\x00b", "..", "."} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, col string) {
		err := ValidateCollectionName(col)
		if err == nil {
			if strings.ContainsAny(col, "/\\\x00") {
				t.Fatalf("accepted bad collection %q", col)
			}
			p := filepath.Clean(VolumeFileName("/vol", col, 1) + ".dat")
			if filepath.Dir(p) != "/vol" {
				t.Fatalf("collection %q escaped /vol -> %q", col, p)
			}
		}
	})
}
