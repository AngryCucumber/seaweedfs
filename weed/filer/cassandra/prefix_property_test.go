package cassandra

import (
	"math/rand/v2"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// ============================================================================
// Phase 3 Property-Based & Fuzz Tests for weed/filer/cassandra
// Covers UTF-8 range exactness of prefixUpperBound & prefixListQuery
// (commits 1b3c5ec2c, 0430f659a).
// ============================================================================

// TestProperty_CassandraPrefixUpperBoundExactness mathematically verifies over
// randomized Unicode prefixes (ASCII, 2/3/4-byte UTF-8, surrogate boundary
// U+D7FF/U+E000, trailing U+10FFFF runs, and invalid UTF-8) that:
//  1. prefixUpperBound(p) returns valid UTF-8 whenever ok == true.
//  2. For EVERY valid UTF-8 candidate string s,
//     strings.HasPrefix(s, p)  <==>  (s >= p && s < upper).
//  3. prefixListQuery(start, inclusive, p) matches exact filtered listing order.
func TestProperty_CassandraPrefixUpperBoundExactness(t *testing.T) {
	rng := rand.New(rand.NewPCG(20261207, 70))

	interestingRunes := []rune{
		0x00, 0x01, '0', '9', 'A', 'Z', 'a', 'z', 0x7E, 0x7F,
		0x80, 0x7FF, 0x800, 0xD7FE, 0xD7FF, 0xE000, 0xE001,
		0xFFFE, 0xFFFF, 0x10000, 0x1F600, 0x10FFFE, unicode.MaxRune,
	}
	randString := func(maxLen int) string {
		n := rng.IntN(maxLen + 1)
		var b strings.Builder
		for i := 0; i < n; i++ {
			b.WriteRune(interestingRunes[rng.IntN(len(interestingRunes))])
		}
		return b.String()
	}

	// Build a rich corpus of valid UTF-8 names around every boundary.
	corpus := make([]string, 0, 600)
	for _, r := range interestingRunes {
		corpus = append(corpus, string(r), string(r)+"a", string(r)+string(unicode.MaxRune))
	}
	for i := 0; i < 500; i++ {
		corpus = append(corpus, randString(5))
	}

	layout := fileMetaLayout{
		partitionColumn:     "dirhash",
		listPrefixExclusive: "EXCL",
		listPrefixInclusive: "INCL",
	}

	// Check 500 randomized prefixes (including pure U+10FFFF and invalid UTF-8).
	for trial := 0; trial < 500; trial++ {
		p := randString(4)
		upper, ok := prefixUpperBound(p)
		if p == "" {
			if ok {
				t.Fatal("empty prefix returned ok=true")
			}
			continue
		}
		allMax := true
		for _, r := range p {
			if r != unicode.MaxRune {
				allMax = false
				break
			}
		}
		if allMax {
			if ok {
				t.Fatalf("all-MaxRune prefix %x returned ok=true (%x)", p, upper)
			}
			continue
		}
		if !ok {
			t.Fatalf("valid prefix %q (%x) returned ok=false", p, p)
		}
		if !utf8.ValidString(upper) {
			t.Fatalf("prefixUpperBound(%q) produced invalid UTF-8 %x", p, upper)
		}
		if upper <= p {
			t.Fatalf("upper %x <= prefix %x", upper, p)
		}

		// Generate targeted boundary candidates right around p and upper.
		candidates := append([]string{
			p, p + "\x00", p + "a", p + string(unicode.MaxRune),
			upper, upper + "\x00", upper + "a",
		}, corpus...)
		for _, s := range candidates {
			has := strings.HasPrefix(s, p)
			inRange := s >= p && s < upper
			if has != inRange {
				t.Fatalf("prefix %x upper %x candidate %x: HasPrefix=%v != inRange=%v", p, upper, s, has, inRange)
			}
		}

		// Verify prefixListQuery pagination equivalence against direct filtering.
		start := candidates[rng.IntN(len(candidates))]
		incl := rng.IntN(2) == 0
		cql, lower, gotUpper, qok := layout.prefixListQuery(start, incl, p)
		if !qok || gotUpper != upper {
			t.Fatalf("prefixListQuery failed for %x: ok=%v upper=%x", p, qok, gotUpper)
		}
		for _, s := range candidates {
			wantMatch := strings.HasPrefix(s, p) && ((incl && s >= start) || (!incl && s > start))
			var gotMatch bool
			if cql == "INCL" {
				gotMatch = s >= lower && s < gotUpper
			} else {
				gotMatch = s > lower && s < gotUpper
			}
			if gotMatch != wantMatch {
				t.Fatalf("prefixListQuery mismatch p=%x start=%x incl=%v s=%x: got=%v want=%v (cql=%s lower=%x upper=%x)",
					p, start, incl, s, gotMatch, wantMatch, cql, lower, gotUpper)
			}
		}
	}

	// Invalid UTF-8 prefixes must always return ok=false.
	invalid := []string{"\xff", "\xfe", "a\x80b", "\xe7\x9b", "\xed\xa0\x80"}
	for _, bad := range invalid {
		if _, ok := prefixUpperBound(bad); ok {
			t.Fatalf("invalid UTF-8 prefix %x returned ok=true", bad)
		}
	}
}

func FuzzPrefixUpperBound(f *testing.F) {
	for _, s := range []string{"", "a", "abc", "\U0010ffff", "a\U0010ffff", "\ud7ff", "目录", "\xff"} {
		f.Add(s, "abc")
	}
	f.Fuzz(func(t *testing.T, prefix, sample string) {
		upper, ok := prefixUpperBound(prefix)
		if !ok {
			return
		}
		if !utf8.ValidString(prefix) || !utf8.ValidString(upper) {
			t.Fatalf("non-UTF8 accepted/produced: prefix=%x upper=%x", prefix, upper)
		}
		if utf8.ValidString(sample) {
			if strings.HasPrefix(sample, prefix) != (sample >= prefix && sample < upper) {
				t.Fatalf("prefix=%x upper=%x sample=%x mismatch", prefix, upper, sample)
			}
		}
	})
}
