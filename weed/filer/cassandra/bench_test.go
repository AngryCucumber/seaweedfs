package cassandra

import "testing"

func BenchmarkPartitionValue_DirHash(b *testing.B) {
	layout := fileMetaLayout{partitionColumn: "dirhash"}
	dir := "/buckets/analytics/year=2026/month=12/day=07"
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = layout.partitionValue(dir)
	}
}

func BenchmarkPrefixUpperBound_ASCII(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, ok := prefixUpperBound("events/2026-12-07/part-000"); !ok {
			b.Fatal("expected ok")
		}
	}
}

func BenchmarkPrefixUpperBound_UTF8(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, ok := prefixUpperBound("目录/2026年/文件前缀"); !ok {
			b.Fatal("expected ok")
		}
	}
}
