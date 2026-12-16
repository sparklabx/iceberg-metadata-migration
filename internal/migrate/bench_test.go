package migrate

import (
	"os"
	"path/filepath"
	"testing"
)

// BenchmarkRewriteAvro rewrites every *.avro under $BENCH_AVRO_DIR (real
// pyiceberg manifests pulled from the benchmark tables). Also used to produce
// the PGO profile: go test -bench RewriteAvro -cpuprofile default.pgo
func BenchmarkRewriteAvro(b *testing.B) {
	dir := os.Getenv("BENCH_AVRO_DIR")
	if dir == "" {
		b.Skip("BENCH_AVRO_DIR not set")
	}
	paths, _ := filepath.Glob(filepath.Join(dir, "*.avro"))
	var files [][]byte
	total := 0
	for _, p := range paths {
		d, err := os.ReadFile(p)
		if err != nil {
			b.Fatal(err)
		}
		files = append(files, d)
		total += len(d)
	}
	cfg := RewriteConfig{"s3://src-bucket/warehouse", "s3://dst-bucket/warehouse"}
	b.SetBytes(int64(total))
	b.ReportAllocs()
	for b.Loop() {
		for i, d := range files {
			targets := manifestTargets
			if filepath.Base(paths[i])[:5] == "snap-" {
				targets = manifestListTargets
			}
			if _, _, err := RewriteAvro(d, targets, cfg.Replace); err != nil {
				b.Fatal(err)
			}
		}
	}
}
