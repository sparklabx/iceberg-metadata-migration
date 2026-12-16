// Command iceberg-migrate is the Go port of the Python CLI (src/iceberg_migrate/cli.py).
// Same flags, same JSON contract, same exit codes: 0 success, 1 partial, 2 fatal.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"

	"encoding/json/jsontext"
	"encoding/json/v2"

	"github.com/sparklabx/iceberg-metadata-migration/go/internal/migrate"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("iceberg-migrate", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var p migrate.Params
	var jsonOut bool
	fs.StringVar(&p.TableLocation, "table-location", "", "S3 URI of the Iceberg table root (e.g., s3://bucket/warehouse/db/table)")
	fs.StringVar(&p.SourcePrefix, "source-prefix", "", "Original path prefix to replace (e.g., s3a://minio-bucket/warehouse)")
	fs.StringVar(&p.DestPrefix, "dest-prefix", "", "New path prefix (e.g., s3://aws-bucket/warehouse)")
	fs.BoolVar(&p.DryRun, "dry-run", false, "Show planned changes without writing")
	fs.BoolVar(&p.Verbose, "verbose", false, "Print per-file debug output")
	fs.StringVar(&p.GlueDatabase, "glue-database", "", "Glue database name (derived from table_location if omitted)")
	fs.StringVar(&p.GlueTable, "glue-table", "", "Glue table name (derived from table_location if omitted)")
	fs.BoolVar(&jsonOut, "json", false, "Emit machine-readable JSON to stdout; human summary goes to stderr")
	fs.StringVar(&p.AWSRegion, "aws-region", "", "AWS region for Glue (falls back to AWS_DEFAULT_REGION env var)")
	fs.IntVar(&p.Concurrency, "concurrency", 4*runtime.GOMAXPROCS(0), "Max concurrent S3 requests / Avro rewrites (1 = serial, like the Python tool)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	for name, v := range map[string]string{"table-location": p.TableLocation, "source-prefix": p.SourcePrefix, "dest-prefix": p.DestPrefix} {
		if v == "" {
			fmt.Fprintf(stderr, "Missing option '--%s'.\n", name)
			return 2
		}
	}

	errOut := stdout // matches the Python CLI: errors to stderr only in JSON mode
	if jsonOut {
		errOut = stderr
	}
	s, err := migrate.Run(context.Background(), p)
	var partial *migrate.PartialError
	switch {
	case errors.As(err, &partial):
		emit(partial.Summary, jsonOut, stdout, stderr)
		fmt.Fprintf(errOut, "Error: %v\n", err)
		return 1
	case err != nil:
		fmt.Fprintf(errOut, "Fatal error: %v\n", err)
		return 2
	}
	emit(s, jsonOut, stdout, stderr)
	return 0
}

func emit(s *migrate.Summary, jsonOut bool, stdout, stderr io.Writer) {
	if jsonOut {
		b, _ := json.Marshal(summaryDict(s), json.Deterministic(true), jsontext.WithIndent("  "))
		fmt.Fprintln(stdout, string(b))
		renderHuman(s, stderr)
		return
	}
	renderHuman(s, stdout)
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

// summaryDict is the JSON contract of output/formatter.py summary_to_dict.
func summaryDict(s *migrate.Summary) map[string]any {
	return map[string]any{
		"status": s.Status, "dry_run": s.DryRun,
		"source_prefix": s.SourcePrefix, "dest_prefix": s.DestPrefix,
		"table_location": s.TableLocation, "metadata_s3_key": s.MetadataS3Key,
		"counts": map[string]int{
			"manifests_written": s.ManifestsWritten, "manifest_lists_written": s.ManifestListsWritten,
			"metadata_written": s.MetadataWritten, "paths_rewritten": s.PathsRewritten,
		},
		"glue": map[string]any{
			"database": nullable(s.GlueDatabase), "table": nullable(s.GlueTable), "action": nullable(s.GlueAction),
		},
		"duration_seconds": s.Duration.Seconds(),
	}
}

func renderHuman(s *migrate.Summary, w io.Writer) {
	if len(s.VerboseLines) > 0 {
		fmt.Fprintln(w, "Verbose output:")
		for _, l := range s.VerboseLines {
			fmt.Fprintln(w, l)
		}
	}
	title := "Migration complete"
	switch {
	case s.DryRun:
		title = "Dry run -- no files written"
	case s.Status == "partial_failure":
		title = "Migration partial failure"
	case s.Status != "success":
		title = "Migration failed"
	}
	row := func(k, v string) { fmt.Fprintf(w, "  %-24s %s\n", k, v) }
	fmt.Fprintf(w, "== %s ==\n", title)
	row("Source prefix", s.SourcePrefix)
	row("Destination prefix", s.DestPrefix)
	row("Table location", s.TableLocation)
	md := s.MetadataS3Key
	if md == "" {
		md = "(none)"
	}
	row("Metadata file", md)
	if s.DryRun {
		row("Manifests", fmt.Sprintf("%d would be written", s.ManifestsWritten))
		row("Manifest lists", fmt.Sprintf("%d would be written", s.ManifestListsWritten))
		row("Paths", fmt.Sprintf("%d would be rewritten", s.PathsRewritten))
	} else {
		row("Manifests written", fmt.Sprint(s.ManifestsWritten))
		row("Manifest lists written", fmt.Sprint(s.ManifestListsWritten))
		row("Paths rewritten", fmt.Sprint(s.PathsRewritten))
	}
	if s.GlueDatabase != "" && s.GlueTable != "" {
		g := s.GlueDatabase + "." + s.GlueTable
		if s.GlueAction != "" {
			g += " (" + s.GlueAction + ")"
		}
		row("Glue table", g)
	}
	row("Duration", fmt.Sprintf("%.2fs", s.Duration.Seconds()))
}
