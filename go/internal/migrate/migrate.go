package migrate

// Shared migration core: Go port of src/iceberg_migrate/core.py.
// Same six steps (discover, rewrite, validate, write, register, summarize) and
// the same failure model (ADR-0002): FatalError before any write, PartialError
// after one. Differences: S3 reads/writes and Avro rewrites run concurrently
// (bounded by Params.Concurrency); the write order stays bottom-up by layer.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"encoding/json/jsontext"
	"encoding/json/v2"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"golang.org/x/sync/errgroup"
)

type Params struct {
	TableLocation, SourcePrefix, DestPrefix string
	GlueDatabase, GlueTable                 string
	DryRun, Verbose                         bool
	AWSRegion                               string
	Concurrency                             int
}

// Summary mirrors output/formatter.py MigrationSummary.
type Summary struct {
	SourcePrefix, DestPrefix, TableLocation string
	ManifestsWritten, ManifestListsWritten  int
	MetadataWritten, PathsRewritten         int
	GlueDatabase, GlueTable, GlueAction     string
	MetadataS3Key                           string
	Duration                                time.Duration
	DryRun                                  bool
	Status                                  string
	VerboseLines                            []string
}

type FatalError struct{ Err error }

func (e *FatalError) Error() string { return e.Err.Error() }
func (e *FatalError) Unwrap() error { return e.Err }

type PartialError struct {
	Err     error
	Summary *Summary
}

func (e *PartialError) Error() string { return e.Err.Error() }
func (e *PartialError) Unwrap() error { return e.Err }

type file struct {
	key  string // migrated key
	data []byte
}

// Result is the in-memory rewrite output (rewrite/engine.py RewriteResult).
type Result struct {
	MetadataKey   string
	Metadata      Metadata
	MetadataBytes []byte
	ManifestLists []file
	Manifests     []file
}

type s3API interface {
	GetObject(context.Context, *s3.GetObjectInput, ...func(*s3.Options)) (*s3.GetObjectOutput, error)
	PutObject(context.Context, *s3.PutObjectInput, ...func(*s3.Options)) (*s3.PutObjectOutput, error)
	ListObjectsV2(context.Context, *s3.ListObjectsV2Input, ...func(*s3.Options)) (*s3.ListObjectsV2Output, error)
}

func loadAWS(ctx context.Context, region string, conns int) (aws.Config, error) {
	return config.LoadDefaultConfig(ctx, config.WithRegion(region),
		config.WithHTTPClient(awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
			t.MaxIdleConnsPerHost = conns
		})))
}

// Run executes the migration; mirrors core.run_migration.
func Run(ctx context.Context, p Params) (*Summary, error) {
	start := time.Now()
	if p.Concurrency < 1 {
		p.Concurrency = 1
	}
	bucket, tableKey, err := ParseS3URI(p.TableLocation)
	if err != nil {
		return nil, &FatalError{err}
	}
	cfg, err := NewRewriteConfig(p.SourcePrefix, p.DestPrefix)
	if err != nil {
		return nil, &FatalError{err}
	}
	db, tbl, err := DeriveGlueNames(p.TableLocation)
	if err != nil {
		return nil, &FatalError{err}
	}
	if p.GlueDatabase != "" {
		db = p.GlueDatabase
	}
	if p.GlueTable != "" {
		tbl = p.GlueTable
	}
	region := p.AWSRegion
	if region == "" {
		region = os.Getenv("AWS_DEFAULT_REGION")
	}
	if region == "" {
		region = "us-east-1"
	}
	awsCfg, err := loadAWS(ctx, region, p.Concurrency)
	if err != nil {
		return nil, &FatalError{err}
	}
	s3c := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		// S3-compatible stores (RustFS, MinIO) behind a custom endpoint need path-style.
		o.UsePathStyle = os.Getenv("AWS_ENDPOINT_URL_S3") != "" || os.Getenv("AWS_ENDPOINT_URL") != ""
	})

	// Phase 1: discovery + rewrite + validation — any error is fatal.
	res, err := Rewrite(ctx, s3c, bucket, tableKey, cfg, p.Concurrency)
	if err != nil {
		return nil, &FatalError{err}
	}
	if errs := Validate(res, cfg.Src); len(errs) > 0 {
		return nil, &FatalError{fmt.Errorf("Validation failed before write: %s", strings.Join(errs, "; "))}
	}
	paths, verbose := countRewrittenPaths(res, cfg.Dst)

	s := &Summary{
		SourcePrefix: p.SourcePrefix, DestPrefix: p.DestPrefix, TableLocation: p.TableLocation,
		PathsRewritten: paths, GlueDatabase: db, GlueTable: tbl,
		MetadataS3Key: res.MetadataKey, DryRun: p.DryRun, Status: "success",
	}
	if p.Verbose {
		s.VerboseLines = verbose
	}

	if p.DryRun {
		s.ManifestsWritten, s.ManifestListsWritten, s.MetadataWritten = len(res.Manifests), len(res.ManifestLists), 1
	} else {
		err = writeAll(ctx, s3c, bucket, res, p.Concurrency, s)
		if err == nil {
			s.GlueAction, err = RegisterOrUpdate(ctx, glue.NewFromConfig(awsCfg), db, tbl,
				"s3://"+bucket+"/"+res.MetadataKey, res.Metadata)
		}
		if err != nil {
			s.Duration = time.Since(start)
			if s.ManifestsWritten+s.ManifestListsWritten+s.MetadataWritten > 0 {
				s.Status = "partial_failure"
				return nil, &PartialError{err, s}
			}
			return nil, &FatalError{err}
		}
	}
	s.Duration = time.Since(start)
	return s, nil
}

func getObject(ctx context.Context, c s3API, bucket, key string) ([]byte, error) {
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		var nsk *s3types.NoSuchKey
		if errors.As(err, &nsk) {
			return nil, fmt.Errorf("s3://%s/%s not found", bucket, key)
		}
		return nil, err
	}
	defer out.Body.Close()
	buf := bytes.NewBuffer(make([]byte, 0, aws.ToInt64(out.ContentLength)+bytes.MinRead))
	_, err = buf.ReadFrom(out.Body)
	return buf.Bytes(), err
}

// findLatestMetadata mirrors discovery/locator.py.
func findLatestMetadata(ctx context.Context, c s3API, bucket, tableKey string) (string, error) {
	prefix := strings.TrimRight(tableKey, "/") + "/metadata/"
	p := s3.NewListObjectsV2Paginator(c, &s3.ListObjectsV2Input{Bucket: &bucket, Prefix: &prefix})
	best, bestV := "", int64(0)
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return "", err
		}
		for _, o := range page.Contents {
			k := aws.ToString(o.Key)
			if name := baseName(k); k != "" && strings.HasSuffix(name, ".metadata.json") {
				if v := parseVersion(name); best == "" || v > bestV {
					best, bestV = k, v
				}
			}
		}
	}
	if best == "" {
		return "", fmt.Errorf("No metadata.json files found under s3://%s/%s", bucket, prefix)
	}
	return best, nil
}

// Rewrite loads every snapshot's manifest list and manifest and rewrites them
// in memory (discovery/reader.py + rewrite/graph_loader.py + rewrite/engine.py).
func Rewrite(ctx context.Context, c s3API, bucket, tableKey string, cfg RewriteConfig, conc int) (*Result, error) {
	tableKey = strings.TrimRight(tableKey, "/")
	mdKey, err := findLatestMetadata(ctx, c, bucket, tableKey)
	if err != nil {
		return nil, err
	}
	raw, err := getObject(ctx, c, bucket, mdKey)
	if err != nil {
		return nil, err
	}
	if raw, err = decompressMetadata(raw, mdKey); err != nil {
		return nil, err
	}
	var md Metadata
	if err := json.Unmarshal(raw, &md); err != nil {
		return nil, fmt.Errorf("invalid metadata.json %s: %w", mdKey, err)
	}

	fv := int64(1)
	if v, ok := md["format-version"]; ok {
		if err := json.Unmarshal(v, &fv); err != nil || fv < 1 || fv > 3 {
			return nil, fmt.Errorf("Unsupported Iceberg format-version %s. Supported versions: [1, 2, 3]", v)
		}
	}

	newMd, mdBytes, dstRoot, err := RewriteMetadata(md, cfg)
	if err != nil {
		return nil, err
	}
	uris, err := md.ManifestListURIs()
	if err != nil {
		return nil, err
	}

	// Manifest lists: dedupe by resolved key, fetch + rewrite concurrently.
	var mlKeys []string
	seen := map[string]bool{}
	for _, u := range uris {
		if k := resolveAvroKey(u, tableKey); !seen[k] {
			seen[k] = true
			mlKeys = append(mlKeys, k)
		}
	}
	mls := make([]file, len(mlKeys))
	mpaths := make([][]string, len(mlKeys))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(conc)
	for i, k := range mlKeys {
		g.Go(func() error {
			data, err := getObject(gctx, c, bucket, k)
			if err != nil {
				return err
			}
			var paths []string
			out, _, err := RewriteAvro(data, manifestListTargets, func(s string) string {
				if s != "" {
					paths = append(paths, s)
				}
				return remapToMigratedDir(cfg.Replace(s), dstRoot)
			})
			if err != nil {
				return fmt.Errorf("%s: %w", k, err)
			}
			mls[i], mpaths[i] = file{remapKeyToMigrated(k, tableKey), out}, paths
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	// Manifests referenced by any manifest list, deduped in first-seen order.
	var mKeys []string
	for _, ps := range mpaths {
		for _, p := range ps {
			if k := resolveAvroKey(p, tableKey); !seen[k] {
				seen[k] = true
				mKeys = append(mKeys, k)
			}
		}
	}
	ms := make([]file, len(mKeys))
	g, gctx = errgroup.WithContext(ctx)
	g.SetLimit(conc)
	for i, k := range mKeys {
		g.Go(func() error {
			data, err := getObject(gctx, c, bucket, k)
			if err != nil {
				return err
			}
			out, _, err := RewriteAvro(data, manifestTargets, cfg.Replace)
			if err != nil {
				return fmt.Errorf("%s: %w", k, err)
			}
			ms[i] = file{remapKeyToMigrated(k, tableKey), out}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	return &Result{
		MetadataKey: remapKeyToMigrated(mdKey, tableKey), Metadata: newMd, MetadataBytes: mdBytes,
		ManifestLists: mls, Manifests: ms,
	}, nil
}

// Validate mirrors validation/validator.py (structural + residual-prefix checks;
// the Python count check compares the rewritten graph with itself, so it is a no-op).
func Validate(r *Result, src string) []string {
	var errs []string
	var m map[string]jsontext.Value
	if err := json.Unmarshal(r.MetadataBytes, &m); err != nil {
		errs = append(errs, fmt.Sprintf("metadata.json is not valid JSON: %v", err))
	} else {
		var missing []string
		for _, f := range requiredFields {
			if _, ok := m[f]; !ok {
				missing = append(missing, "'"+f+"'")
			}
		}
		if len(missing) > 0 {
			errs = append(errs, fmt.Sprintf("Required fields missing from metadata.json: [%s]", strings.Join(missing, ", ")))
		}
	}
	needle := []byte(src)
	n := bytes.Count(r.MetadataBytes, needle)
	for _, fs := range [][]file{r.ManifestLists, r.Manifests} {
		for _, f := range fs {
			n += bytes.Count(f.data, needle)
		}
	}
	if n > 0 {
		errs = append(errs, fmt.Sprintf("Source prefix %q still found %d time(s) in rewritten files", src, n))
	}
	return errs
}

// countRewrittenPaths mirrors output/formatter.py count_rewritten_paths.
func countRewrittenPaths(r *Result, dst string) (int, []string) {
	needle := []byte(dst)
	total := 0
	var lines []string
	count := func(key string, data []byte) {
		if n := bytes.Count(data, needle); n > 0 {
			total += n
			lines = append(lines, fmt.Sprintf("  %s  : %d paths rewritten", baseName(key), n))
		}
	}
	count(r.MetadataKey, r.MetadataBytes)
	for _, f := range r.ManifestLists {
		count(f.key, f.data)
	}
	for _, f := range r.Manifests {
		count(f.key, f.data)
	}
	return total, lines
}

// writeAll mirrors writer/s3_writer.py: manifests, then manifest lists, then
// metadata.json last. Each layer is uploaded concurrently; counts land in s.
func writeAll(ctx context.Context, c s3API, bucket string, r *Result, conc int, s *Summary) error {
	put := func(ctx context.Context, f file) error {
		_, err := c.PutObject(ctx, &s3.PutObjectInput{
			Bucket: &bucket, Key: &f.key, Body: bytes.NewReader(f.data), ContentLength: aws.Int64(int64(len(f.data))),
		})
		return err
	}
	layer := func(fs []file, written *int) error {
		var n atomic.Int64
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(conc)
		for _, f := range fs {
			g.Go(func() error {
				if err := put(gctx, f); err != nil {
					return err
				}
				n.Add(1)
				return nil
			})
		}
		err := g.Wait()
		*written = int(n.Load())
		return err
	}
	if err := layer(r.Manifests, &s.ManifestsWritten); err != nil {
		return err
	}
	if err := layer(r.ManifestLists, &s.ManifestListsWritten); err != nil {
		return err
	}
	if err := put(ctx, file{r.MetadataKey, r.MetadataBytes}); err != nil {
		return err
	}
	s.MetadataWritten = 1
	return nil
}

