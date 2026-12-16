package migrate

import (
	"bytes"
	"compress/gzip"
	"strings"
	"testing"

	"encoding/json/v2"

	"github.com/iskorotkov/avro/v2"
	"github.com/iskorotkov/avro/v2/ocf"
)

const manifestSchema = `{"type":"record","name":"manifest_entry","fields":[
 {"name":"status","type":"int","field-id":0},
 {"name":"data_file","type":{"type":"record","name":"r2","fields":[
   {"name":"file_path","type":"string","field-id":100},
   {"name":"partition","type":{"type":"record","name":"r102","fields":[{"name":"part","type":["null","long"],"field-id":1000}]},"field-id":102},
   {"name":"referenced_data_file","type":["null","string"],"field-id":143},
   {"name":"tags","type":{"type":"map","values":"string"}}
 ]},"field-id":2}]}`

func TestRewriteAvroManifest(t *testing.T) {
	for _, codec := range []ocf.CodecName{ocf.Null, ocf.Deflate, ocf.Snappy, ocf.ZStandard} {
		var buf bytes.Buffer
		enc, err := ocf.NewEncoder(manifestSchema, &buf, ocf.WithCodec(codec),
			ocf.WithMetadata(map[string][]byte{"format-version": []byte("2"), "content": []byte("data")}),
			ocf.WithEncoderSchemaCache(&avro.SchemaCache{}),
			ocf.WithSchemaMarshaler(func(avro.Schema) ([]byte, error) { return []byte(manifestSchema), nil }))
		if err != nil {
			t.Fatal(err)
		}
		recs := []map[string]any{
			{"status": 1, "data_file": map[string]any{"file_path": "s3a://old/w/t/data/a.parquet",
				"partition":            map[string]any{"part": map[string]any{"long": int64(7)}},
				"referenced_data_file": map[string]any{"string": "s3a://old/w/t/data/b.parquet"},
				"tags":                 map[string]any{"k": "s3a://old/untouched"}}},
			{"status": 2, "data_file": map[string]any{"file_path": "s3a://other/x.parquet",
				"partition": map[string]any{"part": nil}, "referenced_data_file": nil, "tags": map[string]any{}}},
		}
		for _, r := range recs {
			if err := enc.Encode(r); err != nil {
				t.Fatal(err)
			}
		}
		if err := enc.Close(); err != nil {
			t.Fatal(err)
		}

		cfg, _ := NewRewriteConfig("s3a://old/w", "s3://new/w")
		out, gotCodec, err := RewriteAvro(buf.Bytes(), manifestTargets, cfg.Replace)
		if err != nil {
			t.Fatalf("%s: %v", codec, err)
		}
		if gotCodec != string(codec) {
			t.Fatalf("codec %q, want %q", gotCodec, codec)
		}
		dec, err := ocf.NewDecoder(bytes.NewReader(out), ocf.WithDecoderSchemaCache(&avro.SchemaCache{}))
		if err != nil {
			t.Fatal(err)
		}
		md := dec.Metadata()
		if string(md["format-version"]) != "2" || string(md["content"]) != "data" {
			t.Errorf("%s: iceberg header metadata lost: %q", codec, md)
		}
		if !strings.Contains(string(md["avro.schema"]), `"field-id":143`) {
			t.Errorf("%s: field-id attributes stripped from schema", codec)
		}
		var got []map[string]any
		for dec.HasNext() {
			var r map[string]any
			if err := dec.Decode(&r); err != nil {
				t.Fatal(err)
			}
			got = append(got, r)
		}
		df := got[0]["data_file"].(map[string]any)
		if df["file_path"] != "s3://new/w/t/data/a.parquet" {
			t.Errorf("file_path = %v", df["file_path"])
		}
		if ref := unwrap(df["referenced_data_file"]); ref != "s3://new/w/t/data/b.parquet" {
			t.Errorf("referenced_data_file = %v", ref)
		}
		if tag := df["tags"].(map[string]any)["k"]; tag != "s3a://old/untouched" {
			t.Errorf("map value must not be rewritten, got %v", tag)
		}
		if p := unwrap(df["partition"].(map[string]any)["part"]); p != int64(7) {
			t.Errorf("partition = %v", p)
		}
		df2 := got[1]["data_file"].(map[string]any)
		if df2["file_path"] != "s3a://other/x.parquet" || df2["referenced_data_file"] != nil {
			t.Errorf("non-matching record changed: %v", df2)
		}
	}
}

func TestRewriteAvroRejectsGarbage(t *testing.T) {
	if _, _, err := RewriteAvro([]byte("not avro"), manifestTargets, strings.ToUpper); err == nil {
		t.Fatal("expected error")
	}
}

func TestRewriteMetadata(t *testing.T) {
	in := `{"format-version":2,"location":"s3a://old/w/db/t","current-snapshot-id":9007199254740993,
	 "snapshots":[{"snapshot-id":9007199254740993,"manifest-list":"s3a://old/w/db/t/metadata/snap-1.avro"}],
	 "metadata-log":[{"metadata-file":"s3a://old/w/db/t/metadata/v1.metadata.json","timestamp-ms":1}],
	 "statistics":[{"statistics-path":"s3a://old/w/db/t/metadata/s.puffin"}]}`
	var md Metadata
	if err := json.Unmarshal([]byte(in), &md); err != nil {
		t.Fatal(err)
	}
	cfg, _ := NewRewriteConfig("s3a://old/w/", "s3://new/w")
	_, out, root, err := RewriteMetadata(md, cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	for _, want := range []string{
		`"location": "s3://new/w/db/t"`,
		`"manifest-list": "s3://new/w/db/t/_migrated/metadata/snap-1.avro"`,
		`"metadata-file": "s3://new/w/db/t/metadata/v1.metadata.json"`,
		`"statistics-path": "s3://new/w/db/t/metadata/s.puffin"`,
		`9007199254740993`, // int64 beyond float64 precision survives
	} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %s in\n%s", want, s)
		}
	}
	if root != "s3://new/w/db/t" || strings.Contains(s, "s3a://old") {
		t.Errorf("root=%q out=%s", root, s)
	}
	if errs := Validate(&Result{MetadataBytes: out}, cfg.Src); len(errs) != 0 {
		t.Errorf("validate: %v", errs)
	}
}

func TestHelpers(t *testing.T) {
	cases := map[string]int64{"v10.metadata.json": 10, "00047-ab-cd.metadata.json": 47, "foo.metadata.json": -1}
	for name, want := range cases {
		if got := parseVersion(name); got != want {
			t.Errorf("parseVersion(%q)=%d want %d", name, got, want)
		}
	}
	if got := remapKeyToMigrated("w/db/t/metadata/v1.gz.metadata.json", "w/db/t/"); got != "w/db/t/_migrated/metadata/v1.metadata.json" {
		t.Errorf("remapKeyToMigrated = %q", got)
	}
	if db, tb, _ := DeriveGlueNames("s3://b/w/db/t/"); db != "db" || tb != "t" {
		t.Errorf("DeriveGlueNames = %s.%s", db, tb)
	}
	if db, tb, _ := DeriveGlueNames("s3://b/w/t"); db != "default" || tb != "t" {
		t.Errorf("DeriveGlueNames 2-seg = %s.%s", db, tb)
	}
	if _, _, err := ParseS3URI("hdfs://nn/x"); err == nil {
		t.Error("ParseS3URI accepted hdfs")
	}
	if _, err := NewRewriteConfig("hdfs://nn/w", "/mnt/x"); err == nil {
		t.Error("non-s3 dest accepted")
	}

	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write([]byte(`{}`))
	zw.Close()
	if b, err := decompressMetadata(gz.Bytes(), "m/v1.gz.metadata.json"); err != nil || string(b) != "{}" {
		t.Errorf("gzip decompress: %q %v", b, err)
	}
	if _, err := decompressMetadata(nil, "m/v1.xz.metadata.json"); err == nil {
		t.Error("unknown compression accepted")
	}
}

// unwrap returns the value of a union in either avro-library form: bare or {type: v}.
func unwrap(v any) any {
	if m, ok := v.(map[string]any); ok && len(m) == 1 {
		for _, x := range m {
			return x
		}
	}
	return v
}
