package migrate

import (
	"bytes"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"encoding/json/jsontext"
	"encoding/json/v2"
)

// RewriteConfig mirrors rewrite/config.py.
type RewriteConfig struct{ Src, Dst string }

func NewRewriteConfig(src, dst string) (RewriteConfig, error) {
	if src == "" || dst == "" {
		return RewriteConfig{}, errors.New("Prefix must not be empty")
	}
	if !strings.HasPrefix(dst, "s3://") && !strings.HasPrefix(dst, "s3a://") {
		return RewriteConfig{}, fmt.Errorf("Destination prefix must start with s3:// or s3a://: %q", dst)
	}
	return RewriteConfig{strings.TrimRight(src, "/"), strings.TrimRight(dst, "/")}, nil
}

func (c RewriteConfig) Replace(p string) string {
	if strings.HasPrefix(p, c.Src) {
		return c.Dst + p[len(c.Src):]
	}
	return p
}

// ParseS3URI mirrors s3.py parse_s3_uri.
func ParseS3URI(uri string) (bucket, key string, err error) {
	u, err := url.Parse(uri)
	if err != nil || (u.Scheme != "s3" && u.Scheme != "s3a") {
		return "", "", fmt.Errorf("Expected s3:// or s3a:// URI, got: %q", uri)
	}
	if u.Host == "" {
		return "", "", fmt.Errorf("Missing bucket in URI: %q", uri)
	}
	return u.Host, strings.TrimLeft(u.Path, "/"), nil
}

// DeriveGlueNames mirrors catalog/glue_registrar.py derive_glue_names.
func DeriveGlueNames(tableLocation string) (string, string, error) {
	_, key, err := ParseS3URI(tableLocation)
	if err != nil {
		return "", "", err
	}
	var parts []string
	for _, p := range strings.Split(strings.TrimRight(key, "/"), "/") {
		if p != "" {
			parts = append(parts, p)
		}
	}
	switch {
	case len(parts) >= 3:
		return parts[len(parts)-2], parts[len(parts)-1], nil
	case len(parts) >= 1:
		return "default", parts[len(parts)-1], nil
	}
	return "", "", fmt.Errorf("Cannot derive Glue names from table_location: %q", tableLocation)
}

var (
	newStyleVersion = regexp.MustCompile(`^(\d+)-`)
	oldStyleVersion = regexp.MustCompile(`^v(\d+)\.metadata\.json$`)
)

// parseVersion mirrors discovery/locator.py _parse_version.
func parseVersion(filename string) int64 {
	for _, re := range []*regexp.Regexp{newStyleVersion, oldStyleVersion} {
		if m := re.FindStringSubmatch(filename); m != nil {
			v, err := strconv.ParseInt(m[1], 10, 64)
			if err == nil {
				return v
			}
		}
	}
	return -1
}

func baseName(p string) string { return p[strings.LastIndexByte(p, '/')+1:] }

// resolveAvroKey mirrors discovery/reader.py resolve_avro_key.
func resolveAvroKey(uri, tablePrefix string) string {
	return strings.TrimRight(tablePrefix, "/") + "/metadata/" + baseName(uri)
}

// decompressMetadata mirrors discovery/compression.py.
func decompressMetadata(data []byte, key string) ([]byte, error) {
	name := baseName(key)
	if strings.HasSuffix(name, ".gz.metadata.json") {
		r, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, err
		}
		return io.ReadAll(r)
	}
	if strings.HasSuffix(name, ".metadata.json") {
		stem := strings.TrimSuffix(name, ".metadata.json")
		if i := strings.LastIndexByte(stem, '.'); i >= 0 && isAlnum(stem[i+1:]) {
			return nil, fmt.Errorf("Cannot determine compression for metadata file %q. Supported compression extensions: ['.gz']", name)
		}
		return data, nil
	}
	return nil, fmt.Errorf("Cannot determine compression for metadata file %q. Supported compression extensions: ['.gz']", name)
}

func isAlnum(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z') {
			return false
		}
	}
	return true
}

// remapKeyToMigrated mirrors rewrite/engine.py remap_key_to_migrated.
func remapKeyToMigrated(key, tablePrefix string) string {
	prefix := strings.TrimRight(tablePrefix, "/")
	suffix := key
	if strings.HasPrefix(key, prefix+"/") {
		suffix = key[len(prefix)+1:]
	}
	if strings.HasSuffix(suffix, ".gz.metadata.json") {
		suffix = strings.TrimSuffix(suffix, ".gz.metadata.json") + ".metadata.json"
	}
	return prefix + "/_migrated/" + suffix
}

// remapToMigratedDir maps <root>/metadata/x to <root>/_migrated/metadata/x.
func remapToMigratedDir(p, dstRoot string) string {
	old := dstRoot + "/metadata/"
	if dstRoot != "" && strings.HasPrefix(p, old) {
		return dstRoot + "/_migrated/metadata/" + p[len(old):]
	}
	return p
}

// Metadata is a parsed metadata.json; values stay raw so numbers (int64
// snapshot ids) and unknown fields round-trip exactly.
type Metadata map[string]jsontext.Value

type entry = map[string]jsontext.Value

func (m Metadata) str(k string) string {
	var s string
	_ = json.Unmarshal(m[k], &s)
	return s
}

func (m Metadata) entries(k string) ([]entry, error) {
	var out []entry
	if v, ok := m[k]; ok && string(v) != "null" {
		if err := json.Unmarshal(v, &out); err != nil {
			return nil, fmt.Errorf("metadata.json %q: %w", k, err)
		}
	}
	return out, nil
}

func strField(e entry, k string) (string, bool) {
	var s string
	v, ok := e[k]
	if !ok || json.Unmarshal(v, &s) != nil {
		return "", false
	}
	return s, true
}

func setStr(e entry, k, s string) {
	v, _ := json.Marshal(s)
	e[k] = v
}

// ManifestListURIs returns deduplicated manifest-list URIs of all snapshots.
func (m Metadata) ManifestListURIs() ([]string, error) {
	snaps, err := m.entries("snapshots")
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var uris []string
	for _, s := range snaps {
		if u, ok := strField(s, "manifest-list"); ok && u != "" && !seen[u] {
			seen[u] = true
			uris = append(uris, u)
		}
	}
	return uris, nil
}

// RewriteMetadata mirrors rewrite_metadata_json + _remap_snapshot_manifest_lists.
// Returns the rewritten document, its indented JSON and the dst table root.
func RewriteMetadata(m Metadata, cfg RewriteConfig) (Metadata, []byte, string, error) {
	out := make(Metadata, len(m))
	for k, v := range m {
		out[k] = v
	}
	loc := cfg.Replace(m.str("location"))
	v, _ := json.Marshal(loc)
	out["location"] = v
	dstRoot := strings.TrimRight(loc, "/")

	for _, g := range []struct {
		list, field string
		remap       bool
	}{
		{"snapshots", "manifest-list", true},
		{"metadata-log", "metadata-file", false},
		{"statistics", "statistics-path", false},
		{"partition-statistics", "statistics-path", false},
	} {
		es, err := m.entries(g.list)
		if err != nil {
			return nil, nil, "", err
		}
		if es == nil {
			continue
		}
		for _, e := range es {
			if s, ok := strField(e, g.field); ok {
				s = cfg.Replace(s)
				if g.remap {
					s = remapToMigratedDir(s, dstRoot)
				}
				setStr(e, g.field, s)
			}
		}
		raw, err := json.Marshal(es, json.Deterministic(true))
		if err != nil {
			return nil, nil, "", err
		}
		out[g.list] = raw
	}
	b, err := json.Marshal(out, json.Deterministic(true), jsontext.WithIndent("  "))
	return out, b, dstRoot, err
}

var requiredFields = []string{"current-snapshot-id", "location", "snapshots"}
