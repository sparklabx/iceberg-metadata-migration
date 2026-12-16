package migrate

// Avro Object Container File transcoder.
//
// The writer schema is parsed by github.com/iskorotkov/avro/v2. Records are not
// decoded into generic maps (what the Python tool does with fastavro, and what
// the library's generic API does — 5x slower here, see bench/REPORT.md): we walk the
// binary datum guided by the schema and byte-copy every subtree that holds no
// path to rewrite.
// Only the target string fields are decoded, rewritten and re-encoded. The
// original header metadata (Iceberg's schema / partition-spec / format-version
// keys), schema JSON, codec and sync marker are kept verbatim.

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"strings"
	"sync"

	"github.com/iskorotkov/avro/v2"

	"github.com/klauspost/compress/flate"
	"github.com/klauspost/compress/snappy"
	"github.com/klauspost/compress/zstd"
)

var avroMagic = []byte{'O', 'b', 'j', 1}

type kind uint8

const (
	kNull kind = iota
	kBoolean
	kInt // int and long share the zigzag varint encoding
	kFloat
	kDouble
	kBytes // bytes and string share the length-prefixed encoding
	kFixed
	kEnum
	kArray
	kMap
	kUnion
	kRecord
)

type node struct {
	kind     kind
	size     int     // fixed
	child    *node   // array items / map values
	branches []*node // union
	fields   []field // record
}

type field struct {
	name string
	n    *node
}

// target is a trie of record field names; a leaf marks a string to rewrite.
type target struct {
	leaf     bool
	children map[string]*target
}

func newTarget(paths ...string) *target {
	root := &target{}
	for _, p := range paths {
		t := root
		for _, name := range strings.Split(p, ".") {
			if t.children == nil {
				t.children = map[string]*target{}
			}
			c := t.children[name]
			if c == nil {
				c = &target{}
				t.children[name] = c
			}
			t = c
		}
		t.leaf = true
	}
	return root
}

// Fields rewritten by the Python tool (rewrite/avro_rewriter.py).
var (
	manifestListTargets = newTarget("manifest_path")
	manifestTargets     = newTarget(
		"data_file.file_path",
		"data_file.referenced_data_file",
		"data_file.deletion_vector.path",
		"data_file.deletion_vector.file_location",
	)
)

// ---- schema: parsed and validated by github.com/iskorotkov/avro/v2 ----

// parseSchema lets the avro library parse the writer schema (names, namespaces, named
// references, logical types) and flattens it into the walker's node tree.
// Results are memoised by schema text: a table's manifests share a handful of schemas.
func parseSchema(raw []byte) (*node, error) {
	if n, ok := schemaNodes.Load(string(raw)); ok {
		return n.(*node), nil
	}
	// Fresh cache per file: Iceberg reuses record names (r2, r102) with
	// different shapes across partition specs.
	s, err := avro.ParseBytesWithCache(raw, "", &avro.SchemaCache{})
	if err != nil {
		return nil, fmt.Errorf("invalid avro schema: %w", err)
	}
	n := toNode(s, map[avro.Schema]*node{})
	schemaNodes.Store(string(raw), n)
	return n, nil
}

var schemaNodes sync.Map // schema JSON -> *node (immutable once built)

func toNode(s avro.Schema, seen map[avro.Schema]*node) *node {
	if r, ok := s.(*avro.RefSchema); ok {
		s = r.Schema()
	}
	if n := seen[s]; n != nil { // recursive / repeated named types
		return n
	}
	n := &node{}
	seen[s] = n
	switch s := s.(type) {
	case *avro.RecordSchema:
		n.kind = kRecord
		for _, f := range s.Fields() {
			n.fields = append(n.fields, field{f.Name(), toNode(f.Type(), seen)})
		}
	case *avro.UnionSchema:
		n.kind = kUnion
		for _, b := range s.Types() {
			n.branches = append(n.branches, toNode(b, seen))
		}
	case *avro.ArraySchema:
		n.kind, n.child = kArray, toNode(s.Items(), seen)
	case *avro.MapSchema:
		n.kind, n.child = kMap, toNode(s.Values(), seen)
	case *avro.FixedSchema:
		n.kind, n.size = kFixed, s.Size()
	case *avro.EnumSchema:
		n.kind = kEnum
	default:
		n.kind = map[avro.Type]kind{
			avro.Null: kNull, avro.Boolean: kBoolean, avro.Int: kInt, avro.Long: kInt,
			avro.Float: kFloat, avro.Double: kDouble, avro.Bytes: kBytes, avro.String: kBytes,
		}[s.Type()]
	}
	return n
}

// ---- binary walker ----

var errShort = errors.New("avro: truncated data")

type walker struct {
	in      []byte
	pos     int
	out     []byte
	rewrite func(string) string
}

func (w *walker) long() int64 {
	v, n := binary.Varint(w.in[w.pos:])
	if n <= 0 {
		panic(errShort)
	}
	w.pos += n
	return v
}

func (w *walker) advance(n int64) {
	if n < 0 || int64(len(w.in)-w.pos) < n {
		panic(errShort)
	}
	w.pos += int(n)
}

// skip advances past one datum without producing output.
func (w *walker) skip(n *node) {
	switch n.kind {
	case kNull:
	case kBoolean:
		w.advance(1)
	case kInt, kEnum:
		w.long()
	case kFloat:
		w.advance(4)
	case kDouble:
		w.advance(8)
	case kBytes:
		w.advance(w.long())
	case kFixed:
		w.advance(int64(n.size))
	case kArray, kMap:
		for {
			c := w.long()
			if c == 0 {
				break
			}
			if c < 0 { // block carries its byte size: jump over it
				w.long()
				c = -c
			}
			for ; c > 0; c-- {
				if n.kind == kMap {
					w.advance(w.long())
				}
				w.skip(n.child)
			}
		}
	case kUnion:
		i := w.long()
		if i < 0 || i >= int64(len(n.branches)) {
			panic(fmt.Errorf("avro: union index %d out of range", i))
		}
		w.skip(n.branches[i])
	case kRecord:
		for _, f := range n.fields {
			w.skip(f.n)
		}
	}
}

// copyDatum transcodes one datum; subtrees with no target are byte-copied.
func (w *walker) copyDatum(n *node, t *target) {
	if t == nil {
		start := w.pos
		w.skip(n)
		w.out = append(w.out, w.in[start:w.pos]...)
		return
	}
	switch n.kind {
	case kRecord:
		for _, f := range n.fields {
			w.copyDatum(f.n, t.children[f.name])
		}
	case kUnion:
		start := w.pos
		i := w.long()
		if i < 0 || i >= int64(len(n.branches)) {
			panic(fmt.Errorf("avro: union index %d out of range", i))
		}
		w.out = append(w.out, w.in[start:w.pos]...)
		w.copyDatum(n.branches[i], t)
	case kBytes:
		if !t.leaf {
			w.copyDatum(n, nil)
			return
		}
		l := w.long()
		start := w.pos
		w.advance(l)
		s := w.rewrite(string(w.in[start:w.pos]))
		w.out = binary.AppendVarint(w.out, int64(len(s)))
		w.out = append(w.out, s...)
	default: // arrays, maps, scalars: the Python tool never descends into these
		w.copyDatum(n, nil)
	}
}

// ---- container file ----

type kv struct {
	key string
	val []byte
}

// RewriteAvro rewrites the target string fields of every record in an Avro
// OCF file. rewrite receives each original value and returns its replacement.
// Returns the new file and the codec name.
func RewriteAvro(data []byte, targets *target, rewrite func(string) string) (out []byte, codec string, err error) {
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(error)
			if !ok {
				e = fmt.Errorf("%v", r)
			}
			err = e
		}
	}()
	if !bytes.HasPrefix(data, avroMagic) {
		return nil, "", errors.New("not an Avro object container file")
	}
	w := &walker{in: data, pos: len(avroMagic)}

	// Header metadata map<bytes>.
	var meta []kv
	for {
		c := w.long()
		if c == 0 {
			break
		}
		if c < 0 {
			w.long()
			c = -c
		}
		for ; c > 0; c-- {
			kl := w.long()
			ks := w.pos
			w.advance(kl)
			vl := w.long()
			vs := w.pos
			w.advance(vl)
			meta = append(meta, kv{string(data[ks : ks+int(kl)]), data[vs : vs+int(vl)]})
		}
	}
	w.advance(16)
	sync := data[w.pos-16 : w.pos]

	var schemaRaw []byte
	codec = "null"
	for _, m := range meta {
		switch m.key {
		case "avro.schema":
			schemaRaw = m.val
		case "avro.codec":
			if len(m.val) > 0 {
				codec = string(m.val)
			}
		}
	}
	if schemaRaw == nil {
		return nil, "", errors.New("Avro file has no embedded writer schema — invalid for Iceberg metadata")
	}
	root, err := parseSchema(schemaRaw)
	if err != nil {
		return nil, "", err
	}

	// Copy the header verbatim (same metadata, same sync marker).
	out = make([]byte, 0, len(data)+len(data)/8)
	out = append(out, data[:w.pos]...)

	bw := &walker{rewrite: rewrite}
	for w.pos < len(data) {
		count := w.long()
		size := w.long()
		start := w.pos
		w.advance(size)
		block, err := decompress(codec, data[start:w.pos])
		if err != nil {
			return nil, "", err
		}
		w.advance(16)
		if !bytes.Equal(data[w.pos-16:w.pos], sync) {
			return nil, "", errors.New("avro: sync marker mismatch")
		}

		bw.in, bw.pos, bw.out = block, 0, bw.out[:0]
		for i := int64(0); i < count; i++ {
			bw.copyDatum(root, targets)
		}
		if bw.pos != len(block) {
			return nil, "", errors.New("avro: trailing bytes in block")
		}
		enc, err := compress(codec, bw.out)
		if err != nil {
			return nil, "", err
		}
		out = binary.AppendVarint(out, count)
		out = binary.AppendVarint(out, int64(len(enc)))
		out = append(out, enc...)
		out = append(out, sync...)
	}
	return out, codec, nil
}

// ---- codecs ----

var (
	zdec, _      = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0))
	zenc, _      = zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	flateReaders = sync.Pool{New: func() any { return flate.NewReader(bytes.NewReader(nil)) }}
	flateWriters = sync.Pool{New: func() any { w, _ := flate.NewWriter(nil, flate.DefaultCompression); return w }}
)

func decompress(codec string, b []byte) ([]byte, error) {
	switch codec {
	case "null":
		return b, nil
	case "deflate":
		r := flateReaders.Get().(io.ReadCloser)
		defer flateReaders.Put(r)
		if err := r.(flate.Resetter).Reset(bytes.NewReader(b), nil); err != nil {
			return nil, err
		}
		out := bytes.NewBuffer(make([]byte, 0, 4*len(b)))
		_, err := out.ReadFrom(r)
		return out.Bytes(), err
	case "snappy":
		if len(b) < 4 {
			return nil, errShort
		}
		d, err := snappy.Decode(nil, b[:len(b)-4])
		if err != nil {
			return nil, err
		}
		if crc32.ChecksumIEEE(d) != binary.BigEndian.Uint32(b[len(b)-4:]) {
			return nil, errors.New("avro: snappy CRC mismatch")
		}
		return d, nil
	case "zstandard":
		return zdec.DecodeAll(b, nil)
	}
	return nil, fmt.Errorf("unsupported avro codec %q", codec)
}

func compress(codec string, b []byte) ([]byte, error) {
	switch codec {
	case "null":
		return bytes.Clone(b), nil
	case "deflate":
		var buf bytes.Buffer
		fw := flateWriters.Get().(*flate.Writer)
		defer flateWriters.Put(fw)
		fw.Reset(&buf)
		if _, err := fw.Write(b); err != nil {
			return nil, err
		}
		if err := fw.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	case "snappy":
		e := snappy.Encode(nil, b)
		return binary.BigEndian.AppendUint32(e, crc32.ChecksumIEEE(b)), nil
	case "zstandard":
		return zenc.EncodeAll(b, nil), nil
	}
	return nil, fmt.Errorf("unsupported avro codec %q", codec)
}
