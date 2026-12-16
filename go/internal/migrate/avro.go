package migrate

// Avro Object Container File transcoder.
//
// Instead of decoding every record into generic maps and re-encoding (what the
// Python tool does with fastavro), we walk the binary datum guided by the
// writer schema and byte-copy every subtree that holds no path to rewrite.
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

	"encoding/json/v2"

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

// ---- schema parsing ----

type schemaParser struct{ named map[string]*node }

func parseSchema(raw []byte) (*node, error) {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, fmt.Errorf("invalid avro schema: %w", err)
	}
	p := &schemaParser{named: map[string]*node{}}
	return p.parse(v, "")
}

func fullName(name, ns string) string {
	if strings.Contains(name, ".") || ns == "" {
		return name
	}
	return ns + "." + name
}

func (p *schemaParser) parse(v any, ns string) (*node, error) {
	switch s := v.(type) {
	case string:
		return p.primitive(s, ns)
	case []any:
		u := &node{kind: kUnion}
		for _, b := range s {
			n, err := p.parse(b, ns)
			if err != nil {
				return nil, err
			}
			u.branches = append(u.branches, n)
		}
		return u, nil
	case map[string]any:
		typ, _ := s["type"].(string)
		if typ == "" { // {"type": {...}} or {"type": [...]}
			return p.parse(s["type"], ns)
		}
		name, _ := s["name"].(string)
		if nsv, ok := s["namespace"].(string); ok {
			ns = nsv
		}
		switch typ {
		case "record", "error":
			n := &node{kind: kRecord}
			fn := fullName(name, ns)
			if i := strings.LastIndex(fn, "."); i >= 0 {
				ns = fn[:i]
			}
			p.register(fn, n)
			fs, _ := s["fields"].([]any)
			for _, f := range fs {
				fm, ok := f.(map[string]any)
				if !ok {
					return nil, errors.New("invalid avro record field")
				}
				fname, _ := fm["name"].(string)
				fnode, err := p.parse(fm["type"], ns)
				if err != nil {
					return nil, err
				}
				n.fields = append(n.fields, field{fname, fnode})
			}
			return n, nil
		case "enum":
			n := &node{kind: kEnum}
			p.register(fullName(name, ns), n)
			return n, nil
		case "fixed":
			size, _ := s["size"].(float64)
			n := &node{kind: kFixed, size: int(size)}
			p.register(fullName(name, ns), n)
			return n, nil
		case "array":
			c, err := p.parse(s["items"], ns)
			return &node{kind: kArray, child: c}, err
		case "map":
			c, err := p.parse(s["values"], ns)
			return &node{kind: kMap, child: c}, err
		default: // primitive with logicalType etc.
			return p.primitive(typ, ns)
		}
	}
	return nil, fmt.Errorf("unsupported avro schema element %T", v)
}

func (p *schemaParser) register(fn string, n *node) {
	p.named[fn] = n
	if i := strings.LastIndex(fn, "."); i >= 0 {
		p.named[fn[i+1:]] = n // tolerate unqualified references
	}
}

func (p *schemaParser) primitive(s, ns string) (*node, error) {
	switch s {
	case "null":
		return &node{kind: kNull}, nil
	case "boolean":
		return &node{kind: kBoolean}, nil
	case "int", "long":
		return &node{kind: kInt}, nil
	case "float":
		return &node{kind: kFloat}, nil
	case "double":
		return &node{kind: kDouble}, nil
	case "bytes", "string":
		return &node{kind: kBytes}, nil
	}
	if n := p.named[fullName(s, ns)]; n != nil {
		return n, nil
	}
	if n := p.named[s]; n != nil {
		return n, nil
	}
	return nil, fmt.Errorf("unknown avro type %q", s)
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
	flateWriters = sync.Pool{New: func() any { w, _ := flate.NewWriter(nil, flate.DefaultCompression); return w }}
)

func decompress(codec string, b []byte) ([]byte, error) {
	switch codec {
	case "null":
		return b, nil
	case "deflate":
		r := flate.NewReader(bytes.NewReader(b))
		defer r.Close()
		return io.ReadAll(r)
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
