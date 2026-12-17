// Copyright © 2026 Meroxa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package typedparquet

import (
	"bytes"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/conduitio/conduit-commons/opencdc"
)

// Column names of an object. operation, position, key and metadata are the
// default layout's columns with the same content; payload is typed.
const (
	ColOperation = "operation"
	ColPosition  = "position"
	ColKey       = "key"
	ColMetadata  = "metadata"
	ColPayload   = "payload"
	ColBefore    = "before"
)

// Schema is the envelope layout: the default layout's columns operation,
// position, key and metadata, and a payload struct column built by Columns
// from the record's payload schema. An object in which any record carries a
// before image has one more column, before, of the payload's type; objects
// without before images are unchanged.
type Schema struct {
	Subject     string
	Version     int
	payload     *Columns
	before      *Columns
	arrow       *arrow.Schema
	arrowBefore *arrow.Schema
}

// Compile maps an Avro payload schema to the object schema. The root must
// be a record.
func Compile(subject string, version int, avroText []byte) (*Schema, error) {
	cols, err := CompileColumns(ColPayload, avroText)
	if err != nil {
		var e *Error
		if errors.As(err, &e) && e.Path == ColPayload && strings.HasPrefix(e.Rule, "the schema ") {
			e.Rule = fmt.Sprintf("the payload schema %s:%d%s", subject, version, strings.TrimPrefix(e.Rule, "the schema"))
		}
		return nil, err
	}
	// The before image has the payload's schema (Conduit's payload schema
	// describes Payload.Before and Payload.After); compiled again so its
	// refusals name the before column.
	before, err := CompileColumns(ColBefore, avroText)
	if err != nil {
		return nil, err
	}
	meta := arrow.MapOf(arrow.BinaryTypes.String, arrow.BinaryTypes.String)
	fields := []arrow.Field{
		{Name: ColOperation, Type: arrow.BinaryTypes.String},
		{Name: ColPosition, Type: arrow.BinaryTypes.Binary},
		{Name: ColKey, Type: arrow.BinaryTypes.Binary, Nullable: true},
		{Name: ColMetadata, Type: meta},
		// a delete has no payload
		{Name: ColPayload, Type: arrow.StructOf(cols.Fields()...), Nullable: true},
	}
	withBefore := append(append([]arrow.Field{}, fields...),
		// null for a record without a before image
		arrow.Field{Name: ColBefore, Type: arrow.StructOf(before.Fields()...), Nullable: true})
	return &Schema{Subject: subject, Version: version, payload: cols, before: before,
		arrow: arrow.NewSchema(fields, nil), arrowBefore: arrow.NewSchema(withBefore, nil)}, nil
}

// Arrow returns the Arrow schema of the objects.
func (s *Schema) Arrow() *arrow.Schema { return s.arrow }

// row is a record ready to append.
type row struct {
	op       string
	position []byte
	key      []byte
	metadata map[string]string
	payload  map[string]any // nil: no payload
	before   map[string]any // nil: no before image
}

// Check refuses a record whose payload does not fit the schema exactly.
func (s *Schema) Check(r opencdc.Record) error {
	_, err := s.row(r)
	return err
}

func (s *Schema) row(r opencdc.Record) (row, error) {
	out := row{op: r.Operation.String(), position: r.Position, metadata: r.Metadata}
	if r.Key != nil {
		out.key = r.Key.Bytes()
	}
	switch p := r.Payload.After.(type) {
	case nil:
	case opencdc.RawData:
		// A delete (or a Kafka tombstone) reaches a plugin as empty raw
		// data; it has no payload to type.
		// guard: typed-parquet-raw-payload tests=TestEncode_RefusesRawPayload pkgs=./destination/format/typedparquet
		if len(p) > 0 {
			return row{}, refuse(CodePayloadNotStructured, ColPayload,
				"the payload is raw bytes; typed Parquet needs the payload decoded with its schema (keep sdk.schema.extract.payload.enabled on, the default)")
		}
	case opencdc.StructuredData:
		v, err := s.payload.Normalize(p)
		if err != nil {
			return row{}, err
		}
		out.payload = v
	default:
		return row{}, refuse(CodePayloadNotStructured, ColPayload, "unsupported payload type %T", p)
	}
	// Invariant 6: the before image is stored in its own column, typed like
	// the payload, or the record is refused; it is never dropped.
	var err error
	// guard: typed-parquet-before-image tests=TestEncode_BeforeImage pkgs=./destination/format/typedparquet
	out.before, err = s.beforeRow(r)
	if err != nil {
		return row{}, err
	}
	return out, nil
}

// Codec is a Parquet column codec.
type Codec string

// Codecs.
const (
	CodecNone   Codec = "none"
	CodecGzip   Codec = "gzip"
	CodecSnappy Codec = "snappy"
	CodecZstd   Codec = "zstd"
)

func (c Codec) compression() (compress.Compression, error) {
	switch c {
	case CodecNone:
		return compress.Codecs.Uncompressed, nil
	case CodecGzip:
		return compress.Codecs.Gzip, nil
	case CodecSnappy:
		return compress.Codecs.Snappy, nil
	case CodecZstd:
		return compress.Codecs.Zstd, nil
	}
	return 0, fmt.Errorf("unsupported Parquet codec %q", c)
}

// Encode writes records, all of which must pass Check, as one Parquet object.
func (s *Schema) Encode(records []opencdc.Record, c Codec) ([]byte, error) {
	sch := s.arrow
	for _, r := range records {
		if hasBefore(r) {
			sch = s.arrowBefore
			break
		}
	}
	b := array.NewRecordBuilder(memory.NewGoAllocator(), sch)
	defer b.Release()
	for _, r := range records {
		rw, err := s.row(r)
		if err != nil {
			return nil, err
		}
		b.Field(0).(*array.StringBuilder).Append(rw.op)       //nolint:forcetypeassert // the schema fixes the builder types
		b.Field(1).(*array.BinaryBuilder).Append(rw.position) //nolint:forcetypeassert // see above
		if rw.key == nil {
			b.Field(2).AppendNull()
		} else {
			b.Field(2).(*array.BinaryBuilder).Append(rw.key) //nolint:forcetypeassert // see above
		}
		mb := b.Field(3).(*array.MapBuilder) //nolint:forcetypeassert // see above
		mb.Append(true)
		keys := make([]string, 0, len(rw.metadata))
		for k := range rw.metadata {
			keys = append(keys, k)
		}
		sort.Strings(keys) // deterministic output
		for _, k := range keys {
			mb.KeyBuilder().(*array.StringBuilder).Append(k)               //nolint:forcetypeassert // see above
			mb.ItemBuilder().(*array.StringBuilder).Append(rw.metadata[k]) //nolint:forcetypeassert // see above
		}
		if err := appendStruct(b.Field(4).(*array.StructBuilder), s.payload, rw.payload); err != nil { //nolint:forcetypeassert // see above
			return nil, err
		}
		if sch == s.arrowBefore {
			if err := appendStruct(b.Field(5).(*array.StructBuilder), s.before, rw.before); err != nil { //nolint:forcetypeassert // see above
				return nil, err
			}
		}
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	return WriteParquet(sch, rec, c)
}

// beforeRow normalizes the record's before image; nil when it has none.
func (s *Schema) beforeRow(r opencdc.Record) (map[string]any, error) {
	switch b := r.Payload.Before.(type) {
	case nil:
	case opencdc.RawData:
		if len(b) > 0 {
			return nil, refuse(CodePayloadNotStructured, ColBefore,
				"the before image is raw bytes; typed Parquet needs it decoded with the payload schema (keep sdk.schema.extract.payload.enabled on, the default)")
		}
	case opencdc.StructuredData:
		return s.before.Normalize(b)
	default:
		return nil, refuse(CodePayloadNotStructured, ColBefore, "unsupported before image type %T", b)
	}
	return nil, nil
}

// hasBefore reports whether the record carries a before image.
func hasBefore(r opencdc.Record) bool {
	return r.Payload.Before != nil && len(r.Payload.Before.Bytes()) > 0
}

// appendStruct appends one struct value, or null for a nil map.
func appendStruct(sb *array.StructBuilder, cols *Columns, v map[string]any) error {
	if v == nil {
		sb.AppendNull()
		return nil
	}
	sb.Append(true)
	return cols.Append(StructFieldBuilders(sb), v)
}

// WriteParquet writes one record batch as a Parquet object with codec c. The
// Arrow schema is stored in the file, so readers get the exact Arrow types
// back (time zones, decimal precision).
func WriteParquet(sch *arrow.Schema, rec arrow.RecordBatch, c Codec) ([]byte, error) {
	codec, err := c.compression()
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithCompression(codec), parquet.WithCreatedBy("conduit-connector-s3"))
	w, err := pqarrow.NewFileWriter(sch, &buf, props, pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()))
	if err != nil {
		return nil, fmt.Errorf("parquet writer: %w", err)
	}
	if err := w.Write(rec); err != nil {
		_ = w.Close()
		return nil, fmt.Errorf("parquet write: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("parquet close: %w", err)
	}
	return buf.Bytes(), nil
}

// appendValue writes a normalized value. It fails only on a value normalize
// did not produce, which is a bug: the whole object is then not written.
//
//nolint:gocyclo,funlen // one case per column kind
func appendValue(b array.Builder, n *node, v any) error {
	if v == nil {
		b.AppendNull()
		return nil
	}
	ok := true
	switch n.kind {
	case kBool:
		x, k := v.(bool)
		ok = k
		b.(*array.BooleanBuilder).Append(x) //nolint:forcetypeassert // the node fixes the builder type
	case kInt32:
		x, k := v.(int32)
		ok = k
		b.(*array.Int32Builder).Append(x) //nolint:forcetypeassert // see above
	case kInt64:
		x, k := v.(int64)
		ok = k
		b.(*array.Int64Builder).Append(x) //nolint:forcetypeassert // see above
	case kFloat32:
		x, k := v.(float32)
		ok = k
		b.(*array.Float32Builder).Append(x) //nolint:forcetypeassert // see above
	case kFloat64:
		x, k := v.(float64)
		ok = k
		b.(*array.Float64Builder).Append(x) //nolint:forcetypeassert // see above
	case kString, kEnum:
		x, k := v.(string)
		ok = k
		b.(*array.StringBuilder).Append(x) //nolint:forcetypeassert // see above
	case kBinary:
		x, k := v.([]byte)
		ok = k
		b.(*array.BinaryBuilder).Append(x) //nolint:forcetypeassert // see above
	case kFixed:
		x, k := v.([]byte)
		ok = k
		b.(*array.FixedSizeBinaryBuilder).Append(x) //nolint:forcetypeassert // see above
	case kDecimal:
		x, k := v.(*big.Int)
		ok = k
		if !k {
			break
		}
		switch db := b.(type) {
		case *array.Decimal128Builder:
			db.Append(decimal128.FromBigInt(x))
		case *array.Decimal256Builder:
			db.Append(decimal256.FromBigInt(x))
		default:
			ok = false
		}
	case kDate:
		x, k := v.(int32)
		ok = k
		b.(*array.Date32Builder).Append(arrow.Date32(x)) //nolint:forcetypeassert // see above
	case kTimeMillis:
		x, k := v.(int32)
		ok = k
		b.(*array.Time32Builder).Append(arrow.Time32(x)) //nolint:forcetypeassert // see above
	case kTimeMicros:
		x, k := v.(int64)
		ok = k
		b.(*array.Time64Builder).Append(arrow.Time64(x)) //nolint:forcetypeassert // see above
	case kTimestamp:
		x, k := v.(arrow.Timestamp)
		ok = k
		b.(*array.TimestampBuilder).Append(x) //nolint:forcetypeassert // see above
	case kStruct:
		m, k := v.(map[string]any)
		if !k {
			return fmt.Errorf("typed parquet: %T in a struct column", v)
		}
		sb := b.(*array.StructBuilder) //nolint:forcetypeassert // see above
		sb.Append(true)
		for i, f := range n.fields {
			if err := appendValue(sb.FieldBuilder(i), f.node, m[f.name]); err != nil {
				return err
			}
		}
	case kList:
		l, k := v.([]any)
		if !k {
			return fmt.Errorf("typed parquet: %T in a list column", v)
		}
		lb := b.(*array.ListBuilder) //nolint:forcetypeassert // see above
		lb.Append(true)
		for _, e := range l {
			if err := appendValue(lb.ValueBuilder(), n.elem, e); err != nil {
				return err
			}
		}
	case kMap:
		m, k := v.(map[string]any)
		if !k {
			return fmt.Errorf("typed parquet: %T in a map column", v)
		}
		mb := b.(*array.MapBuilder) //nolint:forcetypeassert // see above
		mb.Append(true)
		keys := make([]string, 0, len(m))
		for key := range m {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			mb.KeyBuilder().(*array.StringBuilder).Append(key) //nolint:forcetypeassert // see above
			if err := appendValue(mb.ItemBuilder(), n.elem, m[key]); err != nil {
				return err
			}
		}
	}
	if !ok {
		return fmt.Errorf("typed parquet: %T in a column of kind %d", v, n.kind)
	}
	return nil
}
