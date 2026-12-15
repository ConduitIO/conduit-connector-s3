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
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/iskorotkov/avro/v2"
)

// Stable error codes. They start the error message.
const (
	// CodeSchemaMissing: typed Parquet needs a payload schema and the record
	// carries none.
	CodeSchemaMissing = "s3.destination.parquet_schema_missing"
	// CodeSchemaUnsupported: the payload schema has a type that cannot be a
	// Parquet column without changing values.
	CodeSchemaUnsupported = "s3.destination.parquet_schema_unsupported"
	// CodeValueMismatch: a value does not fit its column exactly.
	CodeValueMismatch = "s3.destination.parquet_value_mismatch"
	// CodePayloadNotStructured: the payload is raw bytes, not decoded with
	// its schema.
	CodePayloadNotStructured = "s3.destination.parquet_payload_not_structured"
)

// Error is a coded refusal. Path is the column path, for example
// "payload.actor.user.uid" or "payload.tags[]".
type Error struct {
	Code string
	Path string
	Rule string
}

func (e *Error) Error() string {
	if e.Path == "" {
		return e.Code + ": " + e.Rule
	}
	return e.Code + ": " + e.Path + ": " + e.Rule
}

func refuse(code, path, format string, args ...any) *Error {
	return &Error{Code: code, Path: path, Rule: fmt.Sprintf(format, args...)}
}

// joinPath appends a field to a column path; the top level has no prefix.
func joinPath(path, name string) string {
	if path == "" {
		return name
	}
	return path + "." + name
}

// maxDepth is the deepest nesting of records, lists and maps compiled.
const maxDepth = 64

type kind int

const (
	kBool kind = iota
	kInt32
	kInt64
	kFloat32
	kFloat64
	kString
	kEnum
	kBinary
	kFixed
	kDecimal
	kDate
	kTimeMillis
	kTimeMicros
	kTimestamp // unit in node.unit
	kStruct
	kList
	kMap
)

// node is one column of the payload, compiled from the Avro schema.
type node struct {
	kind     kind
	nullable bool
	typ      arrow.DataType

	// names are the Avro full and short name of a named type (record, enum,
	// fixed); see unwrapUnion.
	names map[string]bool
	// kEnum
	symbols map[string]bool
	// kFixed
	size int
	// kDecimal
	precision, scale int
	// kTimestamp
	unit arrow.TimeUnit
	// kStruct
	fields []*field
	byName map[string]*field
	// kList (elem), kMap (values)
	elem *node
}

type field struct {
	name string
	node *node
}

// compile maps an Avro schema to a column. stack holds the records being
// compiled, to refuse recursion.
//
//nolint:gocyclo // one case per Avro or Arrow type
func compile(s avro.Schema, path string, stack map[string]bool) (*node, error) {
	// A bound on nesting, so that a schema the checks below miss still ends
	// in an error rather than a stack overflow.
	if strings.Count(path, ".")+strings.Count(path, "[")+strings.Count(path, "{") > maxDepth {
		return nil, refuse(CodeSchemaUnsupported, path, "nested deeper than %d levels", maxDepth)
	}
	switch t := s.(type) {
	case *avro.RefSchema:
		return compile(t.Schema(), path, stack)
	case *avro.UnionSchema:
		types := t.Types()
		var inner avro.Schema
		nulls := 0
		for _, x := range types {
			if x.Type() == avro.Null {
				nulls++
				continue
			}
			// guard: typed-parquet-union-one-type tests=TestCompile_RefusesUnsupported pkgs=./destination/format/typedparquet
			if inner != nil {
				return nil, refuse(CodeSchemaUnsupported, path, "a union of more than one non-null type has no Parquet column type")
			}
			inner = x
		}
		// guard: typed-parquet-union-only-null tests=TestCompile_RefusesUnsupported pkgs=./destination/format/typedparquet
		if inner == nil {
			return nil, refuse(CodeSchemaUnsupported, path, "a union of only null has no Parquet column type")
		}
		n, err := compile(inner, path, stack)
		if err != nil {
			return nil, err
		}
		n.nullable = nulls > 0
		return n, nil
	case *avro.RecordSchema:
		name := t.FullName()
		// guard: typed-parquet-recursion tests=TestCompile_RefusesUnsupported pkgs=./destination/format/typedparquet
		if stack[name] {
			return nil, refuse(CodeSchemaUnsupported, path, "record %s refers to itself; a Parquet schema is finite", name)
		}
		stack[name] = true
		defer delete(stack, name)
		n := &node{kind: kStruct, byName: map[string]*field{}, names: map[string]bool{name: true, t.Name(): true}}
		afs := make([]arrow.Field, 0, len(t.Fields()))
		for _, f := range t.Fields() {
			c, err := compile(f.Type(), joinPath(path, f.Name()), stack)
			if err != nil {
				return nil, err
			}
			fl := &field{name: f.Name(), node: c}
			n.fields = append(n.fields, fl)
			n.byName[f.Name()] = fl
			afs = append(afs, arrow.Field{Name: f.Name(), Type: c.typ, Nullable: c.nullable})
		}
		// guard: typed-parquet-empty-record tests=TestCompile_RefusesUnsupported pkgs=./destination/format/typedparquet
		if len(afs) == 0 {
			return nil, refuse(CodeSchemaUnsupported, path, "a record without fields has no Parquet column")
		}
		n.typ = arrow.StructOf(afs...)
		return n, nil
	case *avro.ArraySchema:
		e, err := compile(t.Items(), path+"[]", stack)
		if err != nil {
			return nil, err
		}
		return &node{kind: kList, elem: e, typ: arrow.ListOfField(arrow.Field{Name: "element", Type: e.typ, Nullable: e.nullable})}, nil
	case *avro.MapSchema:
		v, err := compile(t.Values(), path+"{}", stack)
		if err != nil {
			return nil, err
		}
		mt := arrow.MapOfWithMetadata(arrow.BinaryTypes.String, arrow.Metadata{}, v.typ, arrow.Metadata{})
		mt.SetItemNullable(v.nullable)
		return &node{kind: kMap, elem: v, typ: mt}, nil
	case *avro.EnumSchema:
		syms := map[string]bool{}
		for _, s := range t.Symbols() {
			syms[s] = true
		}
		return &node{kind: kEnum, symbols: syms, typ: arrow.BinaryTypes.String,
			names: map[string]bool{t.FullName(): true, t.Name(): true}}, nil
	case *avro.FixedSchema:
		if l := t.Logical(); l != nil {
			// guard: typed-parquet-duration tests=TestCompile_RefusesUnsupported pkgs=./destination/format/typedparquet
			if l.Type() == avro.Duration {
				return nil, refuse(CodeSchemaUnsupported, path, "the duration logical type (months, days, millis) has no exact Parquet column type")
			}
			if l.Type() == avro.Decimal {
				n, err := decimalNode(l, path)
				if n != nil {
					n.names = map[string]bool{t.FullName(): true, t.Name(): true}
				}
				return n, err
			}
		}
		return &node{kind: kFixed, size: t.Size(), typ: &arrow.FixedSizeBinaryType{ByteWidth: t.Size()},
			names: map[string]bool{t.FullName(): true, t.Name(): true}}, nil
	case *avro.PrimitiveSchema:
		return primitive(t, path)
	}
	return nil, refuse(CodeSchemaUnsupported, path, "Avro type %s is not supported", s.Type())
}

//nolint:gocyclo // one case per Avro or Arrow type
func primitive(t *avro.PrimitiveSchema, path string) (*node, error) {
	if l := t.Logical(); l != nil {
		switch l.Type() {
		case avro.Decimal:
			return decimalNode(l, path)
		case avro.UUID:
			return &node{kind: kString, typ: arrow.BinaryTypes.String}, nil
		case avro.Date:
			return &node{kind: kDate, typ: arrow.FixedWidthTypes.Date32}, nil
		case avro.TimeMillis:
			return &node{kind: kTimeMillis, typ: arrow.FixedWidthTypes.Time32ms}, nil
		case avro.TimeMicros:
			return &node{kind: kTimeMicros, typ: arrow.FixedWidthTypes.Time64us}, nil
		case avro.TimestampMillis:
			return tsNode(arrow.Millisecond, "UTC"), nil
		case avro.TimestampMicros:
			return tsNode(arrow.Microsecond, "UTC"), nil
		case avro.TimestampNanos:
			return tsNode(arrow.Nanosecond, "UTC"), nil
		case avro.LocalTimestampMillis:
			return tsNode(arrow.Millisecond, ""), nil
		case avro.LocalTimestampMicros:
			return tsNode(arrow.Microsecond, ""), nil
		case avro.LocalTimestampNanos:
			return tsNode(arrow.Nanosecond, ""), nil
		case avro.Duration:
			return nil, refuse(CodeSchemaUnsupported, path, "the duration logical type has no exact Parquet column type")
		}
	}
	switch t.Type() {
	case avro.Boolean:
		return &node{kind: kBool, typ: arrow.FixedWidthTypes.Boolean}, nil
	case avro.Int:
		return &node{kind: kInt32, typ: arrow.PrimitiveTypes.Int32}, nil
	case avro.Long:
		return &node{kind: kInt64, typ: arrow.PrimitiveTypes.Int64}, nil
	case avro.Float:
		return &node{kind: kFloat32, typ: arrow.PrimitiveTypes.Float32}, nil
	case avro.Double:
		return &node{kind: kFloat64, typ: arrow.PrimitiveTypes.Float64}, nil
	case avro.String:
		return &node{kind: kString, typ: arrow.BinaryTypes.String}, nil
	case avro.Bytes:
		return &node{kind: kBinary, typ: arrow.BinaryTypes.Binary}, nil
	case avro.Null:
		return nil, refuse(CodeSchemaUnsupported, path, "a field that is always null has no Parquet column type")
	default:
	}
	return nil, refuse(CodeSchemaUnsupported, path, "Avro type %s is not supported", t.Type())
}

func tsNode(u arrow.TimeUnit, tz string) *node {
	return &node{kind: kTimestamp, unit: u, typ: &arrow.TimestampType{Unit: u, TimeZone: tz}}
}

func decimalNode(l avro.LogicalSchema, path string) (*node, error) {
	d, ok := l.(*avro.DecimalLogicalSchema)
	if !ok {
		return nil, refuse(CodeSchemaUnsupported, path, "decimal without precision")
	}
	p, s := d.Precision(), d.Scale()
	// Defensive: the Avro parser already drops an invalid decimal to its
	// underlying bytes or fixed type (and the codec decodes it as such).
	if p < 1 || s < 0 || s > p {
		return nil, refuse(CodeSchemaUnsupported, path, "decimal(%d, %d) is not a valid decimal", p, s)
	}
	switch {
	case p <= 38:
		return &node{kind: kDecimal, precision: p, scale: s, typ: &arrow.Decimal128Type{Precision: int32(p), Scale: int32(s)}}, nil //nolint:gosec // p, s <= 76
	case p <= 76:
		return &node{kind: kDecimal, precision: p, scale: s, typ: &arrow.Decimal256Type{Precision: int32(p), Scale: int32(s)}}, nil //nolint:gosec // p, s <= 76
	}
	return nil, refuse(CodeSchemaUnsupported, path, "decimal precision %d is above Parquet's 76 digits", p)
}
