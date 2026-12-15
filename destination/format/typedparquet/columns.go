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
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/iskorotkov/avro/v2"
)

// Columns is an Avro record schema compiled to a list of Parquet columns,
// one per field. It is the part of a layout that does not depend on where the
// columns go: the envelope layout (Schema) puts them in its payload struct; a
// layout that writes the fields as top-level columns (for example OCSF
// events for Amazon Security Lake, with a schema from ocsf.AvroSchema) uses
// Fields for its Arrow schema and Append on the record builder's columns.
type Columns struct {
	root *node
	path string
}

// CompileColumns compiles an Avro record schema. path prefixes the column
// paths in errors ("payload" for the envelope layout, "" for top-level
// columns). The record's fields must have exact Parquet types; anything else
// is a CodeSchemaUnsupported error.
func CompileColumns(path string, avroText []byte) (*Columns, error) {
	as, err := avro.Parse(string(avroText))
	if err != nil {
		return nil, refuse(CodeSchemaUnsupported, path, "the schema is not valid Avro: %v", err)
	}
	if _, ok := as.(*avro.RecordSchema); !ok {
		return nil, refuse(CodeSchemaUnsupported, path, "the schema is a %s, not a record", as.Type())
	}
	n, err := compile(as, path, map[string]bool{})
	if err != nil {
		return nil, err
	}
	return &Columns{root: n, path: path}, nil
}

// Fields returns the Arrow fields of the columns, in schema order.
func (c *Columns) Fields() []arrow.Field {
	st := c.root.typ.(*arrow.StructType) //nolint:forcetypeassert // compile makes a record a struct
	return st.Fields()
}

// Normalize checks that a decoded record fits the columns exactly and
// returns it in the shape Append writes. It never coerces: see the package
// documentation for the rules.
func (c *Columns) Normalize(v opencdc.StructuredData) (map[string]any, error) {
	out, err := normalizeStruct(c.root, map[string]any(v), c.path)
	if err != nil {
		return nil, err
	}
	return out.(map[string]any), nil //nolint:forcetypeassert // normalizeStruct returns a map
}

// Append writes one normalized row: builders[i] receives field i. The
// builders are the record builder's columns (top-level layout) or a struct
// builder's fields (StructFieldBuilders).
func (c *Columns) Append(builders []array.Builder, row map[string]any) error {
	for i, f := range c.root.fields {
		if err := appendValue(builders[i], f.node, row[f.name]); err != nil {
			return err
		}
	}
	return nil
}

// StructFieldBuilders returns the field builders of a struct builder.
func StructFieldBuilders(sb *array.StructBuilder) []array.Builder {
	out := make([]array.Builder, sb.NumField())
	for i := range out {
		out[i] = sb.FieldBuilder(i)
	}
	return out
}
