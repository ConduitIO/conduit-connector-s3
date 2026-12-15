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

package format

import (
	"bytes"
	"context"
	"errors"
	"math/big"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/destination/format/typedparquet"
)

const typedSample = `{"type":"record","name":"r","fields":[{"name":"id","type":"long"},{"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}}]}`

func typedEncoder(t *testing.T, c Compression) Encoder {
	t.Helper()
	e, err := NewEncoder(Parquet, "", "", c)
	if err != nil {
		t.Fatal(err)
	}
	s, err := typedparquet.Compile("s", 1, []byte(typedSample))
	if err != nil {
		t.Fatal(err)
	}
	e.ParquetTyped, e.Typed = true, s
	return e
}

func typedRecord(id any) opencdc.Record {
	return opencdc.Record{Operation: opencdc.OperationCreate, Position: opencdc.Position("p"),
		Payload: opencdc.Change{After: opencdc.StructuredData{"id": id, "amount": big.NewRat(150, 100)}}}
}

func TestEncoder_TypedWithoutSchemaRefused(t *testing.T) {
	e := typedEncoder(t, CompressionZstd)
	e.Typed = nil
	err := e.Check(typedRecord(int64(1)))
	if err == nil || !strings.HasPrefix(err.Error(), typedparquet.CodeSchemaMissing) {
		t.Fatalf("got %v", err)
	}
}

// TestEncoder_TypedRefusesMismatch: the refused record and the ones after it
// are not in the object; the ones before it are (the existing prefix rule).
func TestEncoder_TypedRefusesMismatch(t *testing.T) {
	e := typedEncoder(t, CompressionZstd)
	recs := []opencdc.Record{typedRecord(int64(1)), typedRecord("2"), typedRecord(int64(3))}
	b, err := e.MakeBytes(recs)
	var re *RecordError
	if !errors.As(err, &re) || re.Index != 1 {
		t.Fatalf("got %v", err)
	}
	var te *typedparquet.Error
	if !errors.As(err, &te) || te.Code != typedparquet.CodeValueMismatch || te.Path != "payload.id" {
		t.Fatalf("got %v", err)
	}
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(b), parquet.NewReaderProperties(memory.DefaultAllocator),
		pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	if tbl.NumRows() != 1 {
		t.Fatalf("%d rows stored, want the 1 before the refusal", tbl.NumRows())
	}
}

// TestParquetZstd_DefaultLayout: compression zstd with the default (string)
// layout writes ZSTD column chunks that arrow-go reads back.
func TestParquetZstd_DefaultLayout(t *testing.T) {
	e, err := NewEncoder(Parquet, "", "", CompressionZstd)
	if err != nil {
		t.Fatal(err)
	}
	b, err := e.MakeBytes(defaultRecords())
	if err != nil {
		t.Fatal(err)
	}
	pr, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	cc, err := pr.MetaData().RowGroup(0).ColumnChunk(0)
	if err != nil {
		t.Fatal(err)
	}
	if cc.Compression().String() != "ZSTD" {
		t.Fatalf("codec %s", cc.Compression())
	}
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(b), parquet.NewReaderProperties(memory.DefaultAllocator),
		pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	idx := tbl.Schema().FieldIndices("payload")[0]
	payload := tbl.Column(idx).Data().Chunk(0)
	var got string
	switch a := payload.(type) {
	case *array.String:
		got = a.Value(0)
	case *array.Binary:
		got = string(a.Value(0))
	}
	if got != `{"x":1}` || tbl.NumRows() != int64(len(defaultRecords())) {
		t.Fatalf("payload %q, rows %d", got, tbl.NumRows())
	}
}

func TestNewEncoder_ZstdOnlyParquet(t *testing.T) {
	for _, f := range []Format{JSON, ByteArray} {
		if _, err := NewEncoder(f, "", "", CompressionZstd); err == nil {
			t.Errorf("%s accepted zstd", f)
		}
	}
	if _, err := NewEncoder(Parquet, "", "", CompressionZstd); err != nil {
		t.Fatal(err)
	}
}
