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
	"flag"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/conduitio/conduit-commons/opencdc"
)

var updateGolden = flag.Bool("update-typed-golden", false, "rewrite testdata/typed-*.parquet")

const goldenSchema = `{"type":"record","name":"event","fields":[
 {"name":"class_uid","type":"int"},
 {"name":"time","type":{"type":"long","logicalType":"timestamp-millis"}},
 {"name":"amount","type":["null",{"type":"bytes","logicalType":"decimal","precision":20,"scale":4}]},
 {"name":"actor","type":["null",{"type":"record","name":"actor","fields":[{"name":"name","type":"string"},{"name":"mfa","type":"boolean"}]}]},
 {"name":"tags","type":{"type":"array","items":"string"}},
 {"name":"unmapped","type":{"type":"map","values":"string"}},
 {"name":"score","type":["null","double"]}
]}`

func goldenRecords() []opencdc.Record {
	return []opencdc.Record{
		{Operation: opencdc.OperationCreate, Position: opencdc.Position("p1"), Key: opencdc.RawData("k1"),
			Metadata: opencdc.Metadata{"b": "2", "a": "1"},
			Payload: opencdc.Change{After: opencdc.StructuredData{"class_uid": 6003, "time": time.UnixMilli(1734134400123).UTC(),
				"amount": big.NewRat(123456789, 10000), "actor": map[string]any{"name": "alice", "mfa": true},
				"tags": []any{"a", "b"}, "unmapped": map[string]any{"z": "1", "y": "2"}, "score": 0.5}}},
		{Operation: opencdc.OperationDelete, Position: opencdc.Position("p2"), Payload: opencdc.Change{After: opencdc.RawData{}}},
		{Operation: opencdc.OperationUpdate, Position: opencdc.Position("p3"), Metadata: opencdc.Metadata{},
			Payload: opencdc.Change{After: opencdc.StructuredData{"class_uid": 3002, "time": time.UnixMilli(1).UTC(),
				"tags": []any{}, "unmapped": map[string]any{}}}},
	}
}

// TestEncode_GoldenBytes pins the typed output to the bytes written before
// Encode was split into a column builder and an envelope (testdata was
// written by 311f141), for every codec.
func TestEncode_GoldenBytes(t *testing.T) {
	s, err := Compile("s", 1, []byte(goldenSchema))
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []Codec{CodecNone, CodecGzip, CodecSnappy, CodecZstd} {
		got, err := s.Encode(goldenRecords(), c)
		if err != nil {
			t.Fatal(err)
		}
		file := filepath.Join("testdata", "typed-"+string(c)+".parquet")
		if *updateGolden {
			if err := os.MkdirAll("testdata", 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(file, got, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: typed output changed (%d bytes, want %d)", c, len(got), len(want))
		}
	}
}

// TestColumns_TopLevel writes a schema's fields as top-level columns, the
// way a layout without the envelope does, with the same builder the envelope
// uses for its payload.
func TestColumns_TopLevel(t *testing.T) {
	cols, err := CompileColumns("", []byte(goldenSchema))
	if err != nil {
		t.Fatal(err)
	}
	sch := arrow.NewSchema(cols.Fields(), nil)
	b := array.NewRecordBuilder(memory.NewGoAllocator(), sch)
	defer b.Release()
	row, err := cols.Normalize(goldenRecords()[0].Payload.After.(opencdc.StructuredData))
	if err != nil {
		t.Fatal(err)
	}
	if err := cols.Append(b.Fields(), row); err != nil {
		t.Fatal(err)
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	out, err := WriteParquet(sch, rec, CodecZstd)
	if err != nil {
		t.Fatal(err)
	}
	got, rows, codec := readBack(t, out)
	if !sameColumns(got, sch) || codec != "ZSTD" || len(rows) != 1 || rows[0]["class_uid"] != int32(6003) {
		t.Fatalf("schema %s, codec %s, rows %v", got, codec, rows)
	}
	// errors name top-level paths without a prefix
	_, err = cols.Normalize(opencdc.StructuredData{"class_uid": "x"})
	var e *Error
	if !errors.As(err, &e) || e.Path != "class_uid" {
		t.Fatalf("got %v", err)
	}
}
