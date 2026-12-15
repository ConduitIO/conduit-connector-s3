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
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
)

var updateDefault = flag.Bool("update-default-parquet", false, "rewrite testdata/default-*.parquet (only from the commit before typed Parquet)")

// defaultRecords covers what the default Parquet layout stores: raw and
// structured payloads, a delete without a payload, keys, metadata. Each
// record has at most one metadata entry: the writer iterates a Go map, so
// two entries come out in either order, and the output was never
// byte-stable for them (before or after this change).
func defaultRecords() []opencdc.Record {
	return []opencdc.Record{
		{Position: opencdc.Position("p1"), Operation: opencdc.OperationCreate, Key: opencdc.RawData("k1"),
			Metadata: opencdc.Metadata{"opencdc.collection": "c"}, Payload: opencdc.Change{After: opencdc.RawData(`{"x":1}`)}},
		{Position: opencdc.Position("p2"), Operation: opencdc.OperationUpdate, Key: opencdc.StructuredData{"id": 2},
			Metadata: opencdc.Metadata{}, Payload: opencdc.Change{After: opencdc.StructuredData{"n": 2.5, "s": "x"}}},
		{Position: opencdc.Position("p3"), Operation: opencdc.OperationDelete, Key: opencdc.RawData("k3")},
		{Position: opencdc.Position("p4\x00\xff"), Operation: opencdc.OperationSnapshot, Payload: opencdc.Change{After: opencdc.RawData("\x00binary")}},
	}
}

// TestParquetDefault_ByteIdentical pins the default Parquet output (string
// columns) to the bytes the connector wrote before typed Parquet existed:
// testdata/default-*.parquet was written by commit 800c109. The typed
// columns are an opt-in; without it nothing about the objects may change.
func TestParquetDefault_ByteIdentical(t *testing.T) {
	for _, c := range []Compression{CompressionDefault, CompressionNone, CompressionGzip, CompressionSnappy} {
		name := string(c)
		if name == "" {
			name = "default"
		}
		file := filepath.Join("testdata", "default-"+name+".parquet")
		e, err := NewEncoder(Parquet, "", "", c)
		if err != nil {
			t.Fatal(err)
		}
		got, err := e.MakeBytes(defaultRecords())
		if err != nil {
			t.Fatal(err)
		}
		if *updateDefault {
			if err := os.WriteFile(file, got, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: default Parquet output changed (%d bytes, want %d)", name, len(got), len(want))
		}
	}
}
