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
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/xitongsys/parquet-go-source/buffer"
	"github.com/xitongsys/parquet-go/reader"
)

// beforeRecs are an update and a delete that carry their old row, as a
// Postgres source with REPLICA IDENTITY FULL emits them, and a create that
// has none.
func beforeRecs() []opencdc.Record {
	return []opencdc.Record{
		{Operation: opencdc.OperationCreate, Position: opencdc.Position("p1"), Key: opencdc.RawData("1"),
			Payload: opencdc.Change{After: opencdc.StructuredData{"id": 1, "v": "new"}}},
		{Operation: opencdc.OperationUpdate, Position: opencdc.Position("p2"), Key: opencdc.RawData("1"),
			Payload: opencdc.Change{Before: opencdc.StructuredData{"id": 1, "v": "old"}, After: opencdc.StructuredData{"id": 1, "v": "new"}}},
		{Operation: opencdc.OperationDelete, Position: opencdc.Position("p3"), Key: opencdc.RawData("1"),
			Payload: opencdc.Change{Before: opencdc.RawData(`{"id":1,"v":"new"}`)}},
	}
}

// TestEncoder_BeforeImage is the regression test for #1030: every format
// wrote only Payload.After, so the old row of an update or delete was
// dropped and the record acked (invariant 6). json and parquet now store
// it; bytearray, which cannot, refuses the record unless the loss is
// accepted by name.
func TestEncoder_BeforeImage(t *testing.T) { //nolint:gocyclo // one subtest per format
	want := []string{"", `{"id":1,"v":"old"}`, `{"id":1,"v":"new"}`}

	t.Run("json", func(t *testing.T) {
		b, err := JSON.MakeBytes(beforeRecs())
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSpace(string(b)), "\n")
		for i, l := range lines {
			var got map[string]any
			if err := json.Unmarshal([]byte(l), &got); err != nil {
				t.Fatal(err)
			}
			before, ok := got["Before"]
			switch {
			case want[i] == "" && ok:
				t.Errorf("record %d has no before image but the line has Before=%v", i, before)
			case want[i] != "" && before != want[i]:
				t.Errorf("record %d: Before = %v, want %s (the old row was dropped)", i, before, want[i])
			}
		}
	})

	t.Run("parquet", func(t *testing.T) {
		b, err := mustEncoder(t, Parquet, "", "", CompressionNone).MakeBytes(beforeRecs())
		if err != nil {
			t.Fatal(err)
		}
		pr, err := reader.NewParquetReader(buffer.NewBufferFileFromBytes(b), new(parquetRecordBefore), 1)
		if err != nil {
			t.Fatal(err)
		}
		defer pr.ReadStop()
		rows := make([]parquetRecordBefore, pr.GetNumRows())
		if err := pr.Read(&rows); err != nil {
			t.Fatal(err)
		}
		for i, r := range rows {
			got := ""
			if r.Before != nil {
				got = *r.Before
			}
			if got != want[i] {
				t.Errorf("record %d: before = %q, want %q (the old row was dropped)", i, got, want[i])
			}
		}
	})

	t.Run("parquet without before images is unchanged", func(t *testing.T) {
		rs := beforeRecs()[:1]
		got, err := mustEncoder(t, Parquet, "", "", CompressionNone).MakeBytes(rs)
		if err != nil {
			t.Fatal(err)
		}
		pr, err := reader.NewParquetReader(buffer.NewBufferFileFromBytes(got), nil, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer pr.ReadStop()
		for _, el := range pr.SchemaHandler.SchemaElements {
			if el.Name == "before" || el.Name == "Before" {
				t.Fatal("an object without before images has a before column")
			}
		}
	})

	t.Run("bytearray refuses", func(t *testing.T) {
		rs := []opencdc.Record{beforeRecs()[0], beforeRecs()[1]}
		rs[0].Payload.After = opencdc.RawData("a")
		rs[1].Payload.After = opencdc.RawData("b")
		e := mustEncoder(t, ByteArray, "", "", CompressionNone)
		b, err := e.MakeBytes(rs)
		var re *RecordError
		if !errors.As(err, &re) || re.Index != 1 || !strings.Contains(err.Error(), CodeBeforeImageUnrepresentable) {
			t.Fatalf("the update with a before image was not refused at index 1: %v", err)
		}
		if string(b) != "a"+e.Separator {
			t.Fatalf("wrote %q, want only the record before the refused one", b)
		}

		e.AllowBeforeImageLoss = true
		if _, err := e.MakeBytes(rs); err != nil {
			t.Fatalf("%s: true still refuses: %v", ConfigKeyAllowBeforeImageLoss, err)
		}
	})
}
