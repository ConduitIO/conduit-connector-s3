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

package securitylake

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/conduitio/conduit-connector-s3/destination/format/typedparquet"
	"github.com/matryer/is"
)

var updateGolden = flag.Bool("update-securitylake-golden", false, "rewrite testdata/securitylake-*.parquet")

// envDuckDB names a DuckDB CLI (v2.0.1 in CI) to read the goldens with. CI
// sets it; without it the DuckDB check is skipped locally and fails in CI.
const envDuckDB = "DUCKDB_BIN"

// goldenEvents: an event with nested objects, a json_t value
// (enrichments[].data), an object below ocsf.AvroObjectDepth (written as its
// JSON) and unmapped values of every JSON type; one without an account; one
// of another day.
func goldenEvents() []map[string]any {
	a := authEvent()
	a["metadata"].(map[string]any)["uid"] = "e1"
	a["actor"] = map[string]any{"user": map[string]any{"name": "alice", "uid": "u1"},
		"process": map[string]any{"pid": 1, "parent_process": map[string]any{"pid": 2,
			"parent_process": map[string]any{"pid": 3, "file": map[string]any{"name": "sh", "type_id": 1}}}}}
	a["enrichments"] = []any{map[string]any{"name": "geo", "value": "x", "data": map[string]any{"city": "Oslo", "n": 1}}}
	a["unmapped"] = map[string]any{"s": "text <&>", "n": json.Number("12345678901234567890"), "f": json.Number("1.50"), "b": false,
		"z": nil, "o": map[string]any{"k": []any{"v", json.Number("2")}}, "a": []any{}}
	b := authEvent()
	b["metadata"].(map[string]any)["uid"] = "e2"
	delete(b, "cloud")
	b["unmapped"] = map[string]any{}
	c := authEvent()
	c["metadata"].(map[string]any)["uid"] = "e3"
	c["time"] = t0 - 86400000
	delete(c, "unmapped")
	return []map[string]any{a, b, c}
}

func encodeGolden(t *testing.T, codec typedparquet.Codec) ([]byte, []Routed) {
	t.Helper()
	l := testLayout(t)
	var rows []map[string]any
	var routed []Routed
	for _, ev := range goldenEvents() {
		r, err := l.Route(raw(t, ev))
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, r.Row)
		routed = append(routed, r)
	}
	objs, err := l.Encode(3002, rows, codec)
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 1 {
		t.Fatalf("%d objects, want 1", len(objs))
	}
	return objs[0], routed
}

// TestGolden_Bytes pins the layout's Parquet bytes.
func TestGolden_Bytes(t *testing.T) {
	for _, codec := range []typedparquet.Codec{"zstd", "snappy"} {
		data, _ := encodeGolden(t, codec)
		path := filepath.Join("testdata", "securitylake-3002-"+string(codec)+".parquet")
		if *updateGolden {
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("%v (run with -update-securitylake-golden)", err)
		}
		if !bytes.Equal(data, want) {
			t.Errorf("%s: the encoded bytes differ from the golden", path)
		}
	}
}

func readTable(t *testing.T, data []byte) arrow.Table {
	t.Helper()
	pf, err := file.NewParquetReader(bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pf.Close() })
	for i := 0; i < pf.NumRowGroups(); i++ {
		for c := 0; c < pf.MetaData().Schema.NumColumns(); c++ {
			cc, err := pf.MetaData().RowGroup(i).ColumnChunk(c)
			if err != nil {
				t.Fatal(err)
			}
			if codec := cc.Compression().String(); codec != "ZSTD" && codec != "SNAPPY" {
				t.Fatalf("column %d codec %s", c, codec)
			}
		}
	}
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tbl.Release)
	return tbl
}

func column(t *testing.T, tbl arrow.Table, name string) arrow.Array {
	t.Helper()
	idx := tbl.Schema().FieldIndices(name)
	if len(idx) != 1 {
		t.Fatalf("no column %s", name)
	}
	ch := tbl.Column(idx[0]).Data().Chunks()
	if len(ch) != 1 {
		t.Fatalf("%s: %d chunks", name, len(ch))
	}
	return ch[0]
}

// TestGolden_ArrowReadBack reads the golden back with arrow-go: top-level
// typed columns, the deep object as its JSON, json_t as JSON, and unmapped
// as a map of JSON-encoded values.
func TestGolden_ArrowReadBack(t *testing.T) {
	is := is.New(t)
	data, _ := encodeGolden(t, "zstd")
	tbl := readTable(t, data)
	is.Equal(tbl.NumRows(), int64(3))
	is.Equal(column(t, tbl, "class_uid").(*array.Int32).Value(0), int32(3002))
	is.Equal(column(t, tbl, "time").(*array.Int64).Value(2), t0-86400000)

	// actor.process.parent_process.parent_process.file is below depth 4
	actor := column(t, tbl, "actor").(*array.Struct)
	st := actor.Field(fieldIndex(t, actor, "process")).(*array.Struct)
	st = st.Field(fieldIndex(t, st, "parent_process")).(*array.Struct)
	st = st.Field(fieldIndex(t, st, "parent_process")).(*array.Struct)
	fileCol := st.Field(fieldIndex(t, st, "file")).(*array.String)
	is.Equal(fileCol.Value(0), `{"name":"sh","type_id":1}`)

	enr := column(t, tbl, "enrichments").(*array.List)
	es := enr.ListValues().(*array.Struct)
	is.Equal(es.Field(fieldIndex(t, es, "data")).(*array.String).Value(0), `{"city":"Oslo","n":1}`)

	um := column(t, tbl, "unmapped").(*array.Map)
	got := mapRow(um, 0)
	is.Equal(got, map[string]string{"s": `"text <&>"`, "n": "12345678901234567890", "f": "1.50", "b": "false", "z": "null",
		"o": `{"k":["v",2]}`, "a": "[]"})
	is.Equal(mapRow(um, 1), map[string]string{})
	is.True(um.IsNull(2))
}

func fieldIndex(t *testing.T, s *array.Struct, name string) int {
	t.Helper()
	st := s.DataType().(*arrow.StructType)
	i, ok := st.FieldIdx(name)
	if !ok {
		t.Fatalf("no field %s", name)
	}
	return i
}

func mapRow(m *array.Map, i int) map[string]string {
	out := map[string]string{}
	if m.IsNull(i) {
		return out
	}
	start, end := m.ValueOffsets(i)
	keys, items := m.Keys().(*array.String), m.Items().(*array.String)
	for j := start; j < end; j++ {
		out[keys.Value(int(j))] = items.Value(int(j))
	}
	return out
}

// TestGolden_DuckDB reads the golden with DuckDB, an independent Parquet
// reader (Athena runs Trino's): typed values, nested access, the map.
func TestGolden_DuckDB(t *testing.T) {
	bin := os.Getenv(envDuckDB)
	if bin == "" {
		if os.Getenv("CI") != "" {
			t.Fatalf("%s must be set in CI (the workflow installs DuckDB)", envDuckDB)
		}
		t.Skipf("%s is not set", envDuckDB)
	}
	is := is.New(t)
	data, _ := encodeGolden(t, "zstd")
	path := filepath.Join(t.TempDir(), "g.parquet")
	is.NoErr(os.WriteFile(path, data, 0o600))
	q := "SELECT metadata.uid AS uid, class_uid, time, actor.user.name AS user, " +
		"actor.process.parent_process.parent_process.file AS deep, enrichments[1].data AS enr, " +
		"unmapped['o'] AS o, unmapped['n'] AS n, cloud.account.uid AS acct, typeof(time) AS ttime " +
		"FROM read_parquet('" + path + "') ORDER BY uid"
	out, err := exec.CommandContext(context.Background(), bin, "-no-agent", "-json", "-c", q).CombinedOutput()
	if err != nil {
		t.Fatalf("duckdb: %v\n%s", err, out)
	}
	var rows []map[string]any
	is.NoErr(json.Unmarshal(out, &rows))
	is.Equal(len(rows), 3)
	is.Equal(rows[0]["uid"], "e1")
	is.Equal(rows[0]["class_uid"], float64(3002))
	is.Equal(rows[0]["user"], "alice")
	is.Equal(rows[0]["deep"], `{"name":"sh","type_id":1}`)
	is.Equal(rows[0]["enr"], `{"city":"Oslo","n":1}`)
	is.Equal(rows[0]["o"], `{"k":["v",2]}`)
	is.Equal(rows[0]["n"], "12345678901234567890")
	is.Equal(rows[0]["acct"], testAccount)
	is.Equal(rows[0]["ttime"], "BIGINT")
	is.Equal(rows[1]["acct"], nil)
	is.True(strings.HasPrefix(rows[2]["uid"].(string), "e3"))
}
