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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-commons/schema"
	"pgregory.net/rapid"
)

// readBack reads a Parquet object with arrow-go and returns its rows in the
// shape normalize produces, plus the file's codec of the first column.
// tb is what both *testing.T and *rapid.T provide.
type tb interface {
	Helper()
	Fatal(args ...any)
	Fatalf(format string, args ...any)
}

func readBack(t tb, b []byte) (*arrow.Schema, []map[string]any, string) {
	t.Helper()
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(b), parquet.NewReaderProperties(memory.DefaultAllocator),
		pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	defer tbl.Release()
	pr, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	cc, err := pr.MetaData().RowGroup(0).ColumnChunk(0)
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]map[string]any, tbl.NumRows())
	for i := range rows {
		rows[i] = map[string]any{}
	}
	for c := 0; c < int(tbl.NumCols()); c++ {
		col := tbl.Column(c)
		row := 0
		for _, chunk := range col.Data().Chunks() {
			for i := 0; i < chunk.Len(); i++ {
				rows[row][col.Name()] = value(chunk, i)
				row++
			}
		}
	}
	return tbl.Schema(), rows, cc.Compression().String()
}

// value converts element i of arr to the shape normalize produces.
//
//nolint:gocyclo // one case per Avro or Arrow type
func value(arr arrow.Array, i int) any {
	if arr.IsNull(i) {
		return nil
	}
	switch a := arr.(type) {
	case *array.Boolean:
		return a.Value(i)
	case *array.Int32:
		return a.Value(i)
	case *array.Int64:
		return a.Value(i)
	case *array.Float32:
		return a.Value(i)
	case *array.Float64:
		return a.Value(i)
	case *array.String:
		return a.Value(i)
	case *array.Binary:
		return append([]byte{}, a.Value(i)...)
	case *array.FixedSizeBinary:
		return append([]byte{}, a.Value(i)...)
	case *array.Decimal128:
		return a.Value(i).BigInt()
	case *array.Decimal256:
		return a.Value(i).BigInt()
	case *array.Date32:
		return int32(a.Value(i))
	case *array.Time32:
		return int32(a.Value(i))
	case *array.Time64:
		return int64(a.Value(i))
	case *array.Timestamp:
		return a.Value(i)
	case *array.Struct:
		st := a.DataType().(*arrow.StructType)
		m := map[string]any{}
		for f := 0; f < a.NumField(); f++ {
			m[st.Field(f).Name] = value(a.Field(f), i)
		}
		return m
	case *array.Map:
		start, end := a.ValueOffsets(i)
		keys, items := a.Keys().(*array.String), a.Items()
		m := map[string]any{}
		for j := start; j < end; j++ {
			m[keys.Value(int(j))] = value(items, int(j))
		}
		return m
	case *array.List:
		start, end := a.ValueOffsets(i)
		out := []any{}
		for j := start; j < end; j++ {
			out = append(out, value(a.ListValues(), int(j)))
		}
		return out
	}
	panic(fmt.Sprintf("unhandled %T", arr))
}

// --- random schemas and values -------------------------------------------------

type gen struct {
	t     *rapid.T
	names int
}

func (g *gen) name(prefix string) string {
	g.names++
	return prefix + strconv.Itoa(g.names)
}

// typ returns an Avro type and a generator of values for it, as the SDK's
// schema decoding produces them.
//
//nolint:gocyclo // one case per Avro or Arrow type
func (g *gen) typ(depth int) (any, func(label string) any) {
	t := g.t
	choices := 18
	if depth >= 3 {
		choices = 14 // no more nesting
	}
	switch c := rapid.IntRange(0, choices-1).Draw(t, "kind"); c {
	case 0:
		return "boolean", func(l string) any { return rapid.Bool().Draw(t, l) }
	case 1:
		return "int", func(l string) any { return rapid.Int32().Draw(t, l) }
	case 2:
		return "long", func(l string) any { return rapid.Int64().Draw(t, l) }
	case 3:
		return "float", func(l string) any { return rapid.Float32().Draw(t, l) }
	case 4:
		return "double", func(l string) any { return rapid.Float64().Draw(t, l) }
	case 5:
		return "string", func(l string) any { return rapid.String().Draw(t, l) }
	case 6:
		return "bytes", func(l string) any { return rapid.SliceOf(rapid.Byte()).Draw(t, l) }
	case 7:
		n := rapid.IntRange(1, 16).Draw(t, "size")
		return map[string]any{"type": "fixed", "name": g.name("F"), "size": n},
			func(l string) any {
				b := rapid.SliceOfN(rapid.Byte(), n, n).Draw(t, l)
				arr := reflect.New(reflect.ArrayOf(n, reflect.TypeOf(byte(0)))).Elem()
				reflect.Copy(arr, reflect.ValueOf(b))
				return arr.Interface() // the codec's Go type for fixed(n)
			}
	case 8:
		syms := []string{"A", "B", "C"}
		return map[string]any{"type": "enum", "name": g.name("E"), "symbols": syms},
			func(l string) any { return rapid.SampledFrom(syms).Draw(t, l) }
	case 9:
		p := rapid.IntRange(1, 76).Draw(t, "precision")
		s := rapid.IntRange(0, p).Draw(t, "scale")
		return map[string]any{"type": "bytes", "logicalType": "decimal", "precision": p, "scale": s}, func(l string) any {
			digits := rapid.IntRange(1, p).Draw(t, l+"d")
			unscaled, _ := new(big.Int).SetString(rapid.StringMatching(fmt.Sprintf(`-?[1-9][0-9]{0,%d}`, digits-1)).Draw(t, l), 10)
			return new(big.Rat).SetFrac(unscaled, new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(s)), nil))
		}
	case 10:
		return map[string]any{"type": "int", "logicalType": "date"}, func(l string) any {
			return time.Unix(int64(rapid.IntRange(-100000, 100000).Draw(t, l))*86400, 0).UTC()
		}
	case 11:
		return map[string]any{"type": "long", "logicalType": "timestamp-micros"}, func(l string) any {
			return time.UnixMicro(rapid.Int64Range(-1e15, 1e15).Draw(t, l)).UTC()
		}
	case 12:
		return map[string]any{"type": "long", "logicalType": "timestamp-millis"}, func(l string) any {
			return time.UnixMilli(rapid.Int64Range(-1e13, 1e13).Draw(t, l)).UTC()
		}
	case 13:
		return map[string]any{"type": "int", "logicalType": "time-millis"}, func(l string) any {
			return time.Duration(rapid.IntRange(0, 86_399_999).Draw(t, l)) * time.Millisecond
		}
	case 14:
		inner, gv := g.typ(depth + 1)
		for {
			if _, isUnion := inner.([]any); !isUnion {
				break
			}
			inner, gv = g.typ(depth + 1) // Avro forbids a union in a union
		}
		return []any{"null", inner}, func(l string) any {
			if rapid.Bool().Draw(t, l+"?") {
				return nil
			}
			return gv(l)
		}
	case 15:
		items, gv := g.typ(depth + 1)
		return map[string]any{"type": "array", "items": items}, func(l string) any {
			n := rapid.IntRange(0, 3).Draw(t, l+"#")
			out := make([]any, n)
			for i := range out {
				out[i] = gv(l + "[" + strconv.Itoa(i) + "]")
			}
			return out
		}
	case 16:
		vals, gv := g.typ(depth + 1)
		return map[string]any{"type": "map", "values": vals}, func(l string) any {
			n := rapid.IntRange(0, 3).Draw(t, l+"#")
			out := map[string]any{}
			for i := 0; i < n; i++ {
				out[rapid.StringN(0, 5, -1).Draw(t, l+"k"+strconv.Itoa(i))] = gv(l + "{" + strconv.Itoa(i) + "}")
			}
			return out
		}
	default:
		return g.record(depth + 1)
	}
}

func (g *gen) record(depth int) (any, func(label string) any) {
	n := rapid.IntRange(1, 4).Draw(g.t, "fields")
	fields := make([]any, n)
	gens := make([]func(string) any, n)
	names := make([]string, n)
	for i := range fields {
		typ, gv := g.typ(depth)
		names[i] = "f" + strconv.Itoa(i)
		fields[i] = map[string]any{"name": names[i], "type": typ}
		gens[i] = gv
	}
	return map[string]any{"type": "record", "name": g.name("R"), "fields": fields}, func(l string) any {
		m := map[string]any{}
		for i, name := range names {
			m[name] = gens[i](l + "." + name)
		}
		return m
	}
}

// TestProperty_RoundTrip writes random typed records and reads them back
// with arrow-go: the schema and every value come back exactly.
func TestProperty_RoundTrip(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		g := &gen{t: rt}
		root, gv := g.record(0)
		txt, err := json.Marshal(root)
		if err != nil {
			rt.Fatal(err)
		}
		s, err := Compile("subject", 1, txt)
		if err != nil {
			rt.Fatalf("compile %s: %v", txt, err)
		}
		// The values are what the SDK's schema decoding produces: encode
		// and decode them with the same schema to get exactly that shape.
		serde, err := (schema.Schema{Type: schema.TypeAvro, Bytes: txt}).Serde()
		if err != nil {
			rt.Fatalf("serde %s: %v", txt, err)
		}
		n := rapid.IntRange(1, 5).Draw(rt, "records")
		recs := make([]opencdc.Record, n)
		want := make([]any, n)
		for i := range recs {
			b, err := serde.Marshal(gv("r" + strconv.Itoa(i)))
			if err != nil {
				if strings.Contains(err.Error(), "unknown union type") || strings.Contains(err.Error(), "union map") {
					// The codec cannot encode a bare record in a union nested
					// in a list or map; the value cannot reach the
					// destination either, so there is nothing to check.
					rt.Skip("codec cannot encode this nested union value")
				}
				rt.Fatalf("marshal: %v", err)
			}
			var decoded map[string]any
			if err := serde.Unmarshal(b, &decoded); err != nil {
				rt.Fatal(err)
			}
			recs[i] = opencdc.Record{Operation: opencdc.OperationCreate, Position: opencdc.Position("p" + strconv.Itoa(i)),
				Metadata: opencdc.Metadata{"m": strconv.Itoa(i)}, Payload: opencdc.Change{After: opencdc.StructuredData(decoded)}}
			if rapid.Bool().Draw(rt, "delete"+strconv.Itoa(i)) {
				recs[i].Operation, recs[i].Payload.After = opencdc.OperationDelete, opencdc.RawData{}
				continue
			}
			w, err := s.payload.Normalize(decoded)
			if err != nil {
				rt.Fatalf("a decoded value is refused: %v (schema %s, decoded %#v)", err, txt, decoded)
			}
			want[i] = w
		}
		codec := rapid.SampledFrom([]Codec{CodecNone, CodecGzip, CodecSnappy, CodecZstd}).Draw(rt, "codec")
		b, err := s.Encode(recs, codec)
		if err != nil {
			rt.Fatal(err)
		}
		sch, rows, _ := readBack(rt, b)
		if !sameColumns(sch, s.Arrow()) {
			rt.Fatalf("schema read back differs:\n%s\nwant\n%s", sch, s.Arrow())
		}
		for i, r := range rows {
			if !equalValue(r[ColPayload], want[i]) {
				rt.Fatalf("record %d payload: got %#v, want %#v (schema %s)", i, r[ColPayload], want[i], txt)
			}
			if r[ColOperation] != recs[i].Operation.String() || !bytes.Equal(r[ColPosition].([]byte), recs[i].Position) {
				rt.Fatalf("record %d envelope differs", i)
			}
		}
	})
}

// sameColumns compares names, types and nullability, not field metadata
// (the Parquet reader adds field ids).
func sameColumns(a, b *arrow.Schema) bool {
	if a.NumFields() != b.NumFields() {
		return false
	}
	for i := range a.Fields() {
		fa, fb := a.Field(i), b.Field(i)
		if fa.Name != fb.Name || fa.Nullable != fb.Nullable || !arrow.TypeEqual(fa.Type, fb.Type) {
			return false
		}
	}
	return true
}

// equalValue compares, treating NaN as equal to NaN and big.Int by value.
//
//nolint:gocyclo // one case per Avro or Arrow type
func equalValue(a, b any) bool {
	switch x := a.(type) {
	case float32:
		y, ok := b.(float32)
		return ok && (x == y || (x != x && y != y)) && math.Signbit(float64(x)) == math.Signbit(float64(y))
	case float64:
		y, ok := b.(float64)
		return ok && (x == y || (x != x && y != y)) && math.Signbit(x) == math.Signbit(y)
	case *big.Int:
		y, ok := b.(*big.Int)
		return ok && x.Cmp(y) == 0
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if w, ok := y[k]; !ok || !equalValue(v, w) {
				return false
			}
		}
		return true
	case []any:
		y, ok := b.([]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for i := range x {
			if !equalValue(x[i], y[i]) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(a, b)
}

const sample = `{"type":"record","name":"r","fields":[
 {"name":"id","type":"long"},
 {"name":"name","type":["null","string"]},
 {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}},
 {"name":"at","type":{"type":"long","logicalType":"timestamp-millis"}},
 {"name":"count","type":"int"},
 {"name":"tags","type":{"type":"array","items":"string"}},
 {"name":"kind","type":{"type":"enum","name":"K","symbols":["A","B"]}}
]}`

func sampleRecord(payload map[string]any) opencdc.Record {
	p := map[string]any{"id": int64(1), "name": "x", "amount": big.NewRat(1234, 100),
		"at": time.UnixMilli(1700000000123).UTC(), "count": 3, "tags": []any{"a"}, "kind": "A"}
	for k, v := range payload {
		if v == "<delete>" {
			delete(p, k)
			continue
		}
		p[k] = v
	}
	return opencdc.Record{Operation: opencdc.OperationCreate, Position: opencdc.Position("p"), Payload: opencdc.Change{After: opencdc.StructuredData(p)}}
}

func mustCompile(t *testing.T) *Schema {
	t.Helper()
	s, err := Compile("s", 1, []byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func wantCode(t *testing.T, err error, code, path string) {
	t.Helper()
	var e *Error
	if !errors.As(err, &e) || e.Code != code || (path != "" && e.Path != path) {
		t.Fatalf("want %s at %s, got %v", code, path, err)
	}
}

// TestCheck_RefusesMismatch: one case per refusal rule; never coerced.
func TestCheck_RefusesMismatch(t *testing.T) {
	s := mustCompile(t)
	if err := s.Check(sampleRecord(nil)); err != nil {
		t.Fatalf("valid record refused: %v", err)
	}
	for _, tc := range []struct {
		name, path string
		over       map[string]any
	}{
		{"string for long", "payload.id", map[string]any{"id": "1"}},
		{"float for long", "payload.id", map[string]any{"id": 1.0}},
		{"int32 overflow", "payload.count", map[string]any{"count": int64(math.MaxInt32) + 1}},
		{"null in non-null", "payload.id", map[string]any{"id": nil}},
		{"missing non-null field", "payload.count", map[string]any{"count": "<delete>"}},
		{"extra field", "payload.extra", map[string]any{"extra": 1}},
		{"decimal scale", "payload.amount", map[string]any{"amount": big.NewRat(12345, 1000)}},
		{"decimal precision", "payload.amount", map[string]any{"amount": big.NewRat(1234567, 1)}},
		{"timestamp finer than ms", "payload.at", map[string]any{"at": time.UnixMicro(1700000000123456)}},
		{"enum symbol", "payload.kind", map[string]any{"kind": "Z"}},
		{"array element type", "payload.tags[0]", map[string]any{"tags": []any{1}}},
		{"bytes for string", "payload.name", map[string]any{"name": []byte("x")}},
	} {
		err := s.Check(sampleRecord(tc.over))
		wantCode(t, err, CodeValueMismatch, tc.path)
		if strings.Contains(err.Error(), "1234567") || strings.Contains(err.Error(), "Z\"") {
			t.Fatalf("%s: error contains the value: %v", tc.name, err)
		}
	}
	// a missing field is named as missing, not as a null
	var e *Error
	if !errors.As(s.Check(sampleRecord(map[string]any{"count": "<delete>"})), &e) || !strings.Contains(e.Rule, "missing") {
		t.Fatalf("missing field reported as %v", e)
	}
	// a missing nullable field is null, not a refusal
	if err := s.Check(sampleRecord(map[string]any{"name": "<delete>"})); err != nil {
		t.Fatal(err)
	}
}

const allKinds = `{"type":"record","name":"r","fields":[
 {"name":"f","type":"float"},
 {"name":"d","type":"double"},
 {"name":"e","type":{"type":"enum","name":"E","symbols":["A"]}},
 {"name":"x","type":{"type":"fixed","name":"X","size":2}},
 {"name":"day","type":{"type":"int","logicalType":"date"}},
 {"name":"tms","type":{"type":"int","logicalType":"time-millis"}},
 {"name":"tus","type":{"type":"long","logicalType":"time-micros"}},
 {"name":"tns","type":{"type":"long","logicalType":"timestamp-nanos"}},
 {"name":"dec","type":{"type":"bytes","logicalType":"decimal","precision":4,"scale":1}}
]}`

// TestCheck_RefusesMismatchAllKinds: the exactness rule of every column kind.
func TestCheck_RefusesMismatchAllKinds(t *testing.T) {
	s, err := Compile("s", 1, []byte(allKinds))
	if err != nil {
		t.Fatal(err)
	}
	good := func() map[string]any {
		return map[string]any{"f": float32(1.5), "d": 2.5, "e": "A", "x": [2]byte{1, 2},
			"day": time.Unix(86400, 0).UTC(), "tms": 1500 * time.Millisecond, "tus": 1500 * time.Microsecond,
			"tns": time.Unix(1, 5).UTC(), "dec": big.NewRat(125, 10)}
	}
	rec := func(p map[string]any) opencdc.Record {
		return opencdc.Record{Operation: opencdc.OperationCreate, Payload: opencdc.Change{After: opencdc.StructuredData(p)}}
	}
	if err := s.Check(rec(good())); err != nil {
		t.Fatalf("valid record refused: %v", err)
	}
	// a JSON number that float64 holds exactly is accepted, at its value
	for _, n := range []string{"9007199254740992", "0.5", "-0.25", "1e3", "0", "-0"} {
		p := good()
		p["d"] = json.Number(n)
		if err := s.Check(rec(p)); err != nil {
			t.Fatalf("exact %s refused: %v", n, err)
		}
	}
	exact := good()
	exact["f"] = json.Number("16777216")
	if err := s.Check(rec(exact)); err != nil {
		t.Fatalf("exact float32 refused: %v", err)
	}
	for _, tc := range []struct {
		field string
		val   any
	}{
		{"f", 0.1},                                                 // float64 not exact as float32
		{"d", int64(1<<53 + 1)},                                    // integer not exact as float64
		{"e", "B"},                                                 // not a symbol
		{"x", []byte{1, 2, 3}},                                     // wrong fixed size
		{"day", time.Unix(86400+1, 0).UTC()},                       // a date with a time of day
		{"tms", 25 * time.Hour},                                    // not a time of day
		{"tms", 1500 * time.Microsecond},                           // finer than millis
		{"tus", 1500 * time.Nanosecond},                            // finer than micros
		{"tns", time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC)},       // outside the int64 nanosecond range
		{"dec", big.NewRat(1255, 100)},                             // more fraction digits than the scale
		{"dec", big.NewRat(10000, 1)},                              // more digits than the precision
		{"d", json.Number("9007199254740993")},                     // 2^53+1: float64 would round it
		{"d", json.Number("0.1000000000000000055511151231257827")}, // float64 would round it to 0.1
		{"d", json.Number("0.1")},                                  // not exact in binary
		{"d", json.Number("1e400")},                                // out of range
		{"f", json.Number("16777217")},                             // 2^24+1: not exact in float32
		{"f", json.Number("0.5000000001")},                         // not exact in float32
	} {
		p := good()
		p[tc.field] = tc.val
		wantCode(t, s.Check(rec(p)), CodeValueMismatch, "payload."+tc.field)
	}
	// and a millisecond timestamp column refuses a finer time
	s2, err := Compile("s", 1, []byte(sample))
	if err != nil {
		t.Fatal(err)
	}
	wantCode(t, s2.Check(sampleRecord(map[string]any{"at": time.UnixMicro(1)})), CodeValueMismatch, "payload.at")
}

func TestEncode_RefusesRawPayload(t *testing.T) {
	s := mustCompile(t)
	r := sampleRecord(nil)
	r.Payload.After = opencdc.RawData(`{"id":1}`)
	wantCode(t, s.Check(r), CodePayloadNotStructured, ColPayload)
	r.Payload.After = opencdc.RawData{} // a delete
	if err := s.Check(r); err != nil {
		t.Fatalf("empty raw payload (a delete) refused: %v", err)
	}
}

func TestCompile_RefusesUnsupported(t *testing.T) {
	for name, txt := range map[string]string{
		"two-type union":  `{"type":"record","name":"r","fields":[{"name":"u","type":["string","long"]}]}`,
		"recursion":       `{"type":"record","name":"r","fields":[{"name":"next","type":["null","r"]}]}`,
		"duration":        `{"type":"record","name":"r","fields":[{"name":"d","type":{"type":"fixed","name":"D","size":12,"logicalType":"duration"}}]}`,
		"not a record":    `"string"`,
		"invalid":         `{"type":"record"`,
		"null field":      `{"type":"record","name":"r","fields":[{"name":"n","type":"null"}]}`,
		"only-null union": `{"type":"record","name":"r","fields":[{"name":"n","type":["null"]}]}`,
		"empty record":    `{"type":"record","name":"r","fields":[{"name":"e","type":{"type":"record","name":"e","fields":[]}}]}`,
	} {
		_, err := Compile("s", 1, []byte(txt))
		var e *Error
		if !errors.As(err, &e) || e.Code != CodeSchemaUnsupported {
			t.Errorf("%s: %v", name, err)
		}
		if name == "recursion" && (e == nil || !strings.Contains(e.Rule, "refers to itself")) {
			t.Errorf("recursion reported as %v", err)
		}
	}
}

// TestEncode_Zstd writes with each codec and reads back with arrow-go,
// checking the codec in the file and the values.
func TestEncode_Codecs(t *testing.T) {
	s := mustCompile(t)
	recs := []opencdc.Record{sampleRecord(nil), sampleRecord(map[string]any{"name": nil})}
	for codec, want := range map[Codec]string{CodecZstd: "ZSTD", CodecGzip: "GZIP", CodecSnappy: "SNAPPY", CodecNone: "UNCOMPRESSED"} {
		b, err := s.Encode(recs, codec)
		if err != nil {
			t.Fatal(err)
		}
		_, rows, got := readBack(t, b)
		if got != want {
			t.Fatalf("%s: codec in file %s", codec, got)
		}
		if len(rows) != 2 || rows[1][ColPayload].(map[string]any)["name"] != nil || rows[0][ColPayload].(map[string]any)["id"] != int64(1) {
			t.Fatalf("%s: rows %v", codec, rows)
		}
	}
}
