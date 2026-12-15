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

package reader

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"math/big"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/matryer/is"
	"pgregory.net/rapid"
)

// writeParquet writes rec with arrow-go's writer.
func writeParquet(t testing.TB, rec arrow.RecordBatch, rowGroup int64, opts ...parquet.WriterProperty) []byte {
	t.Helper()
	var buf bytes.Buffer
	props := parquet.NewWriterProperties(append([]parquet.WriterProperty{parquet.WithMaxRowGroupLength(rowGroup), parquet.WithCompression(compress.Codecs.Snappy)}, opts...)...)
	w, err := pqarrow.NewFileWriter(rec.Schema(), &buf, props, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func pqCfg() Config {
	return Config{Format: FormatParquet, Compression: CompressionNone, MaxRecordBytes: 1 << 20, MaxRowGroupBytes: 1 << 26}
}

func build(t testing.TB, sc *arrow.Schema, fill func(b *array.RecordBuilder)) arrow.RecordBatch {
	t.Helper()
	b := array.NewRecordBuilder(memory.NewGoAllocator(), sc)
	defer b.Release()
	fill(b)
	return b.NewRecordBatch()
}

func TestParquet_Mapping(t *testing.T) {
	is := is.New(t)
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "i8", Type: arrow.PrimitiveTypes.Int8, Nullable: true},
		{Name: "u64", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
		{Name: "f32", Type: arrow.PrimitiveTypes.Float32, Nullable: true},
		{Name: "dec", Type: &arrow.Decimal128Type{Precision: 9, Scale: 2}, Nullable: true},
		{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "bin", Type: arrow.BinaryTypes.Binary, Nullable: true},
		{Name: "fsb", Type: &arrow.FixedSizeBinaryType{ByteWidth: 2}, Nullable: true},
		{Name: "date", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
		{Name: "t32", Type: arrow.FixedWidthTypes.Time32ms, Nullable: true},
		{Name: "t64", Type: arrow.FixedWidthTypes.Time64us, Nullable: true},
		{Name: "tsutc", Type: &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"}, Nullable: true},
		{Name: "tslocal", Type: &arrow.TimestampType{Unit: arrow.Nanosecond}, Nullable: true},
		{Name: "l", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true},
		{Name: "m", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64), Nullable: true},
		{Name: "st", Type: arrow.StructOf(arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true}), Nullable: true},
	}, nil)
	rec := build(t, sc, func(b *array.RecordBuilder) {
		b.Field(0).(*array.Int8Builder).AppendValues([]int8{-5, 0}, []bool{true, false})
		b.Field(1).(*array.Uint64Builder).AppendValues([]uint64{math.MaxUint64, 0}, nil)
		b.Field(2).(*array.Float32Builder).AppendValues([]float32{1.5, float32(math.NaN())}, nil)
		b.Field(3).(*array.Decimal128Builder).AppendValues([]decimal128.Num{decimal128.FromI64(-123), decimal128.FromI64(5)}, nil)
		b.Field(4).(*array.StringBuilder).AppendValues([]string{"héllo", ""}, []bool{true, true})
		b.Field(5).(*array.BinaryBuilder).AppendValues([][]byte{{0, 1, 0xff}, {}}, []bool{true, true})
		b.Field(6).(*array.FixedSizeBinaryBuilder).AppendValues([][]byte{{1, 2}, nil}, []bool{true, false})
		b.Field(7).(*array.Date32Builder).AppendValues([]arrow.Date32{20801, 0}, nil)
		b.Field(8).(*array.Time32Builder).AppendValues([]arrow.Time32{45296789, 0}, nil)
		b.Field(9).(*array.Time64Builder).AppendValues([]arrow.Time64{45296000001, 0}, nil)
		b.Field(10).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1797282081123, 0}, nil)
		b.Field(11).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1797282081123456789, -1}, nil)
		lb := b.Field(12).(*array.ListBuilder)
		lb.Append(true)
		lb.ValueBuilder().(*array.Int32Builder).AppendValues([]int32{1, 0}, []bool{true, false})
		lb.Append(true) // empty, not null
		mb := b.Field(13).(*array.MapBuilder)
		mb.Append(true)
		mb.KeyBuilder().(*array.StringBuilder).AppendValues([]string{"z", "a"}, nil)
		mb.ItemBuilder().(*array.Int64Builder).AppendValues([]int64{1, 0}, []bool{true, false})
		mb.AppendNull()
		sb := b.Field(14).(*array.StructBuilder)
		sb.Append(true)
		sb.FieldBuilder(0).(*array.Int32Builder).Append(7)
		sb.AppendNull()
	})
	got, err := all(t, pqCfg(), writeParquet(t, rec, 10))
	is.NoErr(err)
	is.Equal(got, []string{
		`{"i8":-5,"u64":18446744073709551615,"f32":1.5,"dec":"-1.23","s":"héllo","bin":"AAH/","fsb":"AQI=","date":"2026-12-14","t32":"12:34:56.789","t64":"12:34:56.000001","tsutc":"2026-12-14T21:01:21.123Z","tslocal":"2026-12-14T21:01:21.123456789","l":[1,null],"m":[{"key":"z","value":1},{"key":"a","value":null}],"st":{"a":7}}`,
		`{"i8":null,"u64":0,"f32":"NaN","dec":"0.05","s":"","bin":"","fsb":null,"date":"1970-01-01","t32":"00:00:00.000","t64":"00:00:00.000000","tsutc":"1970-01-01T00:00:00.000Z","tslocal":"1969-12-31T23:59:59.999999999","l":[],"m":null,"st":null}`,
	})
}

func TestParquet_Int96(t *testing.T) {
	is := is.New(t)
	sc := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: arrow.FixedWidthTypes.Timestamp_ns, Nullable: true}}, nil)
	rec := build(t, sc, func(b *array.RecordBuilder) {
		b.Field(0).(*array.TimestampBuilder).AppendValues([]arrow.Timestamp{1797282081123456789}, nil)
	})
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &buf, parquet.NewWriterProperties(), pqarrow.NewArrowWriterProperties(pqarrow.WithDeprecatedInt96Timestamps(true)))
	is.NoErr(err)
	is.NoErr(w.Write(rec))
	is.NoErr(w.Close())
	got, err := all(t, pqCfg(), buf.Bytes())
	is.NoErr(err)
	// INT96 is read as an instant in UTC, at nanosecond precision.
	is.Equal(got, []string{`{"ts":"2026-12-14T21:01:21.123456789Z"}`})
}

func TestParquet_UUID(t *testing.T) {
	is := is.New(t)
	sc := arrow.NewSchema([]arrow.Field{{Name: "id", Type: extensions.NewUUIDType(), Nullable: true}}, nil)
	rec := build(t, sc, func(b *array.RecordBuilder) {
		is.NoErr(b.Field(0).(*extensions.UUIDBuilder).AppendValueFromString("0191f5e2-7c3a-7b4e-9a1d-2b3c4d5e6f70"))
		b.Field(0).AppendNull()
	})
	got, err := all(t, pqCfg(), writeParquet(t, rec, 10))
	is.NoErr(err)
	is.Equal(got, []string{`{"id":"0191f5e2-7c3a-7b4e-9a1d-2b3c4d5e6f70"}`, `{"id":null}`})
}

func TestParquet_ManyRowGroups(t *testing.T) {
	is := is.New(t)
	sc := arrow.NewSchema([]arrow.Field{{Name: "n", Type: arrow.PrimitiveTypes.Int64}}, nil)
	rec := build(t, sc, func(b *array.RecordBuilder) {
		for i := int64(0); i < 1000; i++ {
			b.Field(0).(*array.Int64Builder).Append(i)
		}
	})
	got, err := all(t, pqCfg(), writeParquet(t, rec, 7))
	is.NoErr(err)
	is.Equal(len(got), 1000)
	is.Equal(got[999], `{"n":999}`)
}

// rewriteFooter re-encodes a Parquet file's footer after edit changed it.
func rewriteFooter(t *testing.T, file []byte, edit func(md *metadata.FileMetaData)) []byte {
	t.Helper()
	n := len(file)
	footerLen := int(binary.LittleEndian.Uint32(file[n-8 : n-4]))
	footerAt := n - 8 - footerLen
	md, err := metadata.NewFileMetaData(file[footerAt:n-8], nil)
	if err != nil {
		t.Fatal(err)
	}
	edit(md)
	var buf bytes.Buffer
	if _, err := md.WriteTo(&buf, nil); err != nil {
		t.Fatal(err)
	}
	out := append([]byte(nil), file[:footerAt]...)
	out = append(out, buf.Bytes()...)
	out = binary.LittleEndian.AppendUint32(out, uint32(buf.Len()))
	return append(out, "PAR1"...)
}

func smallFile(t *testing.T) []byte {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	rec := build(t, sc, func(b *array.RecordBuilder) {
		b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}, nil)
		b.Field(1).(*array.StringBuilder).AppendValues([]string{"x", "y", "z"}, nil)
	})
	return writeParquet(t, rec, 100, parquet.WithDictionaryDefault(false))
}

func parquetErr(t *testing.T, err error) *Error {
	t.Helper()
	re := readerErr(t, err)
	if !errors.Is(err, ErrParquetFailed) {
		t.Fatalf("want s3.reader.parquet_failed, got %v", err)
	}
	return re
}

// A column chunk with fewer values than its row group has rows is what a
// lax reader pads with nulls. The reader fails the object instead, whether
// the metadata says so (the declared count) or only the pages do.
func TestParquet_ShortColumnFails(t *testing.T) {
	file := smallFile(t)
	for name, edit := range map[string]func(md *metadata.FileMetaData){
		"declared": func(md *metadata.FileMetaData) {
			md.NumRows++
			md.RowGroups[0].NumRows++
		},
		"pages only": func(md *metadata.FileMetaData) {
			md.NumRows++
			md.RowGroups[0].NumRows++
			for _, cc := range md.RowGroups[0].Columns {
				cc.MetaData.NumValues++
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			got, err := all(t, pqCfg(), rewriteFooter(t, file, edit))
			re := parquetErr(t, err)
			is.Equal(len(got), 0) // nothing, not three rows and a padded fourth
			is.Equal(re.RowGroup, 0)
			is.True(re.Column != "")
		})
	}
}

// Declared sizes over the bound fail the object before the library
// allocates by them.
func TestParquet_RowGroupChecks(t *testing.T) {
	file := smallFile(t)
	for name, edit := range map[string]func(md *metadata.FileMetaData){
		"row group size":    func(md *metadata.FileMetaData) { md.RowGroups[0].TotalByteSize = 1 << 40 },
		"chunk size":        func(md *metadata.FileMetaData) { md.RowGroups[0].Columns[0].MetaData.TotalUncompressedSize = 1 << 40 },
		"negative size":     func(md *metadata.FileMetaData) { md.RowGroups[0].Columns[0].MetaData.TotalCompressedSize = -1 },
		"unsupported codec": func(md *metadata.FileMetaData) { md.RowGroups[0].Columns[1].MetaData.Codec = 3 }, // LZO
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			got, err := all(t, pqCfg(), rewriteFooter(t, file, edit))
			_ = parquetErr(t, err)
			is.Equal(len(got), 0)
		})
	}
	t.Run("a small bound refuses the row group", func(t *testing.T) {
		is := is.New(t)
		c := pqCfg()
		c.MaxRowGroupBytes = 16
		_, err := all(t, c, file)
		re := parquetErr(t, err)
		is.True(strings.Contains(re.Reason, "maxRowGroupBytes"))
	})
}

func TestParquet_Failures(t *testing.T) {
	file := smallFile(t)
	for name, body := range map[string][]byte{
		"not parquet":      []byte("this is not a parquet file at all"),
		"empty":            nil,
		"truncated footer": file[:len(file)-3],
		"truncated data":   append([]byte("PAR1"), file[len(file)/2:]...),
		"corrupt page":     corruptFirstPage(file),
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			got, err := all(t, pqCfg(), body)
			_ = parquetErr(t, err)
			is.Equal(len(got), 0)
		})
	}
	t.Run("invalid UTF-8 in a string column", func(t *testing.T) {
		is := is.New(t)
		sc := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String}}, nil)
		rec := build(t, sc, func(b *array.RecordBuilder) {
			b.Field(0).(*array.StringBuilder).AppendValues([]string{"ok", "bad\xff"}, nil)
		})
		got, err := all(t, pqCfg(), writeParquet(t, rec, 10))
		re := parquetErr(t, err)
		is.Equal(got, []string{`{"s":"ok"}`})
		is.Equal(re.Index, 1)
		is.Equal(re.Column, "s")
	})
	t.Run("a timestamp past year 9999", func(t *testing.T) {
		sc := arrow.NewSchema([]arrow.Field{{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Millisecond, TimeZone: "UTC"}}}, nil)
		rec := build(t, sc, func(b *array.RecordBuilder) {
			b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(int64(maxUnixSec+1) * 1000))
		})
		_, err := all(t, pqCfg(), writeParquet(t, rec, 10))
		_ = parquetErr(t, err)
	})
	t.Run("a row over maxRecordBytes", func(t *testing.T) {
		is := is.New(t)
		c := pqCfg()
		c.MaxRecordBytes = 8
		_, err := all(t, c, file)
		re := parquetErr(t, err)
		is.True(strings.Contains(re.Reason, "maxRecordBytes"))
	})
}

// corruptFirstPage flips bytes inside the first data page's values.
func corruptFirstPage(file []byte) []byte {
	out := append([]byte(nil), file...)
	for i := 30; i < 60 && i < len(out); i++ {
		out[i] ^= 0x5a
	}
	return out
}

// The memory bound is enforced by the allocator: a row group whose decoded
// data needs more than twice the bound fails, even when its declared sizes
// pass.
func TestParquet_AllocationBound(t *testing.T) {
	is := is.New(t)
	sc := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String}}, nil)
	rec := build(t, sc, func(b *array.RecordBuilder) {
		for i := 0; i < 2000; i++ {
			b.Field(0).(*array.StringBuilder).Append(strings.Repeat("x", 500)) // dictionary-encoded: tiny on disk
		}
	})
	file := writeParquet(t, rec, 1<<20, parquet.WithDictionaryDefault(true))
	c := pqCfg()
	c.MaxRowGroupBytes = 200 << 10
	_, err := all(t, c, rewriteFooter(t, file, func(md *metadata.FileMetaData) {
		md.RowGroups[0].TotalByteSize = 1 // under the bound, as a crafted file could claim
		for _, cc := range md.RowGroups[0].Columns {
			cc.MetaData.TotalUncompressedSize = 1
		}
	}))
	re := parquetErr(t, err)
	is.True(strings.Contains(re.Reason, "memory"))
}

// --- property: what arrow-go writes, the reader reads back exactly ---

type propRow struct {
	i64   *int64
	u64   *uint64
	f64   *float64
	s     *string
	b     []byte // nil: null
	dec   *int64 // unscaled, scale 4
	ts    *int64 // microseconds, UTC
	date  *int32
	tod   *int64 // nanoseconds of day
	list  []*int32
	listN bool // list is null
	m     [][2]any
	mN    bool
	st    *[2]any // a int32 (nil: null), s string
}

func ptr[T any](v T) *T { return &v }

func drawRow(t *rapid.T) propRow {
	maybe := func(label string) bool { return rapid.IntRange(0, 4).Draw(t, label) == 0 } // null 1 in 5
	var r propRow
	if !maybe("i64 null") {
		r.i64 = ptr(rapid.Int64().Draw(t, "i64"))
	}
	if !maybe("u64 null") {
		r.u64 = ptr(rapid.Uint64().Draw(t, "u64"))
	}
	if !maybe("f64 null") {
		r.f64 = ptr(rapid.Float64().Draw(t, "f64"))
	}
	if !maybe("s null") {
		r.s = ptr(rapid.String().Draw(t, "s"))
	}
	if !maybe("b null") {
		r.b = rapid.SliceOfN(rapid.Byte(), 0, 8).Draw(t, "b")
	}
	if !maybe("dec null") {
		r.dec = ptr(rapid.Int64().Draw(t, "dec"))
	}
	if !maybe("ts null") {
		r.ts = ptr(rapid.Int64Range(-62135596800000000, 253402300799999999).Draw(t, "ts"))
	}
	if !maybe("date null") {
		r.date = ptr(rapid.Int32Range(-719162, 2932896).Draw(t, "date"))
	}
	if !maybe("tod null") {
		r.tod = ptr(rapid.Int64Range(0, 86400*int64(time.Second)-1).Draw(t, "tod"))
	}
	if r.listN = maybe("list null"); !r.listN {
		for i, n := 0, rapid.IntRange(0, 3).Draw(t, "list len"); i < n; i++ {
			if maybe("item null") {
				r.list = append(r.list, nil)
			} else {
				r.list = append(r.list, ptr(rapid.Int32().Draw(t, "item")))
			}
		}
	}
	if r.mN = maybe("map null"); !r.mN {
		for i, n := 0, rapid.IntRange(0, 3).Draw(t, "map len"); i < n; i++ {
			var v any
			if !maybe("value null") {
				v = rapid.Int64().Draw(t, "value")
			}
			r.m = append(r.m, [2]any{rapid.StringN(0, 4, 16).Draw(t, "key"), v})
		}
	}
	if !maybe("struct null") {
		var a any
		if !maybe("a null") {
			a = rapid.Int32().Draw(t, "a")
		}
		r.st = &[2]any{a, rapid.String().Draw(t, "st s")}
	}
	return r
}

var propSchema = arrow.NewSchema([]arrow.Field{
	{Name: "i64", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "u64", Type: arrow.PrimitiveTypes.Uint64, Nullable: true},
	{Name: "f64", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true},
	{Name: "b", Type: arrow.BinaryTypes.Binary, Nullable: true},
	{Name: "dec", Type: &arrow.Decimal128Type{Precision: 38, Scale: 4}, Nullable: true},
	{Name: "ts", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
	{Name: "date", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
	{Name: "tod", Type: arrow.FixedWidthTypes.Time64ns, Nullable: true},
	{Name: "list", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true},
	{Name: "m", Type: arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int64), Nullable: true},
	{Name: "st", Type: arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		arrow.Field{Name: "s", Type: arrow.BinaryTypes.String},
	), Nullable: true},
}, nil)

func appendRow(b *array.RecordBuilder, r propRow) {
	opt := func(fb array.Builder, set bool, add func()) {
		if set {
			add()
		} else {
			fb.AppendNull()
		}
	}
	opt(b.Field(0), r.i64 != nil, func() { b.Field(0).(*array.Int64Builder).Append(*r.i64) })
	opt(b.Field(1), r.u64 != nil, func() { b.Field(1).(*array.Uint64Builder).Append(*r.u64) })
	opt(b.Field(2), r.f64 != nil, func() { b.Field(2).(*array.Float64Builder).Append(*r.f64) })
	opt(b.Field(3), r.s != nil, func() { b.Field(3).(*array.StringBuilder).Append(*r.s) })
	opt(b.Field(4), r.b != nil, func() { b.Field(4).(*array.BinaryBuilder).Append(r.b) })
	opt(b.Field(5), r.dec != nil, func() { b.Field(5).(*array.Decimal128Builder).Append(decimal128.FromI64(*r.dec)) })
	opt(b.Field(6), r.ts != nil, func() { b.Field(6).(*array.TimestampBuilder).Append(arrow.Timestamp(*r.ts)) })
	opt(b.Field(7), r.date != nil, func() { b.Field(7).(*array.Date32Builder).Append(arrow.Date32(*r.date)) })
	opt(b.Field(8), r.tod != nil, func() { b.Field(8).(*array.Time64Builder).Append(arrow.Time64(*r.tod)) })
	lb := b.Field(9).(*array.ListBuilder)
	if r.listN {
		lb.AppendNull()
	} else {
		lb.Append(true)
		for _, v := range r.list {
			if v == nil {
				lb.ValueBuilder().AppendNull()
			} else {
				lb.ValueBuilder().(*array.Int32Builder).Append(*v)
			}
		}
	}
	mb := b.Field(10).(*array.MapBuilder)
	if r.mN {
		mb.AppendNull()
	} else {
		mb.Append(true)
		for _, kv := range r.m {
			mb.KeyBuilder().(*array.StringBuilder).Append(kv[0].(string))
			if kv[1] == nil {
				mb.ItemBuilder().AppendNull()
			} else {
				mb.ItemBuilder().(*array.Int64Builder).Append(kv[1].(int64))
			}
		}
	}
	sb := b.Field(11).(*array.StructBuilder)
	if r.st == nil {
		sb.AppendNull()
	} else {
		sb.Append(true)
		if r.st[0] == nil {
			sb.FieldBuilder(0).AppendNull()
		} else {
			sb.FieldBuilder(0).(*array.Int32Builder).Append(r.st[0].(int32))
		}
		sb.FieldBuilder(1).(*array.StringBuilder).Append(r.st[1].(string))
	}
}

// expectJSON is the row as the README's mapping table says it reads,
// written independently of the reader's encoder.
func expectJSON(r propRow) string {
	j := func(v any) string { b, _ := json.Marshal(v); return string(b) }
	var parts []string
	add := func(name, v string) { parts = append(parts, j(name)+":"+v) }
	null := "null"
	str := func(set bool, f func() string) string {
		if !set {
			return null
		}
		return f()
	}
	add("i64", str(r.i64 != nil, func() string { return strconv.FormatInt(*r.i64, 10) }))
	add("u64", str(r.u64 != nil, func() string { return strconv.FormatUint(*r.u64, 10) }))
	add("f64", str(r.f64 != nil, func() string {
		switch f := *r.f64; {
		case math.IsNaN(f):
			return `"NaN"`
		case math.IsInf(f, 1):
			return `"Infinity"`
		case math.IsInf(f, -1):
			return `"-Infinity"`
		default:
			return strconv.FormatFloat(f, 'g', -1, 64)
		}
	}))
	add("s", str(r.s != nil, func() string { return j(*r.s) }))
	add("b", str(r.b != nil, func() string { return j(base64.StdEncoding.EncodeToString(r.b)) }))
	add("dec", str(r.dec != nil, func() string {
		return j(new(big.Rat).SetFrac(big.NewInt(*r.dec), big.NewInt(10000)).FloatString(4))
	}))
	add("ts", str(r.ts != nil, func() string { return j(time.UnixMicro(*r.ts).UTC().Format("2006-01-02T15:04:05.000000Z")) }))
	add("date", str(r.date != nil, func() string {
		return j(time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, int(*r.date)).Format("2006-01-02"))
	}))
	add("tod", str(r.tod != nil, func() string {
		return j(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(*r.tod)).Format("15:04:05.000000000"))
	}))
	add("list", str(!r.listN, func() string {
		var items []string
		for _, v := range r.list {
			if v == nil {
				items = append(items, null)
			} else {
				items = append(items, strconv.Itoa(int(*v)))
			}
		}
		return "[" + strings.Join(items, ",") + "]"
	}))
	add("m", str(!r.mN, func() string {
		var items []string
		for _, kv := range r.m {
			v := null
			if kv[1] != nil {
				v = strconv.FormatInt(kv[1].(int64), 10)
			}
			items = append(items, `{"key":`+j(kv[0])+`,"value":`+v+`}`)
		}
		return "[" + strings.Join(items, ",") + "]"
	}))
	add("st", str(r.st != nil, func() string {
		a := null
		if r.st[0] != nil {
			a = strconv.Itoa(int(r.st[0].(int32)))
		}
		return `{"a":` + a + `,"s":` + j(r.st[1]) + `}`
	}))
	return "{" + strings.Join(parts, ",") + "}"
}

// Property: random rows written by arrow-go's Parquet writer read back as
// exactly the JSON the mapping table defines, row for row, across row
// groups, with nulls and empty values kept apart.
func TestParquet_PropertyRoundTrip(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		rows := rapid.SliceOfN(rapid.Custom(drawRow), 0, 30).Draw(rt, "rows")
		rec := build(t, propSchema, func(b *array.RecordBuilder) {
			for _, r := range rows {
				appendRow(b, r)
			}
		})
		defer rec.Release()
		dict := rapid.Bool().Draw(rt, "dictionary")
		codec := rapid.SampledFrom([]compress.Compression{compress.Codecs.Uncompressed, compress.Codecs.Snappy, compress.Codecs.Gzip, compress.Codecs.Zstd}).Draw(rt, "codec")
		file := writeParquet(t, rec, int64(rapid.IntRange(1, 8).Draw(rt, "row group")), parquet.WithDictionaryDefault(dict), parquet.WithCompression(codec))
		got, err := all(t, pqCfg(), file)
		if err != nil {
			rt.Fatalf("read: %v", err)
		}
		if len(got) != len(rows) {
			rt.Fatalf("read %d rows, wrote %d", len(got), len(rows))
		}
		for i := range rows {
			if want := expectJSON(rows[i]); got[i] != want {
				rt.Fatalf("row %d:\n got %s\nwant %s", i, got[i], want)
			}
			if !json.Valid([]byte(got[i])) {
				rt.Fatalf("row %d is not valid JSON", i)
			}
		}
	})
}

func TestDecimalString(t *testing.T) {
	is := is.New(t)
	for _, tc := range []struct {
		v     int64
		scale int32
		want  string
	}{
		{0, 0, "0"}, {5, 2, "0.05"}, {-5, 2, "-0.05"}, {12345, 2, "123.45"}, {-12345, 3, "-12.345"}, {100, 0, "100"}, {12, -2, "1200"}, {0, -2, "0"},
	} {
		is.Equal(decimalString(big.NewInt(tc.v), tc.scale), tc.want)
	}
}

// A short leaf nested inside a struct or a list must fail the object, not
// produce a struct or list with a wrong or missing value.
//
//   - declared: the nested leaf's chunk declares fewer values than the row
//     group has rows (every other chunk declares enough);
//   - pages: every chunk declares enough, but the pages hold one row too
//     few. The nested column comes first in the schema, so it is the column
//     the reader checks first and must name.
func TestParquet_ShortNestedLeafFails(t *testing.T) {
	st := arrow.Field{Name: "st", Type: arrow.StructOf(
		arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		arrow.Field{Name: "b", Type: arrow.BinaryTypes.String, Nullable: true},
	), Nullable: true}
	l := arrow.Field{Name: "l", Type: arrow.ListOf(arrow.PrimitiveTypes.Int32), Nullable: true}
	id := arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64}
	fileWith := func(t *testing.T, fields ...arrow.Field) []byte {
		sc := arrow.NewSchema(fields, nil)
		rec := build(t, sc, func(b *array.RecordBuilder) {
			for i := 0; i < 3; i++ {
				for j, f := range fields {
					switch f.Name {
					case "id":
						b.Field(j).(*array.Int64Builder).Append(int64(i))
					case "st":
						sb := b.Field(j).(*array.StructBuilder)
						sb.Append(true)
						sb.FieldBuilder(0).(*array.Int64Builder).Append(int64(10 * i))
						sb.FieldBuilder(1).(*array.StringBuilder).Append(strings.Repeat("b", i+1))
					case "l":
						// at most one item per row, so the leaf holds one
						// level entry per row
						lb := b.Field(j).(*array.ListBuilder)
						switch i {
						case 0:
							lb.Append(true)
						case 1:
							lb.Append(true)
							lb.ValueBuilder().(*array.Int32Builder).Append(5)
						default:
							lb.AppendNull()
						}
					}
				}
			}
		})
		file := writeParquet(t, rec, 100, parquet.WithDictionaryDefault(false))
		if got, err := all(t, pqCfg(), file); err != nil || len(got) != 3 {
			t.Fatalf("the unmodified file must read: %v %v", got, err)
		}
		return file
	}
	// bump claims one more row; every leaf chunk but skip claims one more value.
	bump := func(skip string) func(md *metadata.FileMetaData) {
		return func(md *metadata.FileMetaData) {
			md.NumRows++
			md.RowGroups[0].NumRows++
			for _, cc := range md.RowGroups[0].Columns {
				if strings.Join(cc.MetaData.PathInSchema, ".") != skip {
					cc.MetaData.NumValues++
				}
			}
		}
	}
	for _, tc := range []struct {
		name   string
		fields []arrow.Field
		skip   string
		column string
	}{
		{"struct leaf, declared", []arrow.Field{id, st, l}, "st.b", "st.b"},
		{"list leaf, declared", []arrow.Field{id, st, l}, "l.list.element", "l.list.element"},
		{"struct, pages", []arrow.Field{st, id, l}, "", "st"},
		{"list, pages", []arrow.Field{l, id, st}, "", "l"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			got, err := all(t, pqCfg(), rewriteFooter(t, fileWith(t, tc.fields...), bump(tc.skip)))
			re := parquetErr(t, err)
			is.Equal(len(got), 0) // no row at all, so no struct or list with a wrong value
			is.Equal(re.RowGroup, 0)
			is.Equal(re.Column, tc.column)
		})
	}
}
