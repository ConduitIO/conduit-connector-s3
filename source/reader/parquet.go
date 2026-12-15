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
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// maxNesting bounds how deep the encoder recurses into nested values, so a
// crafted schema cannot overflow the stack (which no recover catches).
const maxNesting = 64

// parquetDecoder returns one JSON object per Parquet row, columns in schema
// order, read through apache/arrow-go's pqarrow, one row group at a time and
// one top-level column at a time, all in the caller's goroutine
// (ArrowReadProperties.Parallel is false), so a panic inside the library
// reaches the recover in Next.
//
// Fail closed (invariant 6). Before a row group is read, its declared sizes
// are checked against reader.parquet.maxRowGroupBytes, every column chunk's
// codec must be one the library supports, and every leaf column chunk must
// declare at least one value per row. After it is read, every column must
// hold exactly the row group's row count: a short column is never padded.
// Every decode error, panic, allocation over the memory bound, value the
// mapping cannot represent and record over reader.maxRecordBytes fails the
// object with s3.reader.parquet_failed, naming the row group and the column.
// The value mapping is in the README (and encodeValue).
type parquetDecoder struct {
	body        []byte
	limit       int64 // reader.maxRecordBytes
	maxRowGroup int64 // reader.parquet.maxRowGroupBytes

	alloc *boundedAllocator
	rdr   *file.Reader
	fr    *pqarrow.FileReader
	md    *metadata.FileMetaData
	names []string

	rg     int // next row group to load
	cur    int // row group loaded, -1 before the first
	rows   int64
	row    int64
	cols   []*columnCursor
	index  int
	err    error
	closed bool
}

type columnCursor struct {
	data  *arrow.Chunked
	chunk int
	pos   int
}

func (c *columnCursor) next() (arrow.Array, int) {
	for c.pos >= c.data.Chunks()[c.chunk].Len() {
		c.chunk++
		c.pos = 0
	}
	a, i := c.data.Chunks()[c.chunk], c.pos
	c.pos++
	return a, i
}

func newParquet(body []byte, limit, maxRowGroup int64) *parquetDecoder {
	return &parquetDecoder{body: body, limit: limit, maxRowGroup: maxRowGroup, cur: -1}
}

// errAllocLimit is what the bounded allocator panics with.
var errAllocLimit = errors.New("decoding needs more memory than the bound allows")

// boundedAllocator refuses an allocation that would take the live bytes it
// handed out past limit. memory.Allocator has no error return, so it panics;
// the library and Next recover the panic into an error.
type boundedAllocator struct {
	base  memory.Allocator
	limit int64
	used  atomic.Int64
}

func (a *boundedAllocator) reserve(n int64) {
	if n > 0 && a.used.Add(n) > a.limit {
		a.used.Add(-n)
		panic(errAllocLimit)
	}
	if n < 0 {
		a.used.Add(n)
	}
}

func (a *boundedAllocator) Allocate(size int) []byte {
	a.reserve(int64(size))
	return a.base.Allocate(size)
}

func (a *boundedAllocator) Reallocate(size int, b []byte) []byte {
	a.reserve(int64(size) - int64(len(b)))
	return a.base.Reallocate(size, b)
}

func (a *boundedAllocator) Free(b []byte) {
	a.used.Add(-int64(len(b)))
	a.base.Free(b)
}

func (d *parquetDecoder) failAt(rg int, column, reason string) error {
	offset := int64(-1)
	if d.md != nil && rg >= 0 && rg < d.md.NumRowGroups() {
		if m := d.md.RowGroup(rg); m != nil {
			offset = m.FileOffset()
			if cc, err := m.ColumnChunk(0); err == nil && offset <= 0 {
				offset = cc.DataPageOffset()
			}
		}
	}
	e := formatFailure(ErrParquetFailed, d.index, offset, reason)
	e.RowGroup, e.Column = rg, column
	d.err = e
	d.release()
	return d.err
}

func (d *parquetDecoder) release() {
	for _, c := range d.cols {
		if c != nil && c.data != nil {
			c.data.Release()
		}
	}
	d.cols = nil
	if d.rdr != nil && !d.closed {
		d.closed = true
		_ = d.rdr.Close()
	}
}

// Next returns the next row.
func (d *parquetDecoder) Next() (rec []byte, err error) {
	if d.err != nil {
		return nil, d.err
	}
	defer func() {
		if p := recover(); p != nil {
			rec, err = nil, d.failAt(d.cur, "", "the Parquet library failed on the file: "+panicText(p))
		}
	}()
	if d.rdr == nil {
		if err := d.open(); err != nil {
			return nil, err
		}
	}
	for d.cols == nil || d.row >= d.rows {
		if d.rg >= d.md.NumRowGroups() {
			d.release()
			d.err = io.EOF
			return nil, io.EOF
		}
		if err := d.load(d.rg); err != nil {
			return nil, err
		}
		d.rg++
	}
	out := []byte{'{'}
	for i, c := range d.cols {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, d.names[i])
		out = append(out, ':')
		a, j := c.next()
		if out, err = encodeValue(out, a, j, 0); err != nil {
			return nil, d.failAt(d.cur, d.names[i], fmt.Sprintf("row %d: %v", d.row, err))
		}
	}
	out = append(out, '}')
	if int64(len(out)) > d.limit {
		return nil, d.failAt(d.cur, "", fmt.Sprintf("row %d is larger than reader.maxRecordBytes (%d) as JSON", d.row, d.limit))
	}
	d.row++
	d.index++
	return out, nil
}

func (d *parquetDecoder) open() error {
	d.alloc = &boundedAllocator{base: memory.NewGoAllocator(), limit: 2 * d.maxRowGroup}
	props := parquet.NewReaderProperties(d.alloc)
	// Memory bound: a page whose header declares more than the row group
	// bound is refused before its buffer is allocated.
	props.MaxCompressedPageSize = d.maxRowGroup
	props.MaxUncompressedPageSize = d.maxRowGroup
	rdr, err := file.NewParquetReader(bytes.NewReader(d.body), file.WithReadProps(props))
	if err != nil {
		return d.failAt(-1, "", "not a Parquet file, or its footer does not parse: "+errText(err))
	}
	d.rdr, d.md = rdr, rdr.MetaData()
	if d.md.NumRows < 0 {
		return d.failAt(-1, "", "the footer has a negative row count")
	}
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{Parallel: false, BatchSize: 1 << 16}, d.alloc)
	if err != nil {
		return d.failAt(-1, "", "the schema cannot be read as Arrow: "+errText(err))
	}
	d.fr = fr
	seen := map[string]bool{}
	for _, f := range fr.Manifest.Fields {
		name := f.Field.Name
		if !utf8.ValidString(name) {
			return d.failAt(-1, "", "a column name is not valid UTF-8")
		}
		if seen[name] {
			return d.failAt(-1, name, "two top-level columns have the same name, which one JSON object cannot hold")
		}
		seen[name] = true
		d.names = append(d.names, name)
	}
	var total int64
	for i := 0; i < d.md.NumRowGroups(); i++ {
		total += d.md.RowGroup(i).NumRows()
	}
	if total != d.md.NumRows {
		return d.failAt(-1, "", fmt.Sprintf("the row groups hold %d rows, the footer says %d", total, d.md.NumRows))
	}
	return nil
}

// load reads row group rg, one top-level column at a time.
func (d *parquetDecoder) load(rg int) error {
	for _, c := range d.cols {
		c.data.Release()
	}
	d.cols, d.cur, d.row = nil, rg, 0
	m := d.md.RowGroup(rg)
	rows := m.NumRows()
	if rows < 0 {
		return d.failAt(rg, "", "the row group has a negative row count")
	}
	// Invariant 6 and the memory bound, before anything is allocated.
	// guard: parquet-row-group-checked tests=TestParquet_RowGroupChecks|TestParquet_ShortNestedLeafFails
	if err := d.checkRowGroup(rg, m); err != nil {
		return err
	}
	d.rows = rows
	ctx := context.Background()
	cols := make([]*columnCursor, 0, len(d.fr.Manifest.Fields))
	for i := range d.fr.Manifest.Fields {
		leaves := leafColumns(&d.fr.Manifest.Fields[i], nil)
		tbl, err := d.fr.ReadRowGroups(ctx, leaves, []int{rg})
		if err != nil {
			for _, c := range cols {
				c.data.Release()
			}
			return d.failAt(rg, d.names[i], "could not decode: "+errText(err))
		}
		data := tbl.Column(0).Data()
		data.Retain()
		tbl.Release()
		cols = append(cols, &columnCursor{data: data})
		// Invariant 6: a column that decodes to fewer (or more) values than
		// the row group has rows is never padded or cut to fit.
		// guard: parquet-column-length tests=TestParquet_ShortColumnFails|TestParquet_ShortNestedLeafFails
		if int64(data.Len()) != rows {
			d.cols = cols
			return d.failAt(rg, d.names[i], fmt.Sprintf("the column decodes to %d values, the row group has %d rows", data.Len(), rows))
		}
	}
	d.cols = cols
	return nil
}

func (d *parquetDecoder) checkRowGroup(rg int, m *metadata.RowGroupMetaData) error {
	rows := m.NumRows()
	if m.TotalByteSize() > d.maxRowGroup {
		return d.failAt(rg, "", fmt.Sprintf("the row group declares %d bytes uncompressed, more than reader.parquet.maxRowGroupBytes (%d)", m.TotalByteSize(), d.maxRowGroup))
	}
	var sum int64
	for j := 0; j < m.NumColumns(); j++ {
		cc, err := m.ColumnChunk(j)
		if err != nil {
			return d.failAt(rg, strconv.Itoa(j), "the column chunk metadata does not parse: "+errText(err))
		}
		name := cc.PathInSchema().String()
		if _, err := compress.GetCodec(cc.Compression()); err != nil {
			return d.failAt(rg, name, fmt.Sprintf("compression codec %s is not supported", cc.Compression()))
		}
		u, c := cc.TotalUncompressedSize(), cc.TotalCompressedSize()
		if u < 0 || c < 0 {
			return d.failAt(rg, name, "the column chunk declares a negative size")
		}
		if u > d.maxRowGroup || c > d.maxRowGroup {
			return d.failAt(rg, name, fmt.Sprintf("the column chunk declares more than reader.parquet.maxRowGroupBytes (%d)", d.maxRowGroup))
		}
		sum += u
		if sum > d.maxRowGroup {
			return d.failAt(rg, name, fmt.Sprintf("the row group's column chunks declare more than reader.parquet.maxRowGroupBytes (%d) uncompressed", d.maxRowGroup))
		}
		// Every row puts at least one level into every leaf column (a null
		// or an empty list too), so fewer values than rows is a short chunk.
		if cc.NumValues() < rows {
			return d.failAt(rg, name, fmt.Sprintf("the column chunk declares %d values for %d rows", cc.NumValues(), rows))
		}
	}
	return nil
}

func leafColumns(f *pqarrow.SchemaField, out []int) []int {
	if f.IsLeaf() {
		return append(out, f.ColIndex)
	}
	for i := range f.Children {
		out = leafColumns(&f.Children[i], out)
	}
	return out
}

// errUnsupported marks a value the mapping cannot represent.
var errUnsupported = errors.New("not representable")

// encodeValue appends the JSON of a.Value(i). See the README's table.
//
//nolint:gocyclo // one switch over Arrow's types: the mapping table
func encodeValue(out []byte, a arrow.Array, i, depth int) ([]byte, error) {
	if depth > maxNesting {
		return nil, fmt.Errorf("%w: nested deeper than %d levels", errUnsupported, maxNesting)
	}
	if a.IsNull(i) {
		return append(out, "null"...), nil
	}
	switch v := a.(type) {
	case *array.Null:
		return append(out, "null"...), nil
	case *array.Boolean:
		return strconv.AppendBool(out, v.Value(i)), nil
	case *array.Int8:
		return strconv.AppendInt(out, int64(v.Value(i)), 10), nil
	case *array.Int16:
		return strconv.AppendInt(out, int64(v.Value(i)), 10), nil
	case *array.Int32:
		return strconv.AppendInt(out, int64(v.Value(i)), 10), nil
	case *array.Int64:
		return strconv.AppendInt(out, v.Value(i), 10), nil
	case *array.Uint8:
		return strconv.AppendUint(out, uint64(v.Value(i)), 10), nil
	case *array.Uint16:
		return strconv.AppendUint(out, uint64(v.Value(i)), 10), nil
	case *array.Uint32:
		return strconv.AppendUint(out, uint64(v.Value(i)), 10), nil
	case *array.Uint64:
		return strconv.AppendUint(out, v.Value(i), 10), nil
	case *array.Float16:
		return appendFloat(out, float64(v.Value(i).Float32()), 32), nil
	case *array.Float32:
		return appendFloat(out, float64(v.Value(i)), 32), nil
	case *array.Float64:
		return appendFloat(out, v.Value(i), 64), nil
	case *array.Decimal32:
		return appendJSONString(out, decimalString(big.NewInt(int64(v.Value(i))), v.DataType().(arrow.DecimalType).GetScale())), nil
	case *array.Decimal64:
		return appendJSONString(out, decimalString(big.NewInt(int64(v.Value(i))), v.DataType().(arrow.DecimalType).GetScale())), nil
	case *array.Decimal128:
		return appendJSONString(out, decimalString(v.Value(i).BigInt(), v.DataType().(arrow.DecimalType).GetScale())), nil
	case *array.Decimal256:
		return appendJSONString(out, decimalString(v.Value(i).BigInt(), v.DataType().(arrow.DecimalType).GetScale())), nil
	case *array.String:
		return appendText(out, v.Value(i))
	case *array.LargeString:
		return appendText(out, v.Value(i))
	case *array.StringView:
		return appendText(out, v.Value(i))
	case *array.Binary:
		return appendJSONString(out, base64.StdEncoding.EncodeToString(v.Value(i))), nil
	case *array.LargeBinary:
		return appendJSONString(out, base64.StdEncoding.EncodeToString(v.Value(i))), nil
	case *array.BinaryView:
		return appendJSONString(out, base64.StdEncoding.EncodeToString(v.Value(i))), nil
	case *array.FixedSizeBinary:
		return appendJSONString(out, base64.StdEncoding.EncodeToString(v.Value(i))), nil
	case *array.Date32:
		return appendDate(out, int64(v.Value(i))*86400)
	case *array.Date64:
		ms := int64(v.Value(i))
		if ms%86400000 != 0 {
			return nil, fmt.Errorf("%w: a date64 value that is not a whole day", errUnsupported)
		}
		return appendDate(out, ms/1000)
	case *array.Time32:
		return appendTimeOfDay(out, int64(v.Value(i)), v.DataType().(*arrow.Time32Type).Unit)
	case *array.Time64:
		return appendTimeOfDay(out, int64(v.Value(i)), v.DataType().(*arrow.Time64Type).Unit)
	case *array.Timestamp:
		t := v.DataType().(*arrow.TimestampType)
		return appendTimestamp(out, int64(v.Value(i)), t.Unit, t.TimeZone != "")
	case *array.Dictionary:
		return encodeValue(out, v.Dictionary(), v.GetValueIndex(i), depth+1)
	case *array.Struct:
		st := v.DataType().(*arrow.StructType)
		seen := make(map[string]bool, st.NumFields())
		out = append(out, '{')
		for j := 0; j < st.NumFields(); j++ {
			name := st.Field(j).Name
			if seen[name] {
				return nil, fmt.Errorf("%w: a struct has two fields with the same name", errUnsupported)
			}
			if !utf8.ValidString(name) {
				return nil, fmt.Errorf("%w: a field name is not valid UTF-8", errUnsupported)
			}
			seen[name] = true
			if j > 0 {
				out = append(out, ',')
			}
			out = appendJSONString(out, name)
			out = append(out, ':')
			var err error
			if out, err = encodeValue(out, v.Field(j), i, depth+1); err != nil {
				return nil, err
			}
		}
		return append(out, '}'), nil
	case *array.Map:
		// An array of {"key":k,"value":v} in file order: a Parquet map can
		// hold keys a JSON object cannot (non-strings, duplicates).
		start, end := v.ValueOffsets(i)
		keys, items := v.Keys(), v.Items()
		out = append(out, '[')
		for j := start; j < end; j++ {
			if j > start {
				out = append(out, ',')
			}
			out = append(out, `{"key":`...)
			var err error
			if out, err = encodeValue(out, keys, int(j), depth+1); err != nil {
				return nil, err
			}
			out = append(out, `,"value":`...)
			if out, err = encodeValue(out, items, int(j), depth+1); err != nil {
				return nil, err
			}
			out = append(out, '}')
		}
		return append(out, ']'), nil
	case array.ListLike:
		start, end := v.ValueOffsets(i)
		values := v.ListValues()
		out = append(out, '[')
		for j := start; j < end; j++ {
			if j > start {
				out = append(out, ',')
			}
			var err error
			if out, err = encodeValue(out, values, int(j), depth+1); err != nil {
				return nil, err
			}
		}
		return append(out, ']'), nil
	case array.ExtensionArray:
		switch v.ExtensionType().ExtensionName() {
		case "arrow.uuid":
			b, ok := v.Storage().(*array.FixedSizeBinary)
			if !ok || len(b.Value(i)) != 16 {
				return nil, fmt.Errorf("%w: a UUID that is not 16 bytes", errUnsupported)
			}
			u := b.Value(i)
			return appendJSONString(out, fmt.Sprintf("%x-%x-%x-%x-%x", u[0:4], u[4:6], u[6:8], u[8:10], u[10:16])), nil
		case "arrow.json":
			return encodeValue(out, v.Storage(), i, depth+1)
		}
		return nil, fmt.Errorf("%w: extension type %s", errUnsupported, v.ExtensionType().ExtensionName())
	}
	return nil, fmt.Errorf("%w: type %s", errUnsupported, a.DataType())
}

func appendText(out []byte, s string) ([]byte, error) {
	if !utf8.ValidString(s) {
		// Invariant 6: never replace bytes of a text column.
		return nil, fmt.Errorf("%w: a text value that is not valid UTF-8", errUnsupported)
	}
	return appendJSONString(out, s), nil
}

func checkYear(t time.Time) error {
	if y := t.Year(); y < 0 || y > 9999 {
		return fmt.Errorf("%w: a date or time outside the years 0000 to 9999", errUnsupported)
	}
	return nil
}

func appendDate(out []byte, sec int64) ([]byte, error) {
	if sec < minUnixSec || sec > maxUnixSec {
		return nil, fmt.Errorf("%w: a date outside the years 0000 to 9999", errUnsupported)
	}
	t := time.Unix(sec, 0).UTC()
	if err := checkYear(t); err != nil {
		return nil, err
	}
	return appendJSONString(out, t.Format("2006-01-02")), nil
}

// The seconds of 0000-01-01T00:00:00Z and 9999-12-31T23:59:59Z.
const (
	minUnixSec = -62167219200
	maxUnixSec = 253402300799
)

var unitDigits = map[arrow.TimeUnit]int{arrow.Second: 0, arrow.Millisecond: 3, arrow.Microsecond: 6, arrow.Nanosecond: 9}

func split(v int64, unit arrow.TimeUnit) (sec, nanos int64) {
	per := int64(unit.Multiplier()) // nanoseconds per unit
	perSec := int64(time.Second) / per
	sec, rem := v/perSec, v%perSec
	if rem < 0 {
		sec--
		rem += perSec
	}
	return sec, rem * per
}

func fraction(nanos int64, digits int) string {
	if digits == 0 {
		return ""
	}
	s := fmt.Sprintf("%09d", nanos)
	return "." + s[:digits]
}

func appendTimestamp(out []byte, v int64, unit arrow.TimeUnit, utc bool) ([]byte, error) {
	sec, nanos := split(v, unit)
	if sec < minUnixSec || sec > maxUnixSec {
		return nil, fmt.Errorf("%w: a timestamp outside the years 0000 to 9999", errUnsupported)
	}
	t := time.Unix(sec, 0).UTC()
	s := t.Format("2006-01-02T15:04:05") + fraction(nanos, unitDigits[unit])
	if utc {
		s += "Z"
	}
	return appendJSONString(out, s), nil
}

func appendTimeOfDay(out []byte, v int64, unit arrow.TimeUnit) ([]byte, error) {
	sec, nanos := split(v, unit)
	if v < 0 || sec >= 86400 {
		return nil, fmt.Errorf("%w: a time of day outside 00:00 to 24:00", errUnsupported)
	}
	s := fmt.Sprintf("%02d:%02d:%02d", sec/3600, sec/60%60, sec%60) + fraction(nanos, unitDigits[unit])
	return appendJSONString(out, s), nil
}

func decimalString(n *big.Int, scale int32) string {
	if scale <= 0 {
		s := n.String()
		if scale < 0 && n.Sign() != 0 {
			s += string(bytes.Repeat([]byte{'0'}, int(-scale)))
		}
		return s
	}
	neg := n.Sign() < 0
	digits := new(big.Int).Abs(n).String()
	for len(digits) <= int(scale) {
		digits = "0" + digits
	}
	cut := len(digits) - int(scale)
	s := digits[:cut] + "." + digits[cut:]
	if neg {
		s = "-" + s
	}
	return s
}

func appendFloat(out []byte, f float64, bits int) []byte {
	switch {
	case math.IsNaN(f):
		return append(out, `"NaN"`...)
	case math.IsInf(f, 1):
		return append(out, `"Infinity"`...)
	case math.IsInf(f, -1):
		return append(out, `"-Infinity"`...)
	}
	return strconv.AppendFloat(out, f, 'g', -1, bits)
}

func appendJSONString(out []byte, s string) []byte {
	b, _ := json.Marshal(s) // a Go string always marshals
	return append(out, b...)
}

// errText is a library error's text, cut short; it names what failed, not
// record data.
func errText(err error) string {
	s := err.Error()
	if len(s) > 300 {
		s = s[:300] + "..."
	}
	return s
}

func panicText(p any) string {
	if err, ok := p.(error); ok {
		return errText(err)
	}
	return errText(fmt.Errorf("%v", p))
}
