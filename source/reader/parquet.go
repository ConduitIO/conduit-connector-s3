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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"reflect"
	"sort"
	"strconv"
	"unicode/utf8"

	"github.com/xitongsys/parquet-go-source/buffer"
	"github.com/xitongsys/parquet-go/layout"
	"github.com/xitongsys/parquet-go/marshal"
	"github.com/xitongsys/parquet-go/parquet"
	preader "github.com/xitongsys/parquet-go/reader"
	"github.com/xitongsys/parquet-go/schema"
)

const (
	// parquetBatch is how many rows are read from the file at a time.
	parquetBatch = 128
	// maxSchemaDepth bounds the nesting the decoder recurses through, so a
	// crafted schema cannot overflow the stack (which no recover catches).
	maxSchemaDepth = 64
)

// parquetDecoder returns one JSON object per row, with the columns in schema
// order and named as in the file.
//
// Values are encoded without loss, and every rule is fixed by the column's
// type, so a column always encodes the same way:
//
//   - BOOLEAN, INT32, INT64, FLOAT, DOUBLE: JSON booleans and numbers
//     (UINT_* columns as unsigned); NaN and the infinities as the strings
//     "NaN", "Infinity" and "-Infinity", which JSON numbers cannot hold;
//   - DECIMAL (any physical type): a string holding the exact decimal value;
//   - UTF8, ENUM and JSON strings: JSON strings; a value that is not valid
//     UTF-8 fails the object instead of being replaced;
//   - other BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY values, and INT96: base64
//     (standard, padded) strings;
//   - dates, times and timestamps: their stored integer;
//   - optional values that are absent: null; lists: arrays; maps: objects
//     whose keys are the key values as strings, sorted.
//
// The Parquet library can panic on a malformed file; a panic fails the object
// with s3.reader.parquet_failed like any other decoding error.
type parquetDecoder struct {
	body  []byte
	limit int64

	pr       *preader.ParquetReader
	sh       *schema.SchemaHandler
	children [][]int32
	root     int32
	objType  reflect.Type
	rows     int64
	read     int64
	batch    []any
	index    int
	err      error
}

func newParquet(body []byte, limit int64) *parquetDecoder {
	return &parquetDecoder{body: body, limit: limit}
}

func (d *parquetDecoder) Next() (rec []byte, err error) {
	if d.err != nil {
		return nil, d.err
	}
	defer func() {
		if p := recover(); p != nil {
			rec = nil
			d.err = formatFailure(ErrParquetFailed, d.index, d.offsetOf(int64(d.index)), fmt.Sprintf("the Parquet library failed on the file (%s)", panicKind(p)))
			err = d.err
		}
	}()
	if d.pr == nil {
		if err := d.open(); err != nil {
			d.err = err
			return nil, err
		}
	}
	if len(d.batch) == 0 {
		if d.read >= d.rows {
			d.pr.ReadStop()
			d.err = io.EOF
			return nil, io.EOF
		}
		n := min(int64(parquetBatch), d.rows-d.read)
		rows, err := d.readRows(n)
		if err != nil {
			d.err = formatFailure(ErrParquetFailed, d.index, d.offsetOf(d.read), err.Error())
			return nil, d.err
		}
		d.read += n
		d.batch = rows
	}
	row := d.batch[0]
	d.batch = d.batch[1:]
	var out []byte
	out, err = d.encode(out, reflect.ValueOf(row), d.root)
	if err != nil {
		d.err = formatFailure(ErrParquetFailed, d.index, d.offsetOf(int64(d.index)), err.Error())
		return nil, d.err
	}
	if int64(len(out)) > d.limit {
		d.err = tooLarge(ErrParquetFailed, d.index, d.offsetOf(int64(d.index)), d.limit)
		return nil, d.err
	}
	d.index++
	return out, nil
}

func (d *parquetDecoder) open() error {
	// Invariant 6: the library fills a short column chunk with nulls and
	// allocates whatever sizes the file declares, so the file's structure is
	// checked before the library sees it.
	// guard: parquet-structure-checked tests=TestParquet_HugeDeclaredSizesFail
	if err := checkParquet(d.body, d.limit); err != nil {
		return err
	}
	footerAt := int64(len(d.body)) - 8
	pr, err := preader.NewParquetReader(buffer.NewBufferFileFromBytes(d.body), nil, 1)
	if err != nil {
		return formatFailure(ErrParquetFailed, 0, footerAt, "not a Parquet file, or its footer does not parse: "+errKind(err))
	}
	d.pr = pr
	d.sh = pr.SchemaHandler
	d.rows = pr.GetNumRows()
	if d.rows < 0 {
		return formatFailure(ErrParquetFailed, 0, footerAt, "the footer has a negative row count")
	}
	n := len(d.sh.SchemaElements)
	if n == 0 {
		return formatFailure(ErrParquetFailed, 0, footerAt, "the file has no schema")
	}
	d.children = make([][]int32, n)
	// The schema is a depth-first list; each element names its child count.
	var pos int32 = 1
	var walk func(idx int32, depth int) error
	walk = func(idx int32, depth int) error {
		if depth > maxSchemaDepth {
			return formatFailure(ErrParquetFailed, 0, footerAt, fmt.Sprintf("the schema is nested deeper than %d levels", maxSchemaDepth))
		}
		if !utf8.ValidString(d.sh.Infos[idx].ExName) {
			// Invariant 6: a column name is never replaced either.
			return formatFailure(ErrParquetFailed, 0, footerAt, "a column name is not valid UTF-8")
		}
		for i := int32(0); i < d.sh.SchemaElements[idx].GetNumChildren(); i++ {
			if int(pos) >= n {
				return formatFailure(ErrParquetFailed, 0, footerAt, "the schema lists more children than elements")
			}
			c := pos
			d.children[idx] = append(d.children[idx], c)
			pos++
			if err := walk(c, depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if err := walk(0, 0); err != nil {
		return err
	}
	d.root = 0
	return nil
}

// readRows reads the next n rows. It does what the library's
// ReadByNumber does, but in this goroutine (the library reads each column in
// a goroutine of its own, where a panic on a corrupt page would crash the
// process instead of reaching the recover in Next), and it fails when a
// column returns fewer rows than asked for (the library ignores that).
func (d *parquetDecoder) readRows(n int64) ([]any, error) {
	if d.objType == nil {
		t, err := d.sh.GetType(d.sh.GetRootInName())
		if err != nil {
			return nil, fmt.Errorf("could not build a type for the schema: %s", errKind(err))
		}
		d.objType = t
	}
	tables := make(map[string]*layout.Table, len(d.pr.ColumnBuffers))
	for path, cb := range d.pr.ColumnBuffers {
		t, got := cb.ReadRows(n)
		if got != n || t == nil {
			return nil, fmt.Errorf("a column holds fewer rows than the footer says (%d of %d)", got, n)
		}
		merged := layout.NewTableFromTable(t)
		merged.Merge(t)
		tables[path] = merged
	}
	dst := reflect.New(reflect.SliceOf(d.objType))
	if err := marshal.Unmarshal(&tables, 0, int(n), dst.Interface(), d.sh, ""); err != nil {
		return nil, fmt.Errorf("could not assemble rows: %s", errKind(err))
	}
	v := dst.Elem()
	if int64(v.Len()) != n {
		return nil, fmt.Errorf("assembled %d of %d rows", v.Len(), n)
	}
	out := make([]any, v.Len())
	for i := range out {
		out[i] = v.Index(i).Interface()
	}
	return out, nil
}

// offsetOf returns the file offset of the first column chunk of the row
// group that holds row, or -1 when the footer does not say.
func (d *parquetDecoder) offsetOf(row int64) int64 {
	if d.pr == nil || d.pr.Footer == nil {
		return -1
	}
	var seen int64
	for _, rg := range d.pr.Footer.RowGroups {
		if rg == nil {
			return -1
		}
		seen += rg.NumRows
		if row < seen {
			if len(rg.Columns) == 0 || rg.Columns[0] == nil || rg.Columns[0].MetaData == nil {
				return -1
			}
			return rg.Columns[0].MetaData.DataPageOffset
		}
	}
	return -1
}

// encode appends the JSON of v, the Go value of schema element idx.
//
//nolint:gocyclo // one switch over the shapes the library gives a column; split up it reads worse
func (d *parquetDecoder) encode(out []byte, v reflect.Value, idx int32) ([]byte, error) {
	if v.Kind() == reflect.Interface {
		v = v.Elem()
	}
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return append(out, "null"...), nil
		}
		v = v.Elem()
	}
	el := d.sh.SchemaElements[idx]
	kids := d.children[idx]
	if len(kids) == 0 {
		if v.Kind() == reflect.Slice { // a repeated primitive
			out = append(out, '[')
			for i := 0; i < v.Len(); i++ {
				if i > 0 {
					out = append(out, ',')
				}
				var err error
				if out, err = encodePrimitive(out, v.Index(i), el); err != nil {
					return nil, err
				}
			}
			return append(out, ']'), nil
		}
		return encodePrimitive(out, v, el)
	}
	switch v.Kind() {
	case reflect.Slice:
		// A LIST collapsed by the library to a slice of its element, or a
		// repeated group: a slice of structs of idx's children.
		elem := idx
		if isList(d, idx) {
			elem = d.children[d.children[idx][0]][0]
		}
		out = append(out, '[')
		for i := 0; i < v.Len(); i++ {
			if i > 0 {
				out = append(out, ',')
			}
			var err error
			if elem == idx {
				out, err = d.encodeStruct(out, v.Index(i), idx)
			} else {
				out, err = d.encode(out, v.Index(i), elem)
			}
			if err != nil {
				return nil, err
			}
		}
		return append(out, ']'), nil
	case reflect.Map:
		kv := d.children[idx][0]
		kIdx, vIdx := d.children[kv][0], d.children[kv][1]
		type entry struct {
			key string
			val reflect.Value
		}
		entries := make([]entry, 0, v.Len())
		iter := v.MapRange()
		for iter.Next() {
			kb, err := encodePrimitive(nil, iter.Key(), d.sh.SchemaElements[kIdx])
			if err != nil {
				return nil, err
			}
			ks := string(kb)
			if len(kb) > 0 && kb[0] == '"' {
				if err := json.Unmarshal(kb, &ks); err != nil {
					return nil, fmt.Errorf("a map key does not encode")
				}
			}
			entries = append(entries, entry{key: ks, val: iter.Value()})
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].key < entries[j].key })
		out = append(out, '{')
		for i, e := range entries {
			if i > 0 {
				out = append(out, ',')
			}
			out = appendJSONString(out, e.key)
			out = append(out, ':')
			var err error
			if out, err = d.encode(out, e.val, vIdx); err != nil {
				return nil, err
			}
		}
		return append(out, '}'), nil
	case reflect.Struct:
		return d.encodeStruct(out, v, idx)
	default:
		return nil, fmt.Errorf("unexpected value of kind %s for a group column", v.Kind())
	}
}

func (d *parquetDecoder) encodeStruct(out []byte, v reflect.Value, idx int32) ([]byte, error) {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return append(out, "null"...), nil
		}
		v = v.Elem()
	}
	kids := d.children[idx]
	if v.Kind() != reflect.Struct || v.NumField() != len(kids) {
		return nil, fmt.Errorf("a group value does not match its schema")
	}
	out = append(out, '{')
	for i, c := range kids {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendJSONString(out, d.sh.Infos[c].ExName)
		out = append(out, ':')
		var err error
		if out, err = d.encode(out, v.Field(i), c); err != nil {
			return nil, err
		}
	}
	return append(out, '}'), nil
}

// isList mirrors the library's rule for collapsing a LIST group to a slice.
func isList(d *parquetDecoder, idx int32) bool {
	el := d.sh.SchemaElements[idx]
	if el.ConvertedType == nil || *el.ConvertedType != parquet.ConvertedType_LIST {
		return false
	}
	kids := d.children[idx]
	return len(kids) == 1 && d.sh.GetInName(int(kids[0])) == "List" &&
		len(d.children[kids[0]]) == 1 && d.sh.GetInName(int(d.children[kids[0]][0])) == "Element"
}

//nolint:gocyclo // one switch over Parquet's physical and logical types, the encoding table in the type doc
func encodePrimitive(out []byte, v reflect.Value, el *parquet.SchemaElement) ([]byte, error) {
	if v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return append(out, "null"...), nil
		}
		v = v.Elem()
	}
	ct := el.ConvertedType
	lt := el.LogicalType
	isDecimal := (ct != nil && *ct == parquet.ConvertedType_DECIMAL) || (lt != nil && lt.DECIMAL != nil)
	scale := el.GetScale()
	if lt != nil && lt.DECIMAL != nil {
		scale = lt.DECIMAL.Scale
	}
	switch v.Kind() {
	case reflect.Bool:
		return strconv.AppendBool(out, v.Bool()), nil
	case reflect.Int32:
		i := v.Int()
		switch {
		case isDecimal:
			return appendJSONString(out, decimalString(big.NewInt(i), scale)), nil
		case isUnsigned(ct, lt):
			return strconv.AppendUint(out, uint64(uint32(int32(i))), 10), nil //nolint:gosec // reinterpreting the stored bits is the point
		}
		return strconv.AppendInt(out, i, 10), nil
	case reflect.Int64:
		i := v.Int()
		switch {
		case isDecimal:
			return appendJSONString(out, decimalString(big.NewInt(i), scale)), nil
		case isUnsigned(ct, lt):
			return strconv.AppendUint(out, uint64(i), 10), nil //nolint:gosec // reinterpreting the stored bits is the point
		}
		return strconv.AppendInt(out, i, 10), nil
	case reflect.Float32:
		return appendFloat(out, v.Float(), 32), nil
	case reflect.Float64:
		return appendFloat(out, v.Float(), 64), nil
	case reflect.String:
		s := v.String()
		if el.Type != nil && *el.Type == parquet.Type_INT96 {
			return appendJSONString(out, base64.StdEncoding.EncodeToString([]byte(s))), nil
		}
		switch {
		case isDecimal:
			n := new(big.Int).SetBytes([]byte(s))
			if len(s) > 0 && s[0]&0x80 != 0 { // two's complement, big endian
				n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(len(s))*8))
			}
			return appendJSONString(out, decimalString(n, scale)), nil
		case isText(ct, lt):
			if !utf8.ValidString(s) {
				// Invariant 6: never replace bytes of a text column.
				return nil, fmt.Errorf("a text column holds a value that is not valid UTF-8")
			}
			return appendJSONString(out, s), nil
		}
		return appendJSONString(out, base64.StdEncoding.EncodeToString([]byte(s))), nil
	default:
		return nil, fmt.Errorf("unexpected value of kind %s for a primitive column", v.Kind())
	}
}

func isUnsigned(ct *parquet.ConvertedType, lt *parquet.LogicalType) bool {
	if ct != nil {
		switch *ct {
		case parquet.ConvertedType_UINT_8, parquet.ConvertedType_UINT_16, parquet.ConvertedType_UINT_32, parquet.ConvertedType_UINT_64:
			return true
		}
	}
	return lt != nil && lt.INTEGER != nil && !lt.INTEGER.IsSigned
}

func isText(ct *parquet.ConvertedType, lt *parquet.LogicalType) bool {
	if ct != nil {
		switch *ct {
		case parquet.ConvertedType_UTF8, parquet.ConvertedType_ENUM, parquet.ConvertedType_JSON:
			return true
		}
	}
	return lt != nil && (lt.STRING != nil || lt.ENUM != nil || lt.JSON != nil)
}

func decimalString(n *big.Int, scale int32) string {
	if scale <= 0 {
		return n.String()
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

// errKind names an error without its text, which can quote file bytes.
func errKind(err error) string { return fmt.Sprintf("%T", err) }

func panicKind(p any) string {
	if err, ok := p.(error); ok {
		return errKind(err)
	}
	return fmt.Sprintf("%T", p)
}
