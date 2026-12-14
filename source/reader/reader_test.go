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
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"math/big"
	"strings"
	"testing"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/matryer/is"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/writer"
)

func cfg(format, compression string) Config {
	return Config{Format: format, Compression: compression, MaxRecordBytes: 1 << 20}
}

// all decodes body to its end.
func all(t *testing.T, c Config, body []byte) ([]string, error) {
	t.Helper()
	d := Open(c, body)
	var out []string
	for {
		rec, err := d.Next()
		if errors.Is(err, io.EOF) {
			// EOF is sticky
			if _, err2 := d.Next(); !errors.Is(err2, io.EOF) {
				t.Fatalf("Next after EOF: %v", err2)
			}
			return out, nil
		}
		if err != nil {
			// errors are sticky
			if _, err2 := d.Next(); err2 == nil || err2.Error() != err.Error() {
				t.Fatalf("Next after error %v: %v", err, err2)
			}
			return out, err
		}
		out = append(out, string(rec))
	}
}

func gz(t testing.TB, b []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	if _, err := w.Write(b); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func readerErr(t *testing.T, err error) *Error {
	t.Helper()
	var re *Error
	if !errors.As(err, &re) {
		t.Fatalf("want a *reader.Error, got %T: %v", err, err)
	}
	return re
}

func TestConfig_Validate(t *testing.T) {
	for _, tc := range []struct {
		c  Config
		ok bool
	}{
		{cfg(FormatObject, CompressionNone), true},
		{cfg(FormatObject, CompressionGzip), true},
		{cfg(FormatJSONL, CompressionGzip), true},
		{cfg(FormatCloudTrail, CompressionGzip), true},
		{cfg(FormatParquet, CompressionNone), true},
		{cfg(FormatParquet, CompressionGzip), false},
		{cfg("csv", CompressionNone), false},
		{cfg(FormatJSONL, "zstd"), false},
		{Config{Format: FormatJSONL, Compression: CompressionNone}, false},
	} {
		is.New(t).Equal(tc.c.Validate() == nil, tc.ok)
	}
	is := is.New(t)
	is.True(cfg(FormatObject, CompressionNone).PassThrough())
	is.True(!cfg(FormatObject, CompressionGzip).PassThrough())
	is.True(!cfg(FormatJSONL, CompressionNone).PassThrough())
}

func TestJSONL(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   string
		want []string
	}{
		{"lines", "{\"a\":1}\n[2]\n\"s\"\n", []string{`{"a":1}`, `[2]`, `"s"`}},
		{"no final newline", "{\"a\":1}\n3", []string{`{"a":1}`, `3`}},
		{"CRLF", "{\"a\":1}\r\n{\"b\":2}\r\n", []string{`{"a":1}`, `{"b":2}`}},
		{"blank lines are not records", "\n{\"a\":1}\n \t\n\n{\"b\":2}\n\n", []string{`{"a":1}`, `{"b":2}`}},
		{"bytes are kept", "{ \"a\" : 1 }\n", []string{`{ "a" : 1 }`}},
		{"empty object", "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			got, err := all(t, cfg(FormatJSONL, CompressionNone), []byte(tc.in))
			is.NoErr(err)
			is.Equal(got, tc.want)
			n, err := Count(cfg(FormatJSONL, CompressionNone), []byte(tc.in))
			is.NoErr(err)
			is.Equal(n, len(tc.want))

			// the same through gzip
			got, err = all(t, cfg(FormatJSONL, CompressionGzip), gz(t, []byte(tc.in)))
			is.NoErr(err)
			is.Equal(got, tc.want)
		})
	}
}

func TestJSONL_Failures(t *testing.T) {
	t.Run("a bad line fails with its index and offset", func(t *testing.T) {
		is := is.New(t)
		in := "{\"a\":1}\n{\"b\":2}\n{\"c\":\n{\"d\":4}\n"
		got, err := all(t, cfg(FormatJSONL, CompressionNone), []byte(in))
		is.Equal(len(got), 2)
		re := readerErr(t, err)
		is.True(errors.Is(err, ErrJSONLFailed))
		is.Equal(re.Index, 2)
		is.Equal(re.Offset, int64(16))
		is.Equal(re.CompressedOffset, int64(-1))
		_, err = Count(cfg(FormatJSONL, CompressionNone), []byte(in))
		is.True(errors.Is(err, ErrJSONLFailed))
	})
	t.Run("a truncated last line fails", func(t *testing.T) {
		is := is.New(t)
		_, err := all(t, cfg(FormatJSONL, CompressionNone), []byte("{\"a\":1}\n{\"b\":"))
		is.True(errors.Is(err, ErrJSONLFailed))
	})
	t.Run("a line over the limit fails", func(t *testing.T) {
		is := is.New(t)
		c := cfg(FormatJSONL, CompressionNone)
		c.MaxRecordBytes = 10
		got, err := all(t, c, []byte("[1]\n\""+strings.Repeat("x", 200000)+"\"\n"))
		is.Equal(got, []string{"[1]"})
		re := readerErr(t, err)
		is.Equal(re.Index, 1)
		is.Equal(re.Offset, int64(4))
		is.True(strings.Contains(re.Reason, "maxRecordBytes"))
	})
	t.Run("a last line over the limit fails", func(t *testing.T) {
		is := is.New(t)
		c := cfg(FormatJSONL, CompressionNone)
		c.MaxRecordBytes = 4
		got, err := all(t, c, []byte("[1]\n12345"))
		is.Equal(got, []string{"[1]"})
		is.True(errors.Is(err, ErrJSONLFailed))
	})
	t.Run("the error does not quote the data", func(t *testing.T) {
		is := is.New(t)
		_, err := all(t, cfg(FormatJSONL, CompressionNone), []byte("SECRET-VALUE\n"))
		is.True(err != nil)
		is.True(!strings.Contains(err.Error(), "SECRET"))
	})
}

func TestGzip_Failures(t *testing.T) {
	plain := map[string]string{
		FormatJSONL:      "{\"a\":1}\n{\"b\":2}\n{\"c\":3}\n",
		FormatCloudTrail: trail,
		FormatObject:     "anything at all, long enough to be cut",
	}
	for _, f := range []string{FormatJSONL, FormatCloudTrail, FormatObject} {
		good := gz(t, []byte(plain[f]))
		for _, tc := range []struct {
			name string
			body []byte
		}{
			{"not gzip", []byte(plain[f])},
			{"empty", nil},
			{"truncated", good[:len(good)-6]},
			{"corrupt checksum", append(append([]byte(nil), good[:len(good)-8]...), 0, 0, 0, 0, good[len(good)-4], good[len(good)-3], good[len(good)-2], good[len(good)-1])},
			{"trailing garbage", append(append([]byte(nil), good...), "garbage"...)},
		} {
			t.Run(f+"/"+tc.name, func(t *testing.T) {
				is := is.New(t)
				_, err := all(t, cfg(f, CompressionGzip), tc.body)
				re := readerErr(t, err)
				is.True(errors.Is(err, ErrGzipFailed)) // not the format's code
				is.True(re.CompressedOffset >= 0)
			})
		}
	}
	t.Run("concatenated members are one stream", func(t *testing.T) {
		is := is.New(t)
		body := append(gz(t, []byte("{\"a\":1}\n")), gz(t, []byte("{\"b\":2}\n"))...)
		got, err := all(t, cfg(FormatJSONL, CompressionGzip), body)
		is.NoErr(err)
		is.Equal(got, []string{`{"a":1}`, `{"b":2}`})
	})
}

func TestObjectGzip(t *testing.T) {
	is := is.New(t)
	in := []byte("any bytes \x00\xff at all")
	got, err := all(t, cfg(FormatObject, CompressionGzip), gz(t, in))
	is.NoErr(err)
	is.Equal(got, []string{string(in)})

	c := cfg(FormatObject, CompressionGzip)
	c.MaxRecordBytes = 5
	_, err = all(t, c, gz(t, in))
	is.True(errors.Is(err, ErrObjectFailed))
}

const trail = `{"Records":[
 {"eventVersion":"1.08","eventName":"ConsoleLogin","n":[1,2]},
 {"eventVersion":"1.08","eventName":"AssumeRole","requestParameters":{"roleArn":"arn"}}
]}
`

func TestCloudTrail(t *testing.T) {
	want := []string{
		`{"eventVersion":"1.08","eventName":"ConsoleLogin","n":[1,2]}`,
		`{"eventVersion":"1.08","eventName":"AssumeRole","requestParameters":{"roleArn":"arn"}}`,
	}
	is := is.New(t)
	got, err := all(t, cfg(FormatCloudTrail, CompressionNone), []byte(trail))
	is.NoErr(err)
	is.Equal(got, want)
	got, err = all(t, cfg(FormatCloudTrail, CompressionGzip), gz(t, []byte(trail)))
	is.NoErr(err)
	is.Equal(got, want)

	got, err = all(t, cfg(FormatCloudTrail, CompressionNone), []byte(`{"Records":[]}`))
	is.NoErr(err)
	is.Equal(len(got), 0)
}

func TestCloudTrail_Failures(t *testing.T) {
	for _, tc := range []struct {
		name  string
		in    string
		index int
	}{
		{"not an object", `[1,2]`, 0},
		{"no Records", `{}`, 0},
		{"null Records", `{"Records":null}`, 0},
		{"another member first", `{"Other":1,"Records":[]}`, 0},
		{"another member after", `{"Records":[{"a":1}],"Other":1}`, 1},
		{"Records not an array", `{"Records":{"a":1}}`, 0},
		{"element not an object", `{"Records":[{"a":1},2]}`, 1},
		{"truncated", `{"Records":[{"a":1},{"b":`, 1},
		{"not JSON", `{"Records":[{"a":1},{b}]}`, 1},
		{"data after", `{"Records":[]} {}`, 0},
		{"digest file", `{"awsAccountId":"1","digestStartTime":"x"}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			_, err := all(t, cfg(FormatCloudTrail, CompressionNone), []byte(tc.in))
			re := readerErr(t, err)
			is.True(errors.Is(err, ErrCloudTrailFailed))
			is.Equal(re.Index, tc.index)
			is.True(re.Offset >= 0)
		})
	}
	t.Run("an element over the limit fails without buffering it", func(t *testing.T) {
		is := is.New(t)
		c := cfg(FormatCloudTrail, CompressionGzip)
		c.MaxRecordBytes = 1 << 10
		in := `{"Records":[{"a":1},{"big":"` + strings.Repeat("x", 8<<20) + `"}]}`
		got, err := all(t, c, gz(t, []byte(in)))
		is.Equal(got, []string{`{"a":1}`})
		re := readerErr(t, err)
		is.True(errors.Is(err, ErrCloudTrailFailed))
		is.Equal(re.Index, 1)
		is.True(strings.Contains(re.Reason, "maxRecordBytes"))
	})
}

type pqRow struct {
	Name  string           `parquet:"name=name, type=BYTE_ARRAY, convertedtype=UTF8"`
	Age   int32            `parquet:"name=age, type=INT32"`
	Big   int64            `parquet:"name=big, type=INT64, convertedtype=UINT_64"`
	Score float64          `parquet:"name=score, type=DOUBLE"`
	Opt   *string          `parquet:"name=opt, type=BYTE_ARRAY, convertedtype=UTF8, repetitiontype=OPTIONAL"`
	Bin   string           `parquet:"name=bin, type=BYTE_ARRAY"`
	Dec   int32            `parquet:"name=dec, type=INT32, convertedtype=DECIMAL, scale=2, precision=9"`
	Tags  []string         `parquet:"name=tags, type=LIST, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
	Attrs map[string]int32 `parquet:"name=attrs, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=INT32"`
	Flag  bool             `parquet:"name=flag, type=BOOLEAN"`
}

func parquetFile(t testing.TB, rows []pqRow) []byte {
	t.Helper()
	var buf bytes.Buffer
	pw, err := writer.NewParquetWriterFromWriter(&buf, new(pqRow), 1)
	if err != nil {
		t.Fatal(err)
	}
	pw.RowGroupSize = 1 << 10 // several row groups for larger inputs
	pw.CompressionType = parquet.CompressionCodec_SNAPPY
	for i := range rows {
		if err := pw.Write(rows[i]); err != nil {
			t.Fatal(err)
		}
	}
	if err := pw.WriteStop(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestParquet(t *testing.T) {
	is := is.New(t)
	s := "here"
	rows := []pqRow{
		{Name: "a", Age: -1, Big: -1, Score: 1.5, Opt: &s, Bin: "\x00\x01\xff", Dec: -123, Tags: []string{"x", "y"}, Attrs: map[string]int32{"k": 1, "b": 2}, Flag: true},
		{Name: "b", Score: math.NaN(), Dec: 5},
		{Name: "c", Score: math.Inf(-1)},
	}
	got, err := all(t, cfg(FormatParquet, CompressionNone), parquetFile(t, rows))
	is.NoErr(err)
	is.Equal(got, []string{
		`{"name":"a","age":-1,"big":18446744073709551615,"score":1.5,"opt":"here","bin":"AAH/","dec":"-1.23","tags":["x","y"],"attrs":{"b":2,"k":1},"flag":true}`,
		`{"name":"b","age":0,"big":0,"score":"NaN","opt":null,"bin":"","dec":"0.05","tags":[],"attrs":{},"flag":false}`,
		`{"name":"c","age":0,"big":0,"score":"-Infinity","opt":null,"bin":"","dec":"0.00","tags":[],"attrs":{},"flag":false}`,
	})
}

func TestParquet_ManyRowsAcrossGroups(t *testing.T) {
	is := is.New(t)
	rows := make([]pqRow, 1000)
	for i := range rows {
		rows[i] = pqRow{Name: strings.Repeat("n", i%7), Age: int32(i)}
	}
	n, err := Count(cfg(FormatParquet, CompressionNone), parquetFile(t, rows))
	is.NoErr(err)
	is.Equal(n, 1000)
}

func TestParquet_Failures(t *testing.T) {
	file := parquetFile(t, []pqRow{{Name: "a"}, {Name: "b"}})
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"not parquet", []byte("this is not a parquet file at all")},
		{"empty", nil},
		{"truncated footer", file[:len(file)-3]},
		{"truncated data", append([]byte("PAR1"), file[len(file)/2:]...)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			_, err := all(t, cfg(FormatParquet, CompressionNone), tc.body)
			is.True(errors.Is(err, ErrParquetFailed))
			_ = readerErr(t, err)
		})
	}
	t.Run("invalid UTF-8 in a text column fails", func(t *testing.T) {
		is := is.New(t)
		_, err := all(t, cfg(FormatParquet, CompressionNone), parquetFile(t, []pqRow{{Name: "ok"}, {Name: "bad\xff"}}))
		re := readerErr(t, err)
		is.True(errors.Is(err, ErrParquetFailed))
		is.Equal(re.Index, 1)
	})
}

func TestDecimalString(t *testing.T) {
	is := is.New(t)
	for _, tc := range []struct {
		v     string
		scale int32
		want  string
	}{
		{"0", 0, "0"}, {"5", 2, "0.05"}, {"-5", 2, "-0.05"}, {"12345", 2, "123.45"}, {"-12345", 3, "-12.345"}, {"100", 0, "100"},
	} {
		n, _ := new(big.Int).SetString(tc.v, 10)
		is.Equal(decimalString(n, tc.scale), tc.want)
	}
}

// rewriteFooter re-encodes a Parquet file's footer after edit changed it.
func rewriteFooter(t *testing.T, file []byte, edit func(md *parquet.FileMetaData)) []byte {
	t.Helper()
	n := len(file)
	footerLen := int(binary.LittleEndian.Uint32(file[n-8 : n-4]))
	footerAt := n - 8 - footerLen
	md := parquet.NewFileMetaData()
	if _, err := readThrift(file[footerAt:n-8], md.Read); err != nil {
		t.Fatal(err)
	}
	edit(md)
	buf := thrift.NewTMemoryBuffer()
	if err := md.Write(context.Background(), thrift.NewTCompactProtocolConf(buf, &thrift.TConfiguration{})); err != nil {
		t.Fatal(err)
	}
	out := append([]byte(nil), file[:footerAt]...)
	out = append(out, buf.Bytes()...)
	out = binary.LittleEndian.AppendUint32(out, uint32(buf.Len()))
	return append(out, parquetMagic...)
}

// A column chunk whose pages hold fewer values than its metadata says is
// what the Parquet library pads with nulls. The reader must fail the object
// instead (invariant 6).
func TestParquet_ShortColumnChunkFails(t *testing.T) {
	is := is.New(t)
	file := parquetFile(t, []pqRow{{Name: "a", Age: 1}, {Name: "b", Age: 2}})
	got, err := all(t, cfg(FormatParquet, CompressionNone), file)
	is.NoErr(err)
	is.Equal(len(got), 2)

	short := rewriteFooter(t, file, func(md *parquet.FileMetaData) {
		md.NumRows++
		md.RowGroups[0].NumRows++
		for _, cc := range md.RowGroups[0].Columns {
			cc.MetaData.NumValues++
		}
	})
	got, err = all(t, cfg(FormatParquet, CompressionNone), short)
	is.True(errors.Is(err, ErrParquetFailed))
	is.Equal(len(got), 0) // nothing, not two records and a null-padded third
}

// Sizes in the footer are checked before the library allocates by them.
func TestParquet_HugeDeclaredSizesFail(t *testing.T) {
	is := is.New(t)
	file := parquetFile(t, []pqRow{{Name: "a"}})
	for _, edit := range []func(md *parquet.FileMetaData){
		func(md *parquet.FileMetaData) { md.RowGroups[0].Columns[0].MetaData.TotalCompressedSize = 1 << 40 },
		func(md *parquet.FileMetaData) { md.RowGroups[0].Columns[0].MetaData.DataPageOffset = 1 << 40 },
		func(md *parquet.FileMetaData) { md.RowGroups[0].Columns[0].MetaData.NumValues = -1 },
		func(md *parquet.FileMetaData) { md.Schema[0].NumChildren = thrift.Int32Ptr(1000) },
		func(md *parquet.FileMetaData) {
			md.RowGroups[0].Columns[0].MetaData.Codec = parquet.CompressionCodec_BROTLI
		},
	} {
		_, err := all(t, cfg(FormatParquet, CompressionNone), rewriteFooter(t, file, edit))
		is.True(errors.Is(err, ErrParquetFailed))
	}
}
