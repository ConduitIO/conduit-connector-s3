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
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/matryer/is"
)

func cfg(format, compression string) Config {
	return Config{Format: format, Compression: compression, MaxRecordBytes: 1 << 20, MaxRowGroupBytes: 1 << 26}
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
		{Config{Format: FormatParquet, Compression: CompressionNone, MaxRecordBytes: 1}, false},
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
