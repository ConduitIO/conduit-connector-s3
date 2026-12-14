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
	"encoding/json"
	"errors"
	"io"
	"testing"
)

// checkDecoder holds every reader to the package invariants on arbitrary
// input: no panic; the result is an *Error with a known code or io.EOF; a
// record is never over the limit; decoding is deterministic (a second decoder
// returns the same records and the same error); Count agrees with Next.
func checkDecoder(t *testing.T, c Config, body []byte, validJSON bool) {
	t.Helper()
	decode := func() ([][]byte, error) {
		d := Open(c, body)
		var out [][]byte
		for {
			rec, err := d.Next()
			if errors.Is(err, io.EOF) {
				return out, nil
			}
			if err != nil {
				return out, err
			}
			out = append(out, append([]byte(nil), rec...))
		}
	}
	recs, err := decode()
	if err != nil {
		var re *Error
		if !errors.As(err, &re) {
			t.Fatalf("error is not a *reader.Error: %T %v", err, err)
		}
		switch re.Code {
		case ErrObjectFailed, ErrJSONLFailed, ErrCloudTrailFailed, ErrParquetFailed, ErrGzipFailed:
		default:
			t.Fatalf("unknown code %v", re.Code)
		}
		if re.Index != len(recs) {
			t.Fatalf("error names record %d after %d records", re.Index, len(recs))
		}
	}
	for i, r := range recs {
		if len(r) > c.MaxRecordBytes {
			t.Fatalf("record %d has %d bytes, over the limit %d", i, len(r), c.MaxRecordBytes)
		}
		if validJSON && !json.Valid(r) {
			t.Fatalf("record %d is not valid JSON", i)
		}
	}
	recs2, err2 := decode()
	if (err == nil) != (err2 == nil) || (err != nil && err.Error() != err2.Error()) || len(recs) != len(recs2) {
		t.Fatalf("not deterministic: %v / %v, %d / %d records", err, err2, len(recs), len(recs2))
	}
	for i := range recs {
		if !bytes.Equal(recs[i], recs2[i]) {
			t.Fatalf("record %d differs between two decodes", i)
		}
	}
	n, cerr := Count(c, body)
	if (cerr == nil) != (err == nil) || n != len(recs) {
		t.Fatalf("Count says %d, %v; Next gave %d, %v", n, cerr, len(recs), err)
	}
}

func fuzzCfg(format string, gzipped bool) Config {
	c := Config{Format: format, Compression: CompressionNone, MaxRecordBytes: 4096}
	if gzipped {
		c.Compression = CompressionGzip
	}
	return c
}

func FuzzJSONL(f *testing.F) {
	f.Add([]byte("{\"a\":1}\n[2]\n"), false)
	f.Add([]byte("{\"a\":1}\r\n\n  \n\"x\""), false)
	f.Add([]byte("{\"a\":"), false)
	f.Add(gz(f, []byte("{\"a\":1}\n{\"b\":2}\n")), true)
	f.Fuzz(func(t *testing.T, body []byte, gzipped bool) {
		checkDecoder(t, fuzzCfg(FormatJSONL, gzipped), body, true)
	})
}

func FuzzCloudTrail(f *testing.F) {
	f.Add([]byte(trail), false)
	f.Add([]byte(`{"Records":[]}`), false)
	f.Add([]byte(`{"Records":[{"a":1},2]}`), false)
	f.Add(gz(f, []byte(trail)), true)
	f.Fuzz(func(t *testing.T, body []byte, gzipped bool) {
		checkDecoder(t, fuzzCfg(FormatCloudTrail, gzipped), body, true)
	})
}

func FuzzParquet(f *testing.F) {
	s := "x"
	f.Add(parquetFile(f, []pqRow{{Name: "a", Opt: &s, Tags: []string{"t"}, Attrs: map[string]int32{"k": 1}}, {Name: "b"}}))
	f.Add(parquetFile(f, nil))
	f.Add([]byte("PAR1PAR1"))
	f.Fuzz(func(t *testing.T, body []byte) {
		checkDecoder(t, fuzzCfg(FormatParquet, false), body, true)
	})
}

func FuzzGzipObject(f *testing.F) {
	f.Add(gz(f, []byte("hello")))
	f.Add(append(gz(f, []byte("a")), gz(f, []byte("b"))...))
	f.Add([]byte{0x1f, 0x8b, 8, 0})
	f.Fuzz(func(t *testing.T, body []byte) {
		checkDecoder(t, fuzzCfg(FormatObject, true), body, false)
	})
}
