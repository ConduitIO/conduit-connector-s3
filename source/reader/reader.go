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
	"fmt"
	"io"
)

// Formats (reader.format).
const (
	// FormatObject emits the whole object as one record (the default).
	FormatObject = "object"
	// FormatJSONL emits one record per JSON line.
	FormatJSONL = "jsonl"
	// FormatCloudTrail emits one record per element of a CloudTrail log
	// file's "Records" array.
	FormatCloudTrail = "cloudtrail"
	// FormatParquet emits one record per Parquet row, as a JSON object.
	FormatParquet = "parquet"
)

// Compressions (reader.compression).
const (
	CompressionNone = "none"
	CompressionGzip = "gzip"
)

// DefaultMaxRecordBytes is the default of reader.maxRecordBytes.
const DefaultMaxRecordBytes = 64 << 20

// DefaultMaxRowGroupBytes is the default of reader.parquet.maxRowGroupBytes:
// 256 MiB, the largest row group Amazon Security Lake accepts.
const DefaultMaxRowGroupBytes = 256 << 20

// Stable error codes. Every *Error wraps exactly one of them.
var (
	ErrObjectFailed     = errors.New("s3.reader.object_failed")
	ErrJSONLFailed      = errors.New("s3.reader.jsonl_failed")
	ErrCloudTrailFailed = errors.New("s3.reader.cloudtrail_failed")
	ErrGzipFailed       = errors.New("s3.reader.gzip_failed")
	ErrParquetFailed    = errors.New("s3.reader.parquet_failed")
)

// Config selects how an object is split.
type Config struct {
	Format         string
	Compression    string
	MaxRecordBytes int
	// MaxRowGroupBytes bounds a Parquet row group: its declared sizes, each
	// page's declared size, and (twice it) the memory decoding it may use.
	MaxRowGroupBytes int64
}

// Validate rejects unknown values and combinations that cannot work.
func (c Config) Validate() error {
	switch c.Format {
	case FormatObject, FormatJSONL, FormatCloudTrail, FormatParquet:
	default:
		return fmt.Errorf("unknown format %q; use one of %s, %s, %s, %s", c.Format, FormatObject, FormatJSONL, FormatCloudTrail, FormatParquet)
	}
	switch c.Compression {
	case CompressionNone, CompressionGzip:
	default:
		return fmt.Errorf("unknown compression %q; use %s or %s", c.Compression, CompressionNone, CompressionGzip)
	}
	if c.Format == FormatParquet && c.Compression == CompressionGzip {
		return errors.New("parquet cannot be combined with gzip: Parquet pages carry their own compression; use compression none")
	}
	if c.Format == FormatParquet && c.MaxRowGroupBytes < 1 {
		return fmt.Errorf("max row group bytes must be positive, got %d", c.MaxRowGroupBytes)
	}
	if c.MaxRecordBytes < 1 {
		return fmt.Errorf("max record bytes must be positive, got %d", c.MaxRecordBytes)
	}
	return nil
}

// PassThrough reports whether objects are emitted unchanged, one record per
// object, as before readers existed. The source does not call the reader
// then, so records and positions stay byte for byte what they were.
func (c Config) PassThrough() bool {
	return (c.Format == FormatObject || c.Format == "") && (c.Compression == CompressionNone || c.Compression == "")
}

// Error is a decoding failure. Records before Index decoded; the one at Index
// did not.
type Error struct {
	// Code is one of the Err*Failed values.
	Code error
	// Index is the index of the record that could not be decoded.
	Index int
	// Offset is the byte offset in the decoded stream (the decompressed one
	// with gzip) where the failing record starts, or -1 when the format has
	// no meaningful offset for it.
	Offset int64
	// CompressedOffset is the offset in the stored object up to which the
	// gzip stream was consumed when it failed; -1 without gzip.
	CompressedOffset int64
	// RowGroup and Column locate a Parquet failure: the row group index (-1
	// for the file's footer or schema) and the column ("" when the failure
	// is not in one column). Set only with ErrParquetFailed.
	RowGroup int
	Column   string
	// Reason says what was wrong, without quoting the data.
	Reason string
}

func (e *Error) Error() string {
	s := fmt.Sprintf("%v: record %d, byte offset %d", e.Code, e.Index, e.Offset)
	if e.CompressedOffset >= 0 {
		s += fmt.Sprintf(", compressed offset %d", e.CompressedOffset)
	}
	if errors.Is(e.Code, ErrParquetFailed) {
		if e.RowGroup >= 0 {
			s += fmt.Sprintf(", row group %d", e.RowGroup)
		} else {
			s += ", file metadata"
		}
		if e.Column != "" {
			s += fmt.Sprintf(", column %q", e.Column)
		}
	}
	return s + ": " + e.Reason
}

func (e *Error) Unwrap() error { return e.Code }

// Decoder returns the records of one object in order.
type Decoder interface {
	// Next returns the next record, io.EOF after the last one, or an *Error.
	// After an error every call returns the same error.
	Next() ([]byte, error)
}

// Open returns a decoder over body. A failure to read the start of the
// object (a bad gzip header) is
// reported by the first Next, as an *Error for record 0.
func Open(cfg Config, body []byte) Decoder {
	var gz *gzipStream
	var r io.Reader = bytes.NewReader(body)
	if cfg.Compression == CompressionGzip {
		br := bytes.NewReader(body)
		zr, err := gzip.NewReader(br)
		if err != nil {
			return &failed{err: &Error{Code: ErrGzipFailed, Offset: 0, CompressedOffset: int64(len(body)) - int64(br.Len()), Reason: "not a gzip stream or a truncated gzip header"}}
		}
		gz = &gzipStream{zr: zr, br: br, size: int64(len(body))}
		r = gz
	}
	limit := int64(cfg.MaxRecordBytes)
	switch cfg.Format {
	case FormatJSONL:
		return newJSONL(r, limit)
	case FormatCloudTrail:
		return newCloudTrail(r, limit)
	case FormatParquet:
		return newParquet(body, limit, cfg.MaxRowGroupBytes)
	default:
		return &objectDecoder{r: r, limit: limit}
	}
}

// Count decodes body to its end and returns the number of records, or the
// *Error that stopped it. The source counts an object before it emits any of
// its records, so a corrupt object never reaches a destination in part.
func Count(cfg Config, body []byte) (int, error) {
	d := Open(cfg, body)
	n := 0
	for {
		_, err := d.Next()
		if errors.Is(err, io.EOF) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		n++
	}
}

type failed struct{ err error }

func (f *failed) Next() ([]byte, error) { return nil, f.err }

// gzipStream tags every error of the gzip layer, so that a decoder above it
// reports s3.reader.gzip_failed with the compressed offset instead of a
// format error.
type gzipStream struct {
	zr   *gzip.Reader
	br   *bytes.Reader
	size int64
}

type gzipError struct {
	err error
	off int64
}

func (e *gzipError) Error() string { return "gzip: " + e.err.Error() }
func (e *gzipError) Unwrap() error { return e.err }

func (g *gzipStream) Read(p []byte) (int, error) {
	n, err := g.zr.Read(p)
	if err != nil && !errors.Is(err, io.EOF) {
		err = &gzipError{err: err, off: g.size - int64(g.br.Len())}
	}
	return n, err
}

// readFailure turns an error from the input stream into an *Error: the gzip
// layer's own code when it came from there, the format's code otherwise.
func readFailure(code error, index int, offset int64, err error) *Error {
	var ge *gzipError
	if errors.As(err, &ge) {
		return &Error{Code: ErrGzipFailed, Index: index, Offset: offset, CompressedOffset: ge.off, Reason: "gzip stream is corrupt or truncated"}
	}
	return &Error{Code: code, Index: index, Offset: offset, CompressedOffset: -1, Reason: "could not read the object"}
}

func formatFailure(code error, index int, offset int64, reason string) *Error {
	return &Error{Code: code, Index: index, Offset: offset, CompressedOffset: -1, Reason: reason}
}

func tooLarge(code error, index int, offset, limit int64) *Error {
	return formatFailure(code, index, offset, fmt.Sprintf("record is larger than reader.maxRecordBytes (%d)", limit))
}

// objectDecoder returns the decompressed object as one record.
type objectDecoder struct {
	r     io.Reader
	limit int64
	done  bool
	err   error
}

func (d *objectDecoder) Next() ([]byte, error) {
	if d.err != nil {
		return nil, d.err
	}
	if d.done {
		return nil, io.EOF
	}
	b, err := io.ReadAll(io.LimitReader(d.r, d.limit+1))
	if err != nil {
		d.err = readFailure(ErrObjectFailed, 0, int64(len(b)), err)
		return nil, d.err
	}
	if int64(len(b)) > d.limit {
		d.err = tooLarge(ErrObjectFailed, 0, 0, d.limit)
		return nil, d.err
	}
	d.done = true
	return b, nil
}
