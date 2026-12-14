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
	"fmt"
	"io"
	"math"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
	"github.com/xitongsys/parquet-go/parquet"
)

const (
	// maxPageValues bounds the values one page may declare: the Parquet
	// library allocates a slot per value before it decodes any.
	maxPageValues = 1 << 22
	// maxSchemaElements bounds the schema the library builds types from.
	maxSchemaElements = 1 << 14
)

var parquetMagic = []byte("PAR1")

// checkParquet validates the structure of a Parquet file before the Parquet
// library reads it, because the library trusts it:
//
//   - it allocates buffers of the sizes the footer and the page headers
//     declare, so a corrupt size would exhaust memory before any error;
//   - when a column chunk ends before the values its metadata promises, it
//     fills the missing values with nulls instead of failing (invariant 6:
//     that is silent data change, so it must be impossible here).
//
// The check parses the footer, walks the schema, and reads every page header
// of every column chunk: every page must lie inside its chunk and the file,
// decompress to exactly the size its header declares (at most limit), and the
// data pages of a chunk must hold exactly the values its metadata declares.
func checkParquet(body []byte, limit int64) *Error {
	n := int64(len(body))
	if n < 12 || !bytes.Equal(body[:4], parquetMagic) || !bytes.Equal(body[n-4:], parquetMagic) {
		return parquetFailure(max(n-8, 0), "not a Parquet file (no PAR1 magic at both ends)")
	}
	footerLen := int64(binary.LittleEndian.Uint32(body[n-8 : n-4]))
	footerAt := n - 8 - footerLen
	if footerAt < 4 {
		return parquetFailure(n-8, "the footer length is larger than the file")
	}
	md := parquet.NewFileMetaData()
	if _, err := readThrift(body[footerAt:n-8], md.Read); err != nil {
		return parquetFailure(footerAt, "the footer does not parse")
	}
	if err := checkSchema(md.Schema); err != "" {
		return parquetFailure(footerAt, err)
	}
	var rows int64
	for _, rg := range md.RowGroups {
		if rg == nil || rg.NumRows < 0 {
			return parquetFailure(footerAt, "a row group has no metadata or a negative row count")
		}
		rows += rg.NumRows
		for _, cc := range rg.Columns {
			if err := checkChunk(body[:footerAt], cc, limit); err != nil {
				return err
			}
		}
	}
	if rows != md.NumRows {
		return parquetFailure(footerAt, "the row groups do not add up to the file's row count")
	}
	return nil
}

func parquetFailure(offset int64, reason string) *Error {
	return formatFailure(ErrParquetFailed, 0, offset, reason)
}

// readThrift decodes one compact-protocol struct from the start of b, with
// the message size capped at len(b) so that no declared length can allocate
// past it, and returns how many bytes it consumed.
func readThrift(b []byte, read func(context.Context, thrift.TProtocol) error) (n int, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("thrift decoding panicked")
		}
	}()
	buf := bytes.NewBuffer(b)
	proto := thrift.NewTCompactProtocolConf(&thrift.TMemoryBuffer{Buffer: buf}, &thrift.TConfiguration{MaxMessageSize: capInt32(len(b))})
	err = read(context.Background(), proto)
	return len(b) - buf.Len(), err
}

// checkSchema checks the depth-first schema list is one well-formed tree:
// every element consumed exactly once, leaves typed, depth bounded.
func checkSchema(s []*parquet.SchemaElement) string {
	if len(s) == 0 || len(s) > maxSchemaElements {
		return "the schema is empty or too large"
	}
	pos := 0
	var walk func(depth int) string
	walk = func(depth int) string {
		if pos >= len(s) || s[pos] == nil {
			return "the schema lists more children than elements"
		}
		if depth > maxSchemaDepth {
			return fmt.Sprintf("the schema is nested deeper than %d levels", maxSchemaDepth)
		}
		el := s[pos]
		pos++
		kids := el.GetNumChildren()
		if kids < 0 {
			return "a schema element has a negative child count"
		}
		if kids == 0 && depth > 0 && el.Type == nil {
			return "a leaf column has no type"
		}
		for i := int32(0); i < kids; i++ {
			if err := walk(depth + 1); err != "" {
				return err
			}
		}
		return ""
	}
	if err := walk(0); err != "" {
		return err
	}
	if pos != len(s) {
		return "the schema has elements outside its tree"
	}
	return ""
}

// checkChunk validates one column chunk's pages (see checkParquet). data is
// the file before the footer.
func checkChunk(data []byte, cc *parquet.ColumnChunk, limit int64) *Error {
	if cc == nil || cc.MetaData == nil {
		return parquetFailure(-1, "a column chunk has no metadata")
	}
	m := cc.MetaData
	if cc.FilePath != nil {
		return parquetFailure(cc.FileOffset, "a column chunk refers to another file")
	}
	switch m.Codec {
	case parquet.CompressionCodec_UNCOMPRESSED, parquet.CompressionCodec_SNAPPY, parquet.CompressionCodec_GZIP, parquet.CompressionCodec_ZSTD:
	default:
		return parquetFailure(m.DataPageOffset, fmt.Sprintf("unsupported compression codec %s (supported: UNCOMPRESSED, SNAPPY, GZIP, ZSTD)", m.Codec))
	}
	// The same start the library reads from.
	start := m.DataPageOffset
	if m.DictionaryPageOffset != nil {
		start = *m.DictionaryPageOffset
	}
	size := m.TotalCompressedSize
	if start < 4 || size < 0 || start > int64(len(data)) || size > int64(len(data))-start {
		return parquetFailure(start, "a column chunk lies outside the file")
	}
	if m.NumValues < 0 {
		return parquetFailure(start, "a column chunk has a negative value count")
	}
	chunk := data[start : start+size]
	var values int64
	off := int64(0)
	for values < m.NumValues {
		at := start + off
		if off >= size {
			// Invariant 6: the library would fill the rest with nulls.
			return parquetFailure(at, "a column chunk ends before all of its values")
		}
		hdr := parquet.NewPageHeader()
		consumed, err := readThrift(chunk[off:], hdr.Read)
		if err != nil {
			return parquetFailure(at, "a page header does not parse")
		}
		off += int64(consumed)
		cs, us := int64(hdr.CompressedPageSize), int64(hdr.UncompressedPageSize)
		if cs < 0 || us < 0 || cs > size-off {
			return parquetFailure(at, "a page is larger than its column chunk")
		}
		if us > limit {
			return parquetFailure(at, fmt.Sprintf("a page is larger than reader.maxRecordBytes (%d) uncompressed", limit))
		}
		n, reason := checkPage(hdr, chunk[off:off+cs], m.Codec, us)
		if reason != "" {
			return parquetFailure(at, reason)
		}
		values += n
		off += cs
	}
	if values != m.NumValues {
		return parquetFailure(start, "a column chunk's pages hold more values than its metadata says")
	}
	return nil
}

// checkPage checks one page's header and data, and returns the values it
// adds to its column chunk.
func checkPage(hdr *parquet.PageHeader, page []byte, codec parquet.CompressionCodec, us int64) (int64, string) {
	switch hdr.Type {
	case parquet.PageType_DATA_PAGE:
		h := hdr.DataPageHeader
		if h == nil || h.NumValues < 0 || h.NumValues > maxPageValues {
			return 0, "a data page has no header or a value count out of range"
		}
		return int64(h.NumValues), checkDecompressed(page, codec, us)
	case parquet.PageType_DATA_PAGE_V2:
		h := hdr.DataPageHeaderV2
		if h == nil || h.NumValues < 0 || h.NumValues > maxPageValues || h.RepetitionLevelsByteLength < 0 || h.DefinitionLevelsByteLength < 0 {
			return 0, "a data page has no header or a value count out of range"
		}
		// The levels are stored uncompressed ahead of the values.
		levels := int64(h.RepetitionLevelsByteLength) + int64(h.DefinitionLevelsByteLength)
		if levels > int64(len(page)) || levels > us {
			return 0, "a data page's levels are larger than the page"
		}
		if !h.IsCompressed {
			codec = parquet.CompressionCodec_UNCOMPRESSED
		}
		return int64(h.NumValues), checkDecompressed(page[levels:], codec, us-levels)
	case parquet.PageType_DICTIONARY_PAGE:
		h := hdr.DictionaryPageHeader
		if h == nil || h.NumValues < 0 || h.NumValues > maxPageValues {
			return 0, "a dictionary page has no header or a value count out of range"
		}
		return 0, checkDecompressed(page, codec, us)
	case parquet.PageType_INDEX_PAGE:
		return 0, ""
	}
	return 0, "a page has an unknown type"
}

// checkDecompressed checks that page decompresses to exactly want bytes,
// reading at most want+1.
func checkDecompressed(page []byte, codec parquet.CompressionCodec, want int64) string {
	var got int64
	var err error
	switch codec {
	case parquet.CompressionCodec_UNCOMPRESSED:
		got = int64(len(page))
	case parquet.CompressionCodec_SNAPPY:
		var n int
		n, err = snappy.DecodedLen(page)
		got = int64(n)
	case parquet.CompressionCodec_GZIP:
		var zr *gzip.Reader
		if zr, err = gzip.NewReader(bytes.NewReader(page)); err == nil {
			got, err = io.Copy(io.Discard, io.LimitReader(zr, want+1))
		}
	case parquet.CompressionCodec_ZSTD:
		var zr *zstd.Decoder
		if zr, err = zstd.NewReader(bytes.NewReader(page), zstd.WithDecoderMaxMemory(uint64(want)+1), zstd.WithDecoderConcurrency(1)); err == nil { //nolint:gosec // want >= 0
			got, err = io.Copy(io.Discard, io.LimitReader(zr, want+1))
			zr.Close()
		}
	default:
		return "unsupported compression codec"
	}
	if err != nil {
		return "a page does not decompress"
	}
	if got != want {
		return "a page decompresses to another size than its header says"
	}
	return ""
}

// capInt32 returns n, or math.MaxInt32 when n does not fit.
func capInt32(n int) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(n) //nolint:gosec // n <= math.MaxInt32 just above
}
