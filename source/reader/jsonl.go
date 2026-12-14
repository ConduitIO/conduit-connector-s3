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
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
)

// jsonlDecoder returns one record per line. A line ends at '\n'; a trailing
// '\r' is dropped; the last line may end without '\n'. A line of only spaces
// and tabs is not a record. Every other line must be one valid JSON value,
// returned byte for byte.
type jsonlDecoder struct {
	r     *bufio.Reader
	limit int64
	off   int64
	index int
	err   error
}

func newJSONL(r io.Reader, limit int64) *jsonlDecoder {
	return &jsonlDecoder{r: bufio.NewReaderSize(r, 64<<10), limit: limit}
}

func (d *jsonlDecoder) Next() ([]byte, error) {
	if d.err != nil {
		return nil, d.err
	}
	for {
		start := d.off
		line, err := d.readLine()
		if err != nil {
			if errors.Is(err, io.EOF) {
				d.err = io.EOF
			} else {
				d.err = err
			}
			return nil, d.err
		}
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if len(bytes.Trim(line, " \t")) == 0 {
			continue
		}
		if int64(len(line)) > d.limit {
			d.err = tooLarge(ErrJSONLFailed, d.index, start, d.limit)
			return nil, d.err
		}
		if !json.Valid(line) {
			// Invariant 6: a line that is not JSON is never passed on as if
			// it were one, and never skipped.
			d.err = formatFailure(ErrJSONLFailed, d.index, start, "line is not a valid JSON value")
			return nil, d.err
		}
		d.index++
		return line, nil
	}
}

// readLine returns the next line without its '\n', or io.EOF when the input
// ended with nothing left. It fails a line longer than the limit without
// buffering more than the limit plus one read.
func (d *jsonlDecoder) readLine() ([]byte, error) {
	start := d.off
	var line []byte
	for {
		chunk, err := d.r.ReadSlice('\n')
		d.off += int64(len(chunk))
		line = append(line, chunk...)
		if int64(len(line)) > d.limit+2 { // '\r\n' are not part of the record
			return nil, tooLarge(ErrJSONLFailed, d.index, start, d.limit)
		}
		switch {
		case err == nil:
			return line[:len(line)-1], nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			if len(line) == 0 {
				return nil, io.EOF
			}
			return line, nil
		default:
			return nil, readFailure(ErrJSONLFailed, d.index, start, err)
		}
	}
}
