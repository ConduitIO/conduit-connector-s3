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
	"encoding/json"
	"errors"
	"io"
)

// cloudTrailDecoder returns the elements of a CloudTrail log file's
// top-level "Records" array, each byte for byte as it appears in the file.
//
// The file must be exactly one JSON object whose only member is "Records", an
// array of objects. Anything else (another top-level member, a missing or
// null "Records", a non-object element, data after the object) fails the
// object: a field the reader does not place would otherwise be dropped
// silently (invariant 6). CloudTrail digest files have another shape and
// fail too; keep them out of the source's prefix.
type cloudTrailDecoder struct {
	dec   *json.Decoder
	in    *boundedReader
	limit int64
	index int
	// state: 0 before the array, 1 inside it, 2 done
	state int
	err   error
}

// boundedReader stops the JSON decoder from buffering more than the limit
// (plus one read) beyond what it has consumed, so one huge element cannot
// make it allocate without bound before the size check.
type boundedReader struct {
	r     io.Reader
	read  int64
	dec   *json.Decoder
	limit int64
}

var errElementTooLarge = errors.New("element too large")

func (b *boundedReader) Read(p []byte) (int, error) {
	if b.dec != nil && b.read-b.dec.InputOffset() > b.limit {
		return 0, errElementTooLarge
	}
	n, err := b.r.Read(p)
	b.read += int64(n)
	return n, err
}

func newCloudTrail(r io.Reader, limit int64) *cloudTrailDecoder {
	in := &boundedReader{r: r, limit: limit}
	dec := json.NewDecoder(in)
	in.dec = dec
	return &cloudTrailDecoder{dec: dec, in: in, limit: limit}
}

func (d *cloudTrailDecoder) fail(reason string) error {
	d.err = formatFailure(ErrCloudTrailFailed, d.index, d.dec.InputOffset(), reason)
	return d.err
}

// failRead classifies an error the JSON decoder returned: from the input
// stream (gzip, size bound) or a syntax error.
func (d *cloudTrailDecoder) failRead(err error, reason string) error {
	var ge *gzipError
	switch {
	case errors.As(err, &ge):
		// before the EOF cases: a truncated gzip stream wraps
		// io.ErrUnexpectedEOF, and it is the gzip layer that failed
		d.err = readFailure(ErrCloudTrailFailed, d.index, d.dec.InputOffset(), err)
	case errors.Is(err, errElementTooLarge):
		d.err = tooLarge(ErrCloudTrailFailed, d.index, d.dec.InputOffset(), d.limit)
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return d.fail("the file ends early: " + reason)
	default:
		var syn *json.SyntaxError
		var typ *json.UnmarshalTypeError
		if errors.As(err, &syn) || errors.As(err, &typ) {
			return d.fail("not valid JSON: " + reason)
		}
		d.err = readFailure(ErrCloudTrailFailed, d.index, d.dec.InputOffset(), err)
	}
	return d.err
}

func (d *cloudTrailDecoder) expectDelim(want json.Delim, reason string) error {
	tok, err := d.dec.Token()
	if err != nil {
		return d.failRead(err, reason)
	}
	if got, ok := tok.(json.Delim); !ok || got != want {
		return d.fail(reason)
	}
	return nil
}

func (d *cloudTrailDecoder) Next() ([]byte, error) {
	if d.err != nil {
		return nil, d.err
	}
	if d.state == 0 {
		if err := d.expectDelim('{', "expected a JSON object with a Records array"); err != nil {
			return nil, err
		}
		tok, err := d.dec.Token()
		if err != nil {
			return nil, d.failRead(err, "expected the Records member")
		}
		if name, ok := tok.(string); !ok || name != "Records" {
			return nil, d.fail("expected Records as the only top-level member")
		}
		if err := d.expectDelim('[', "Records is not an array"); err != nil {
			return nil, err
		}
		d.state = 1
	}
	if d.state == 1 {
		if d.dec.More() {
			start := d.dec.InputOffset()
			var raw json.RawMessage
			if err := d.dec.Decode(&raw); err != nil {
				return nil, d.failRead(err, "a Records element")
			}
			if int64(len(raw)) > d.limit {
				d.err = tooLarge(ErrCloudTrailFailed, d.index, start, d.limit)
				return nil, d.err
			}
			if len(raw) == 0 || raw[0] != '{' {
				d.err = formatFailure(ErrCloudTrailFailed, d.index, start, "a Records element is not a JSON object")
				return nil, d.err
			}
			d.index++
			return raw, nil
		}
		if err := d.expectDelim(']', "Records array is not closed"); err != nil {
			return nil, err
		}
		if err := d.expectDelim('}', "expected Records as the only top-level member"); err != nil {
			return nil, err
		}
		// Nothing but whitespace may follow the object.
		if _, err := d.dec.Token(); !errors.Is(err, io.EOF) {
			if err != nil {
				return nil, d.failRead(err, "data after the top-level object")
			}
			return nil, d.fail("data after the top-level object")
		}
		d.state = 2
	}
	d.err = io.EOF
	return nil, io.EOF
}
