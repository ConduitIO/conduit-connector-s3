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

package position

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
)

// Position format v3: a record inside an object (design: ConduitIO/conduit
// docs/design-documents/20261214-security-data-connectors.md, "1b. Object
// readers"). It is written only for records that are not the last one of
// their object; the last record carries the object's v2 position unchanged.
//
//	byte 0      0x00          marker (as v2)
//	byte 1      0x03          format version
//	byte 2      'o'           type: object cursor
//	payload     key, version id, ETag, LastModified (unix ms), operation,
//	            reader, record index, and the object's own v2 position
//	4 bytes     CRC-32C (Castagnoli, big endian) over bytes 0 .. end of payload
//	1 byte      0x00          terminator
//
// The embedded v2 position is the state after the whole object: the
// position the object's last record carries. Resuming from a v3 position
// reads the rest of the object (records after Index), then continues from
// that state. A connector older than v3 rejects the position at Open with
// s3.source.position_invalid (unknown version), so a rollback stops instead
// of skipping the rest of the object.
const (
	v3Version    byte = 0x03
	v3TypeCursor byte = 'o'

	// MaxReaderName bounds the reader name stored in a cursor.
	MaxReaderName = 64
	// maxInnerBytes bounds the embedded v2 position: well above the largest
	// v2 position (MaxEarlyEntries and MaxTrackedUploads full, with keys).
	maxInnerBytes = 1 << 22
)

// Cursor operations: the operation of the object's records.
const (
	OpSnapshot byte = 's'
	OpCreate   byte = 'c'
	OpUpdate   byte = 'u'
)

// ObjectCursor is the position of a record inside an object: the object
// version it belongs to, the index of the record, and the state after the
// whole object (Object).
type ObjectCursor struct {
	Key       string
	VersionID string
	ETag      string
	Modified  time.Time
	// Op is the operation of the object's records (OpSnapshot, OpCreate,
	// OpUpdate).
	Op byte
	// Reader names the reader that split the object (format and
	// compression), so that a changed configuration is noticed on resume.
	Reader string
	// Index is the index of this record in the object; the record after it
	// is the next to deliver.
	Index uint64
	// Object is the v2 position the object's last record carries.
	Object opencdc.Position
}

// IsCursor reports whether p is in format v3 (it may still be invalid).
func IsCursor(p opencdc.Position) bool {
	return len(p) > 1 && p[0] == v2Marker && p[1] == v3Version
}

// ToRecordPosition encodes the cursor as a v3 position. Object must be a
// valid v2 position.
func (c ObjectCursor) ToRecordPosition() (opencdc.Position, error) {
	if len(c.Key) > MaxKeyBytes || len(c.VersionID) > MaxKeyBytes || len(c.ETag) > MaxKeyBytes {
		return nil, fmt.Errorf("%w: key, version id or ETag longer than %d bytes", ErrInvalid, MaxKeyBytes)
	}
	if len(c.Reader) > MaxReaderName {
		return nil, fmt.Errorf("%w: reader name longer than %d bytes", ErrInvalid, MaxReaderName)
	}
	if err := checkOp(c.Op); err != nil {
		return nil, err
	}
	if err := checkTime(c.Modified); err != nil {
		return nil, err
	}
	if len(c.Object) > maxInnerBytes {
		return nil, fmt.Errorf("%w: object position of %d bytes is too long", ErrInvalid, len(c.Object))
	}
	if err := checkObjectPosition(c.Object); err != nil {
		return nil, err
	}
	buf := []byte{v2Marker, v3Version, v3TypeCursor}
	buf = appendString(buf, c.Key)
	buf = appendString(buf, c.VersionID)
	buf = appendString(buf, c.ETag)
	buf = binary.AppendVarint(buf, c.Modified.UnixMilli())
	buf = append(buf, c.Op)
	buf = appendString(buf, c.Reader)
	buf = binary.AppendUvarint(buf, c.Index)
	buf = binary.AppendUvarint(buf, uint64(len(c.Object)))
	buf = append(buf, c.Object...)
	return trailer(buf), nil
}

func checkOp(op byte) error {
	switch op {
	case OpSnapshot, OpCreate, OpUpdate:
		return nil
	}
	return fmt.Errorf("%w: unknown cursor operation %q", ErrInvalid, op)
}

// ParseCursor parses a v3 position strictly, including the embedded v2
// position. Every error wraps ErrInvalid.
func ParseCursor(p opencdc.Position) (ObjectCursor, error) {
	if len(p) < headerLen+trailerLen {
		return ObjectCursor{}, invalid(p, "too short")
	}
	if p[0] != v2Marker || p[1] != v3Version {
		return ObjectCursor{}, invalid(p, "unknown marker or version")
	}
	if p[2] != v3TypeCursor {
		return ObjectCursor{}, invalid(p, "unknown type")
	}
	if p[len(p)-1] != v2Terminator {
		return ObjectCursor{}, invalid(p, "missing terminator")
	}
	body := p[:len(p)-trailerLen]
	want := binary.BigEndian.Uint32(p[len(p)-trailerLen : len(p)-1])
	if crc32.Checksum(body, crcTable) != want {
		return ObjectCursor{}, invalid(p, "checksum mismatch")
	}
	r := &reader{b: body[headerLen:]}
	var c ObjectCursor
	c.Key = r.string(MaxKeyBytes)
	c.VersionID = r.string(MaxKeyBytes)
	c.ETag = r.string(MaxKeyBytes)
	c.Modified = r.time()
	c.Op = r.byte()
	c.Reader = r.string(MaxReaderName)
	c.Index = r.uvarint()
	n := r.uvarint()
	if r.err == nil && (n > maxInnerBytes || n > uint64(len(r.b))) {
		r.fail("bad object position length")
	}
	if r.err == nil {
		c.Object = append(opencdc.Position(nil), r.b[:n]...)
		r.b = r.b[n:]
	}
	if r.err != nil {
		return ObjectCursor{}, invalid(p, r.err.Error())
	}
	if len(r.b) != 0 {
		return ObjectCursor{}, invalid(p, "trailing bytes")
	}
	if err := checkOp(c.Op); err != nil {
		return ObjectCursor{}, invalid(p, "unknown cursor operation")
	}
	if err := checkObjectPosition(c.Object); err != nil {
		return ObjectCursor{}, fmt.Errorf("object position inside a cursor: %w", err)
	}
	return c, nil
}

// checkObjectPosition checks the object position a cursor embeds: a v2
// position (listing mode) or a v4 one (notification mode). A connector
// without v4 parses an embedded v4 with ParseV2 and refuses it.
func checkObjectPosition(p opencdc.Position) error {
	if IsNotification(p) {
		_, err := ParseNotification(p)
		return err
	}
	_, err := ParseV2(p)
	return err
}
