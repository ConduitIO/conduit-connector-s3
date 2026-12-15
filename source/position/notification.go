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
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
)

// Position format v4: notification mode (design: ConduitIO/conduit
// docs/design-documents/20261214-security-data-connectors.md, "1b. S3
// notification source", "Reconciliation").
//
//	byte 0      0x00          marker (as v2)
//	byte 1      0x04          format version
//	byte 2      'n'           type: notification state
//	payload     see NotificationV4.ToRecordPosition
//	4 bytes     CRC-32C (Castagnoli, big endian) over bytes 0 .. end of payload
//	1 byte      0x00          terminator
//
// Notification mode has two phases. A new pipeline first runs the listing
// snapshot (phase 's': the snapshot's cut, last key and tracked uploads, as
// in SnapshotV2), then watches the queue (phase 'w'). Keeping the snapshot
// phase inside v4 is what lets Open tell a notification-mode snapshot (to be
// continued) from a listing-mode one (refused, ErrModeSwitchMidSnapshot;
// a listing change capture position is refused too,
// ErrModeSwitchRequiresReset).
//
// The watching state is the committed reconciliation watermark W, the time
// of the last successful receive, the record's origin (an SQS message, the
// run of the iterator that received it and the index of the object in it, or
// a reconciliation pass), and the delivered set
// D: the object versions delivered at or after W - margin, so that neither a
// later pass nor a duplicate notification delivers them again.
//
// A connector without v4 rejects it at Open with s3.source.position_invalid
// (unknown version), so a rollback stops instead of starting over.
const (
	v4Version          byte = 0x04
	v4TypeNotification byte = 'n'

	v4PhaseSnapshot byte = 's'
	v4PhaseWatch    byte = 'w'

	// MaxDeliveredEntries is the hard limit of the delivered set D, above
	// any configurable bound (reconcile.maxTracked), so that a corrupt
	// length cannot make the parser allocate without limit.
	MaxDeliveredEntries = 65536
	// MaxMessageIDBytes bounds the SQS message id stored in a position. SQS
	// message ids are UUIDs (36 bytes); the bound leaves room.
	MaxMessageIDBytes = 128
)

// Record origins in a notification position.
const (
	// OriginNone: the record carries state only (for example the first
	// record after a pass whose objects were all delivered already).
	OriginNone byte = 0
	// OriginMessage: the record was read for an SQS message.
	OriginMessage byte = 'm'
	// OriginReconcile: the record was read by a reconciliation pass.
	OriginReconcile byte = 'r'
)

// Delivered is one entry of the delivered set: an object version, and its
// LastModified (which decides when the entry can be dropped).
type Delivered struct {
	Modified time.Time
	Hash     Hash
}

// NotificationV4 is the state of notification mode. When Snapshot is set the
// pipeline is in its initial snapshot and every other field is zero.
type NotificationV4 struct {
	// Snapshot is the state of the initial snapshot, nil once watching.
	Snapshot *SnapshotV2
	// W is the committed reconciliation watermark: every object last
	// modified before W has been delivered.
	W time.Time
	// LastReceive is the time of the last successful receive from the
	// queue (zero before the first), for the retention check at Open.
	LastReceive time.Time
	// Origin is OriginNone, OriginMessage or OriginReconcile.
	Origin byte
	// Run is the nonce of the iterator run that received the message, for
	// OriginMessage only, and never zero there. A run deletes a message only
	// on the ack of a record carrying its own nonce, so an ack of a record
	// emitted by an earlier run (of this or another process) can never
	// delete a message the current run received again and still has in
	// flight.
	Run uint64
	// MessageID and ObjectIndex identify the SQS message and the object in
	// it, for OriginMessage only.
	MessageID   string
	ObjectIndex uint64
	// Delivered is the delivered set D, in insertion order. Every entry is
	// at or after W - margin when written; entries older than that are
	// dropped as W advances.
	Delivered []Delivered
}

// DeliveredHash identifies an object version in the delivered set: the first
// 16 bytes of SHA-256 over the length-prefixed key and version id. In an
// unversioned bucket (objectsImmutable) the version id is "null" and the key
// alone identifies the object.
func DeliveredHash(key, versionID string) Hash {
	var buf []byte
	buf = binary.AppendUvarint(buf, uint64(len(key)))
	buf = append(buf, key...)
	buf = binary.AppendUvarint(buf, uint64(len(versionID)))
	buf = append(buf, versionID...)
	sum := sha256.Sum256(buf)
	var h Hash
	copy(h[:], sum[:HashLen])
	return h
}

// IsNotification reports whether p is in format v4 (it may still be
// invalid).
func IsNotification(p opencdc.Position) bool {
	return len(p) > 1 && p[0] == v2Marker && p[1] == v4Version
}

func checkOrigin(n NotificationV4) error {
	if n.Snapshot != nil {
		if !n.W.IsZero() || !n.LastReceive.IsZero() || n.Origin != OriginNone || n.Run != 0 || n.MessageID != "" || n.ObjectIndex != 0 || len(n.Delivered) != 0 {
			return fmt.Errorf("%w: a snapshot-phase position carries no watching state", ErrInvalid)
		}
		return nil
	}
	switch n.Origin {
	case OriginNone, OriginReconcile:
		if n.Run != 0 || n.MessageID != "" || n.ObjectIndex != 0 {
			return fmt.Errorf("%w: only a message origin carries a run, a message id and an object index", ErrInvalid)
		}
	case OriginMessage:
		if n.MessageID == "" || n.Run == 0 {
			return fmt.Errorf("%w: a message origin needs a message id and a non-zero run", ErrInvalid)
		}
	default:
		return fmt.Errorf("%w: unknown origin %q", ErrInvalid, n.Origin)
	}
	return nil
}

// ToRecordPosition encodes the state as a v4 position. Payload:
//
//	byte        phase: 's' snapshot or 'w' watching
//
// snapshot phase, as SnapshotV2:
//
//	varint      cut (unix ms)
//	uvarint+n   last key
//	uvarint     number of tracked uploads, then 16-byte key hash and varint initiation time each
//
// watching phase:
//
//	varint      W (unix ms)
//	varint      LastReceive (unix ms; 0 before the first receive)
//	byte        origin
//	8 bytes     run nonce, big endian (origin 'm' only)
//	uvarint+n   message id (empty unless origin 'm')
//	uvarint     object index
//	uvarint     number of delivered entries
//	per entry   zigzag varint (Modified - W, ms), 16-byte hash
//
// An entry costs 16 bytes plus 1 to 5 for the time (4 for a delta under
// about 3 days either way), so about 20 bytes.
func (n NotificationV4) ToRecordPosition() (opencdc.Position, error) {
	if err := checkOrigin(n); err != nil {
		return nil, err
	}
	if s := n.Snapshot; s != nil {
		if err := checkTime(s.Cut); err != nil {
			return nil, err
		}
		if len(s.LastKey) > MaxKeyBytes {
			return nil, fmt.Errorf("%w: key longer than %d bytes", ErrInvalid, MaxKeyBytes)
		}
		buf := []byte{v2Marker, v4Version, v4TypeNotification, v4PhaseSnapshot}
		buf = binary.AppendVarint(buf, s.Cut.UnixMilli())
		buf = appendString(buf, s.LastKey)
		buf, err := appendTracked(buf, s.Tracked)
		if err != nil {
			return nil, err
		}
		return trailer(buf), nil
	}
	if err := checkTime(n.W); err != nil {
		return nil, err
	}
	if !n.LastReceive.IsZero() {
		if err := checkTime(n.LastReceive); err != nil {
			return nil, err
		}
	}
	if len(n.MessageID) > MaxMessageIDBytes {
		return nil, fmt.Errorf("%w: message id longer than %d bytes", ErrInvalid, MaxMessageIDBytes)
	}
	if len(n.Delivered) > MaxDeliveredEntries {
		return nil, fmt.Errorf("%w: %d delivered entries, more than %d", ErrInvalid, len(n.Delivered), MaxDeliveredEntries)
	}
	buf := []byte{v2Marker, v4Version, v4TypeNotification, v4PhaseWatch}
	buf = binary.AppendVarint(buf, n.W.UnixMilli())
	var lr int64
	if !n.LastReceive.IsZero() {
		lr = n.LastReceive.UnixMilli()
	}
	buf = binary.AppendVarint(buf, lr)
	buf = append(buf, n.Origin)
	if n.Origin == OriginMessage {
		buf = binary.BigEndian.AppendUint64(buf, n.Run)
	}
	buf = appendString(buf, n.MessageID)
	buf = binary.AppendUvarint(buf, n.ObjectIndex)
	buf = binary.AppendUvarint(buf, uint64(len(n.Delivered)))
	seen := make(map[Hash]struct{}, len(n.Delivered))
	base := n.W.UnixMilli()
	for _, d := range n.Delivered {
		if err := checkTime(d.Modified); err != nil {
			return nil, err
		}
		if _, dup := seen[d.Hash]; dup {
			return nil, fmt.Errorf("%w: duplicate delivered entry", ErrInvalid)
		}
		seen[d.Hash] = struct{}{}
		buf = binary.AppendVarint(buf, d.Modified.UnixMilli()-base)
		buf = append(buf, d.Hash[:]...)
	}
	return trailer(buf), nil
}

// ParseNotification parses a v4 position strictly. Every error wraps
// ErrInvalid; nothing is ever silently defaulted.
func ParseNotification(p opencdc.Position) (NotificationV4, error) {
	if len(p) < headerLen+trailerLen {
		return NotificationV4{}, invalid(p, "too short")
	}
	if p[0] != v2Marker || p[1] != v4Version {
		return NotificationV4{}, invalid(p, "unknown marker or version")
	}
	if p[2] != v4TypeNotification {
		return NotificationV4{}, invalid(p, "unknown type")
	}
	if p[len(p)-1] != v2Terminator {
		return NotificationV4{}, invalid(p, "missing terminator")
	}
	body := p[:len(p)-trailerLen]
	want := binary.BigEndian.Uint32(p[len(p)-trailerLen : len(p)-1])
	if crc32.Checksum(body, crcTable) != want {
		return NotificationV4{}, invalid(p, "checksum mismatch")
	}
	r := &reader{b: body[headerLen:]}
	var n NotificationV4
	switch r.byte() {
	case v4PhaseSnapshot:
		s := &SnapshotV2{}
		s.Cut = r.time()
		s.LastKey = r.string(MaxKeyBytes)
		s.Tracked = r.tracked()
		n.Snapshot = s
		if r.err != nil {
			return NotificationV4{}, invalid(p, r.err.Error())
		}
		if len(r.b) != 0 {
			return NotificationV4{}, invalid(p, "trailing bytes")
		}
		return n, nil
	case v4PhaseWatch:
	default:
		if r.err == nil {
			return NotificationV4{}, invalid(p, "unknown phase")
		}
		return NotificationV4{}, invalid(p, r.err.Error())
	}
	r.watching(&n)
	if r.err != nil {
		return NotificationV4{}, invalid(p, r.err.Error())
	}
	if len(r.b) != 0 {
		return NotificationV4{}, invalid(p, "trailing bytes")
	}
	if err := checkOrigin(n); err != nil {
		return NotificationV4{}, invalid(p, "bad origin")
	}
	return n, nil
}

// Prune drops the delivered entries older than W - margin: a pass lists
// objects modified at or after W - margin, so older entries can never match
// again. It returns a new slice.
func (n NotificationV4) Prune(margin time.Duration) []Delivered {
	floor := n.W.Add(-margin)
	out := make([]Delivered, 0, len(n.Delivered))
	for _, d := range n.Delivered {
		if !d.Modified.Before(floor) {
			out = append(out, d)
		}
	}
	return out
}

// watching decodes the watching-phase payload into n; errors stick in r.
func (r *reader) watching(n *NotificationV4) {
	n.W = r.time()
	lr := r.varint()
	switch {
	case r.err != nil:
	case lr == 0:
	case lr < minUnixMilli || lr > maxUnixMilli:
		r.fail("time out of range")
	default:
		n.LastReceive = time.UnixMilli(lr).UTC()
	}
	n.Origin = r.byte()
	if n.Origin == OriginMessage {
		n.Run = r.uint64()
	}
	n.MessageID = r.string(MaxMessageIDBytes)
	n.ObjectIndex = r.uvarint()
	cnt := r.count(MaxDeliveredEntries)
	if cnt > 0 {
		n.Delivered = make([]Delivered, 0, cnt)
	}
	seen := make(map[Hash]struct{}, cnt)
	base := n.W.UnixMilli()
	for i := 0; i < cnt && r.err == nil; i++ {
		d := r.varint()
		h := r.hash()
		if r.err != nil {
			break
		}
		// base and d are both bounded (base by the time check, d by the
		// varint), so check the sum without overflowing it.
		if d < minUnixMilli-base || d > maxUnixMilli-base {
			r.fail("delivered entry time out of range")
			break
		}
		if _, dup := seen[h]; dup {
			r.fail("duplicate delivered entry")
			break
		}
		seen[h] = struct{}{}
		n.Delivered = append(n.Delivered, Delivered{Modified: time.UnixMilli(base + d).UTC(), Hash: h})
	}
}

// uint64 reads 8 bytes, big endian.
func (r *reader) uint64() uint64 {
	if r.err != nil {
		return 0
	}
	if len(r.b) < 8 {
		r.fail("truncated run")
		return 0
	}
	v := binary.BigEndian.Uint64(r.b[:8])
	r.b = r.b[8:]
	return v
}
