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

package iterator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/internal/logsafe"
	"github.com/conduitio/conduit-connector-s3/source/position"
	"github.com/conduitio/conduit-connector-s3/source/reader"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/rs/zerolog"
)

// Metadata of a record split from an object.
const (
	// MetadataS3Key is the key of the object the record was split from.
	MetadataS3Key = "s3.key"
	// MetadataReaderIndex is the record's index in its object, from 0.
	MetadataReaderIndex = "s3.reader.index"
	// MetadataReaderRecords is the number of records in the object.
	MetadataReaderRecords = "s3.reader.records"
)

// ErrObjectChanged is the stable error code of a resume inside an object
// whose version can no longer be read (deleted, or overwritten in an
// unversioned bucket). Its remaining records cannot be delivered, so the
// source stops instead of skipping them.
var ErrObjectChanged = errors.New("s3.reader.object_changed")

// ErrMetadataConflict is the stable error code of an object whose own
// metadata already holds a key the reader sets on split records; overwriting
// it would change the object's metadata silently.
var ErrMetadataConflict = errors.New("s3.reader.metadata_conflict")

// ErrCursorOutOfRange is the stable error code of a resume position whose
// record index is not inside its object (the object decodes to fewer
// records than the position says were delivered).
var ErrCursorOutOfRange = errors.New("s3.reader.cursor_out_of_range")

// emptyObjectSink is an objectSource that must learn of an object split
// into no record (NotificationIterator).
type emptyObjectSink interface {
	EmptyObject(ctx context.Context, o Object)
}

// objectSource is what ReaderIterator reads objects from (CombinedIterator).
type objectSource interface {
	HasNext(ctx context.Context) bool
	NextObject(ctx context.Context) (Object, error)
	Stop()
}

// ReaderIterator splits each object the inner iterator delivers into records
// with a reader (jsonl, cloudtrail, parquet, gzip), and resumes inside an
// object.
//
// Positions: every record of an object but the last carries a v3 position
// (the object version, the record's index, and the object's own position);
// the last carries the object's own position, the one the inner iterator
// gave the whole object. So the inner iterator moves past an object only
// once its last record is acked, and a restart inside an object reads the
// same version again and delivers the records after the acked index.
//
// Invariants:
//
//   - An object is decoded to its end before its first record is emitted. A
//     reader that fails stops the source with s3.reader.<format>_failed, the
//     record index and the byte offset, and nothing of that object is
//     emitted (invariant 6: never a partial object as if it were whole).
//   - Resuming from a v3 position never skips a record: the object version
//     is read again by version id (or ETag), and if it is gone the source
//     stops with s3.reader.object_changed (invariant 2).
//   - Deletes, and every object when the reader is the default (object, no
//     compression), pass through unchanged.
//   - Errors are sticky: after one, Next keeps returning it.
type ReaderIterator struct {
	cfg    reader.Config
	name   string
	bucket string
	client *s3.Client
	inner  objectSource
	log    *zerolog.Logger

	resume *position.ObjectCursor
	cur    *splitObject
	err    error
}

type splitObject struct {
	obj   Object
	dec   reader.Decoder
	total int
	next  int
}

// SplitPosition separates a v3 position into its object cursor and the
// object's own position, which is what the inner iterator resumes from. Any
// other position is returned as is with a nil cursor.
func SplitPosition(rp opencdc.Position) (*position.ObjectCursor, opencdc.Position, error) {
	if !position.IsCursor(rp) {
		return nil, rp, nil
	}
	c, err := position.ParseCursor(rp)
	if err != nil {
		return nil, nil, err
	}
	return &c, c.Object, nil
}

// ReaderName is the reader's name stored in a cursor.
func ReaderName(cfg reader.Config) string {
	return cfg.Format + "+" + cfg.Compression
}

// NewReaderIterator wraps inner. resume is the cursor of the position the
// source opened with (nil when the position was not inside an object); inner
// must have been opened with the cursor's object position.
func NewReaderIterator(cfg reader.Config, bucket string, client *s3.Client, inner objectSource, resume *position.ObjectCursor, log *zerolog.Logger) *ReaderIterator {
	if log == nil {
		nop := zerolog.Nop()
		log = &nop
	}
	return &ReaderIterator{cfg: cfg, name: ReaderName(cfg), bucket: bucket, client: client, inner: inner, resume: resume, log: log}
}

func (r *ReaderIterator) fail(err error) (opencdc.Record, error) {
	r.err = err
	return opencdc.Record{}, err
}

// HasNext reports whether a record may follow.
func (r *ReaderIterator) HasNext(ctx context.Context) bool {
	if r.err != nil || r.resume != nil || (r.cur != nil && r.cur.next < r.cur.total) {
		return true
	}
	return r.inner.HasNext(ctx)
}

// Next returns the next record.
func (r *ReaderIterator) Next(ctx context.Context) (opencdc.Record, error) {
	if r.err != nil {
		return opencdc.Record{}, r.err
	}
	if r.resume != nil {
		c := r.resume
		rec, done, err := r.startResume(ctx, *c)
		if err != nil {
			return r.fail(err)
		}
		r.resume = nil
		if done {
			return rec, nil
		}
	}
	for {
		if r.cur != nil {
			if r.cur.next < r.cur.total {
				rec, err := r.emit()
				if err != nil {
					return r.fail(err)
				}
				return rec, nil
			}
			r.cur = nil
		}
		// After an object with no records the caller's HasNext no longer
		// covers this read, and change capture would block until its next
		// poll; ask again.
		if !r.inner.HasNext(ctx) {
			return opencdc.Record{}, sdk.ErrBackoffRetry
		}
		o, err := r.inner.NextObject(ctx)
		if err != nil {
			// The inner iterator keeps its own errors sticky, and
			// sdk.ErrBackoffRetry is not an error.
			return opencdc.Record{}, err
		}
		if r.cfg.PassThrough() || o.Record.Operation == opencdc.OperationDelete {
			return o.Record, nil
		}
		if err := r.begin(o, o.Record.Payload.After.Bytes(), 0); err != nil {
			return r.fail(err)
		}
		if r.cur.total == 0 {
			r.log.Debug().Str("key_hash", logsafe.KeyHash([]byte(o.Key))).Str("version_id", o.VersionID).
				Msg("object holds no records")
			// Notification mode deletes a message only when every object it
			// names is handled; an object with no record has no ack to wait
			// for, so the inner iterator is told.
			if s, ok := r.inner.(emptyObjectSink); ok {
				s.EmptyObject(ctx, o)
			}
		}
	}
}

// begin decodes the whole object to count and check it, then prepares to
// emit its records from index from.
func (r *ReaderIterator) begin(o Object, body []byte, from uint64) error {
	// Invariant 6: the keys the reader adds never replace the object's own
	// metadata (S3 user metadata is copied into the record as is).
	for _, k := range []string{MetadataS3Key, MetadataReaderIndex, MetadataReaderRecords} {
		// guard: reader-metadata-no-overwrite tests=TestReader_MetadataConflictStops
		if _, ok := o.Record.Metadata[k]; ok {
			return fmt.Errorf("%w: the object with key hash %s has user metadata named %q, which the reader sets on every record it splits; rename that metadata or use reader.format object",
				ErrMetadataConflict, logsafe.KeyHash([]byte(o.Key)), k)
		}
	}
	n, err := reader.Count(r.cfg, body)
	// Invariant 6: an object a reader cannot decode to its end is never
	// emitted in part; the source stops with the reader's code.
	// guard: reader-decodes-whole-object-first tests=TestReader_PartialFailureEmitsNothing
	if err != nil {
		var re *reader.Error
		if errors.As(err, &re) {
			r.log.Error().Str("code", re.Code.Error()).Str("key_hash", logsafe.KeyHash([]byte(o.Key))).Str("version_id", o.VersionID).
				Int("record_index", re.Index).Int64("offset", re.Offset).Int64("compressed_offset", re.CompressedOffset).
				Msg("could not split an object into records; the source stops before emitting any of them")
		}
		return fmt.Errorf("%w (object with key hash %s, version id %q)", err, logsafe.KeyHash([]byte(o.Key)), o.VersionID)
	}
	// Invariant 2: a cursor past the object's last record would resume
	// after records that were never delivered; refuse it.
	// guard: cursor-inside-object tests=TestReader_CursorOutOfRange
	if from > 0 && from >= uint64(n) { //nolint:gosec // n is a count, never negative
		return fmt.Errorf("%w: the position says record %d of the object with key hash %s was delivered, but the object holds %d records; reset the pipeline's position",
			ErrCursorOutOfRange, from-1, logsafe.KeyHash([]byte(o.Key)), n)
	}
	dec := reader.Open(r.cfg, body)
	for i := uint64(0); i < from; i++ {
		if _, err := dec.Next(); err != nil {
			return fmt.Errorf("could not skip to record %d of the object with key hash %s: %w", from, logsafe.KeyHash([]byte(o.Key)), err)
		}
	}
	r.cur = &splitObject{obj: o, dec: dec, total: n, next: int(from)} //nolint:gosec // from < n, an int
	return nil
}

// emit returns the next record of the current object.
func (r *ReaderIterator) emit() (opencdc.Record, error) {
	cur := r.cur
	data, err := cur.dec.Next()
	if err != nil {
		// The object decoded to its end in begin, and decoding is
		// deterministic; failing here is a bug, and stopping is safe.
		return opencdc.Record{}, fmt.Errorf("an object that decoded before failed on the second pass: %w", err)
	}
	i := cur.next
	cur.next++
	base := cur.obj.Record
	// Invariant 2: only the object's last record carries the object's own
	// position, so the inner iterator moves past the object only when all of
	// its records are acked. The others carry a cursor inside the object.
	pos := base.Position
	// guard: last-record-carries-object-position tests=TestReader_PositionsResumeInsideObject
	if i < cur.total-1 {
		op, err := cursorOp(base.Operation)
		if err != nil {
			return opencdc.Record{}, err
		}
		pos, err = position.ObjectCursor{
			Key: cur.obj.Key, VersionID: cur.obj.VersionID, ETag: cur.obj.ETag, Modified: cur.obj.Modified,
			Op: op, Reader: r.name, Index: uint64(i), Object: base.Position, //nolint:gosec // i >= 0
		}.ToRecordPosition()
		if err != nil {
			return opencdc.Record{}, fmt.Errorf("could not encode the position inside the object with key hash %s: %w", logsafe.KeyHash([]byte(cur.obj.Key)), err)
		}
	}
	meta := make(opencdc.Metadata, len(base.Metadata)+3)
	for k, v := range base.Metadata {
		meta[k] = v
	}
	meta[MetadataS3Key] = cur.obj.Key
	meta[MetadataReaderIndex] = strconv.Itoa(i)
	meta[MetadataReaderRecords] = strconv.Itoa(cur.total)
	key := opencdc.RawData(cur.obj.Key + "#" + strconv.Itoa(i))
	payload := opencdc.RawData(data)
	switch base.Operation {
	case opencdc.OperationSnapshot:
		return sdk.Util.Source.NewRecordSnapshot(pos, meta, key, payload), nil
	case opencdc.OperationUpdate:
		return sdk.Util.Source.NewRecordUpdate(pos, meta, key, nil, payload), nil
	default:
		return sdk.Util.Source.NewRecordCreate(pos, meta, key, payload), nil
	}
}

func cursorOp(op opencdc.Operation) (byte, error) {
	switch op {
	case opencdc.OperationSnapshot:
		return position.OpSnapshot, nil
	case opencdc.OperationCreate:
		return position.OpCreate, nil
	case opencdc.OperationUpdate:
		return position.OpUpdate, nil
	}
	return 0, fmt.Errorf("cannot split a record with operation %s", op)
}

// startResume reads the object of cursor c again and prepares the records
// after c.Index. done is true when rec is to be returned as is: the reader
// changed to the pass-through default, so the whole object is one record.
func (r *ReaderIterator) startResume(ctx context.Context, c position.ObjectCursor) (rec opencdc.Record, done bool, err error) {
	o, body, err := r.fetchCursorObject(ctx, c)
	if err != nil {
		return opencdc.Record{}, false, err
	}
	from := c.Index + 1
	if c.Reader != r.name {
		// The records already delivered came from another reader, so the
		// index means nothing here: deliver the whole object again with the
		// configured reader (duplicates, never a skip).
		r.log.Warn().Str("code", "s3.reader.changed_mid_object").Str("key_hash", logsafe.KeyHash([]byte(c.Key))).
			Str("from_reader", c.Reader).Str("to_reader", r.name).
			Msg("the reader configuration changed while the pipeline was inside an object; the whole object is delivered again with the new reader")
		from = 0
		if r.cfg.PassThrough() {
			return o.Record, true, nil
		}
	}
	if err := r.begin(o, body, from); err != nil {
		return opencdc.Record{}, false, err
	}
	return opencdc.Record{}, false, nil
}

// fetchCursorObject reads the exact object version a cursor names: by
// version id in a versioned bucket, otherwise with If-Match on the ETag and
// the same Last-Modified second (as change capture's fetch does).
func (r *ReaderIterator) fetchCursorObject(ctx context.Context, c position.ObjectCursor) (Object, []byte, error) {
	in := &s3.GetObjectInput{Bucket: aws.String(r.bucket), Key: aws.String(c.Key)}
	if c.VersionID != "" && c.VersionID != nullVersionID {
		in.VersionId = aws.String(c.VersionID)
	} else {
		in.IfMatch = aws.String(c.ETag)
	}
	out, err := r.client.GetObject(ctx, in)
	// Invariant 2: the rest of an object that can no longer be read is never
	// skipped; the source stops with a code that names the fix.
	if err != nil {
		// guard: resume-object-gone-stops tests=TestReader_ResumeObjectGoneStops
		if isGone(err) {
			return Object{}, nil, fmt.Errorf("%w: the pipeline stopped inside the object with key hash %s (version id %q), and that version is now deleted or overwritten, so its remaining records cannot be read; "+
				"restore that version, or reset the pipeline's position (objects are delivered again)", ErrObjectChanged, logsafe.KeyHash([]byte(c.Key)), c.VersionID)
		}
		return Object{}, nil, fmt.Errorf("could not fetch S3 object (key hash %s) to resume inside it: %w", logsafe.KeyHash([]byte(c.Key)), err)
	}
	defer out.Body.Close()
	if in.VersionId == nil && (out.LastModified == nil || out.LastModified.Unix() != c.Modified.Unix()) {
		return Object{}, nil, fmt.Errorf("%w: the pipeline stopped inside the object with key hash %s, and it was overwritten since; its remaining records cannot be read; reset the pipeline's position (objects are delivered again)",
			ErrObjectChanged, logsafe.KeyHash([]byte(c.Key)))
	}
	body, err := io.ReadAll(out.Body)
	if err != nil {
		return Object{}, nil, fmt.Errorf("could not read S3 object (key hash %s) to resume inside it: %w", logsafe.KeyHash([]byte(c.Key)), err)
	}
	meta := opencdc.Metadata{MetadataS3HeaderPrefix + MetadataContentType: aws.ToString(out.ContentType)}
	for k, v := range out.Metadata {
		meta[k] = v
	}
	var rec opencdc.Record
	key := opencdc.RawData(c.Key)
	switch c.Op {
	case position.OpSnapshot:
		rec = sdk.Util.Source.NewRecordSnapshot(c.Object, meta, key, opencdc.RawData(body))
	case position.OpUpdate:
		rec = sdk.Util.Source.NewRecordUpdate(c.Object, meta, key, nil, opencdc.RawData(body))
	default:
		rec = sdk.Util.Source.NewRecordCreate(c.Object, meta, key, opencdc.RawData(body))
	}
	return Object{Record: rec, Key: c.Key, VersionID: c.VersionID, ETag: c.ETag, Modified: c.Modified}, body, nil
}

// Stop stops the inner iterator.
func (r *ReaderIterator) Stop() { r.inner.Stop() }
