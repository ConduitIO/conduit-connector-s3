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
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/internal/logsafe"
	"github.com/conduitio/conduit-connector-s3/source/notify"
	"github.com/conduitio/conduit-connector-s3/source/position"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/rs/zerolog"
)

// Stable error codes of notification intake.
var (
	// ErrObjectMissing: a notified object version is gone when read. The
	// source stops; the object is never skipped.
	ErrObjectMissing = errors.New("s3.notification.object_missing")
	// ErrObjectOverwritten: in an unversioned bucket declared immutable
	// (notifications.objectsImmutable), a notified object was overwritten
	// before it was read, so its notified bytes are gone.
	ErrObjectOverwritten = errors.New("s3.notification.object_overwritten")
	// ErrSetLimit: the delivered set would pass reconcile.maxTracked.
	ErrSetLimit = errors.New("s3.reconcile.set_limit")
	// ErrForeignObject: a message names an object outside the source's
	// bucket or prefix. The queue is shared with another consumer or
	// misrouted; deleting the message could drop another pipeline's
	// notification, so the source stops and keeps it.
	ErrForeignObject = errors.New("s3.notification.foreign_object")
)

// maxVisibility is SQS's cap on a message's total visibility, counted from
// its first receive (premise N4: the time already spent counts).
const maxVisibility = 12 * time.Hour

// visibilitySafety is kept off the cap when extending, so an extension
// computed from a slightly stale clock is not refused.
const visibilitySafety = time.Minute

// SQSAPI is the part of the SQS client intake uses.
type SQSAPI interface {
	notify.QueueAPI
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, opts ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
	ChangeMessageVisibility(ctx context.Context, in *sqs.ChangeMessageVisibilityInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error)
}

// NotificationConfig configures a NotificationIterator.
type NotificationConfig struct {
	Bucket, Prefix   string
	Queues           []string // the queue, then the redrive queue if any
	Envelope         string
	Visibility       time.Duration // per receive and per extension
	ObjectsImmutable bool
	MaxTracked       int
	// RetentionAtRisk is the queue's retention period / 2 (0: no alert).
	RetentionAtRisk time.Duration
	// Verify re-runs the queue and routing checks; it runs every
	// VerifyInterval and its error stops the iterator.
	Verify         func(ctx context.Context) error
	VerifyInterval time.Duration
	// Snapshot configures the initial snapshot.
	Snapshot SnapshotConfig
	// Reconcile runs reconciliation passes; nil turns them off
	// (notifications.reconcile none, an explicit unsafe opt-in).
	Reconcile *ReconcileConfig
	Now       func() time.Time
}

// inflight is one received message whose objects are not all acked yet.
type inflight struct {
	queue        string
	handle       string
	firstReceive time.Time
	count        int    // objects the message names for this source
	read         int    // objects read so far, in index order
	empty        []bool // objects that turned out to yield no record
	acked        int    // the highest object index acked, -1 before any
}

// done reports whether every object of the message is durably handled:
// every object is read, and every object after the highest acked one
// yields no record. Acks are ordered, so the ack of object i covers every
// record of the objects before it; an object with no record has nothing to
// ack.
func (f *inflight) done() bool {
	if f.read < f.count {
		return false
	}
	for i := f.count - 1; i > f.acked; i-- {
		if !f.empty[i] {
			return false
		}
	}
	return true
}

type pendingObject struct {
	origin byte // position.OriginMessage or position.OriginReconcile
	msgID  string
	index  int
	ev     notify.Event
	// advanceTo, on the last object of a reconciliation pass, is the
	// pass's target: its record is the first to carry it as W.
	advanceTo *time.Time
}

// NotificationIterator delivers the objects S3 event notifications name,
// after the initial snapshot.
//
// The ack rule (design 1b): a message is deleted only after every record of
// every object it names is acked. Acks arrive in order, so the ack of the
// final record of the message's last object (the plain v4 position with the
// last object index; earlier records of a split object carry v3 cursors)
// means all of them are acked.
//
// Receipt handles. A message whose visibility runs out is received again
// with a new handle (premise N4), and a stale handle still deletes it (N4).
// With one consumer per queue (a documented assumption), the source is the
// only receiver, so a re-received message is one it already holds: it keeps
// the newest handle and does not read the objects again. A delete with any
// handle happens only after the final ack, when every object the message
// names is durably handled, so it cannot drop work that is still in flight.
// Two guards keep it so inside the process: an ack for a message this
// iterator did not receive deletes nothing, and nothing is deleted after
// Stop.
type NotificationIterator struct {
	cfg  NotificationConfig
	sqs  SQSAPI
	s3   *s3.Client
	log  *zerolog.Logger
	snap *SnapshotIterator
	// run is this iterator's nonce, written into every message-origin
	// position; an ack carrying another run's nonce deletes nothing.
	run uint64

	// state: W, the last receive, the delivered set (only the Next path
	// changes it)
	w           time.Time
	lastReceive time.Time
	delivered   []position.Delivered
	inD         map[position.Hash]struct{}

	pending    []pendingObject
	nextQueue  int
	lastVerify time.Time
	lastAtRisk time.Time
	lastPass   time.Time
	err        error

	mu       sync.Mutex // guards inflight and stopped (Ack and the extender run concurrently)
	inflight map[string]*inflight
	stopped  bool
	stop     chan struct{}
	done     chan struct{}
}

// NewNotificationIterator starts from state: a snapshot-phase state runs
// (or continues) the snapshot; a watching state watches the queue.
func NewNotificationIterator(cfg NotificationConfig, sqsc SQSAPI, s3c *s3.Client, state position.NotificationV4, log *zerolog.Logger) *NotificationIterator {
	if log == nil {
		nop := zerolog.Nop()
		log = &nop
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Visibility <= 0 {
		cfg.Visibility = 5 * time.Minute
	}
	n := &NotificationIterator{cfg: cfg, sqs: sqsc, s3: s3c, log: log, inflight: map[string]*inflight{},
		inD: map[position.Hash]struct{}{}, stop: make(chan struct{}), done: make(chan struct{}), lastVerify: cfg.Now(), run: newRun()}
	if state.Snapshot != nil {
		var resume *position.SnapshotV2
		if !state.Snapshot.Cut.IsZero() {
			s := *state.Snapshot
			resume = &s
		}
		n.snap = NewSnapshotIterator(cfg.Snapshot, s3c, resume, log)
	} else {
		n.w, n.lastReceive = state.W, state.LastReceive
		for _, d := range state.Delivered {
			n.addDelivered(d)
		}
	}
	go n.extend()
	return n
}

// newRun returns a random non-zero run nonce.
func newRun() uint64 {
	var b [8]byte
	for {
		if _, err := rand.Read(b[:]); err != nil {
			panic(fmt.Sprintf("crypto/rand failed: %v", err)) // never fails on supported platforms
		}
		if r := binary.BigEndian.Uint64(b[:]); r != 0 {
			return r
		}
	}
}

func (n *NotificationIterator) addDelivered(d position.Delivered) {
	if _, ok := n.inD[d.Hash]; ok {
		return
	}
	n.inD[d.Hash] = struct{}{}
	n.delivered = append(n.delivered, d)
}

func (n *NotificationIterator) fail(err error) error {
	n.err = err
	return err
}

// HasNext reports whether a record may follow, receiving from the queue
// when nothing is pending. A failure is reported by NextObject.
func (n *NotificationIterator) HasNext(ctx context.Context) bool {
	if n.err != nil {
		return true
	}
	if n.snap != nil {
		if n.snap.HasNext(ctx) {
			return true
		}
		n.endSnapshot()
	}
	if len(n.pending) > 0 {
		return true
	}
	if err := n.periodic(ctx); err != nil {
		_ = n.fail(err)
		return true
	}
	if n.passDue() {
		if err := n.pass(ctx); err != nil {
			_ = n.fail(err)
			return true
		}
		if len(n.pending) > 0 {
			return true
		}
	}
	if err := n.receive(ctx); err != nil {
		_ = n.fail(err)
		return true
	}
	return len(n.pending) > 0
}

// endSnapshot starts watching from the snapshot's cut: every settled object
// at or below it was delivered, except the completed objects of uploads
// tracked at the start, which are stamped with their initiation time.
func (n *NotificationIterator) endSnapshot() {
	cut, tracked := n.snap.Cut()
	w := cut
	for _, u := range tracked {
		if u.Initiated.Before(w) {
			w = u.Initiated
		}
	}
	n.w = w.UTC().Truncate(time.Millisecond)
	n.snap = nil
}

func (n *NotificationIterator) periodic(ctx context.Context) error {
	if n.cfg.Verify == nil || n.cfg.VerifyInterval <= 0 || n.cfg.Now().Sub(n.lastVerify) < n.cfg.VerifyInterval {
		return nil
	}
	n.lastVerify = n.cfg.Now()
	return n.cfg.Verify(ctx)
}

// receive takes one batch from the next queue (the queue, then the redrive
// queue, in turn).
func (n *NotificationIterator) receive(ctx context.Context) error {
	q := n.cfg.Queues[n.nextQueue%len(n.cfg.Queues)]
	n.nextQueue++
	out, err := n.sqs.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl: aws.String(q), MaxNumberOfMessages: 10, WaitTimeSeconds: 1,
		VisibilityTimeout: int32(n.cfg.Visibility / time.Second), //nolint:gosec // minutes, far below MaxInt32
		MessageSystemAttributeNames: []sqstypes.MessageSystemAttributeName{
			sqstypes.MessageSystemAttributeNameSentTimestamp, sqstypes.MessageSystemAttributeNameApproximateFirstReceiveTimestamp,
		},
	})
	if err != nil {
		return fmt.Errorf("could not receive from the queue: %w", err)
	}
	n.lastReceive = n.cfg.Now().UTC().Truncate(time.Millisecond)
	var oldest time.Time
	for _, m := range out.Messages {
		if t := msAttr(m.Attributes, sqstypes.MessageSystemAttributeNameSentTimestamp); !t.IsZero() && (oldest.IsZero() || t.Before(oldest)) {
			oldest = t
		}
		if err := n.accept(ctx, q, m); err != nil {
			return err
		}
	}
	n.alertRetention(oldest)
	return nil
}

func msAttr(a map[string]string, name sqstypes.MessageSystemAttributeName) time.Time {
	ms, err := strconv.ParseInt(a[string(name)], 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

// alertRetention warns when the oldest message seen is older than half the
// retention period. It is a lower bound on the queue's oldest message (only
// received messages are seen, design #3804), and an alert, not a stop.
func (n *NotificationIterator) alertRetention(oldest time.Time) {
	if oldest.IsZero() || n.cfg.RetentionAtRisk <= 0 {
		return
	}
	age := n.cfg.Now().Sub(oldest)
	if age > n.cfg.RetentionAtRisk && n.cfg.Now().Sub(n.lastAtRisk) > time.Minute {
		n.lastAtRisk = n.cfg.Now()
		n.log.Warn().Str("code", notify.CodeRetentionAtRisk).Dur("oldest_seen_age", age).Dur("half_retention", n.cfg.RetentionAtRisk).
			Msg("the oldest notification received is older than half the queue's retention period (a lower bound on the queue's oldest message): the source is falling behind, and messages may expire before they are read")
	}
}

// accept takes one received message.
func (n *NotificationIterator) accept(ctx context.Context, q string, m sqstypes.Message) error {
	id, handle := aws.ToString(m.MessageId), aws.ToString(m.ReceiptHandle)
	n.mu.Lock()
	if f, ok := n.inflight[id]; ok {
		// Received again while we still hold it (its visibility ran out):
		// keep the newest handle, read nothing again.
		f.handle, f.queue = handle, q
		n.mu.Unlock()
		n.log.Debug().Str("message_id", id).Msg("a notification was received again while in flight; the newest receipt handle replaces the old one")
		return nil
	}
	n.mu.Unlock()
	msg, err := notify.Parse(n.cfg.Envelope, aws.ToString(m.Body))
	if err != nil {
		// The message stays in the queue: no source-side DLQ exists.
		return fmt.Errorf("%w (message id %s)", err, id)
	}
	if msg.Test {
		return n.deleteNow(ctx, q, handle, id, "an S3 test event names no object")
	}
	var objs []pendingObject
	for _, ev := range msg.Events {
		if config.IsProbeKey(ev.Key) {
			continue // the route check's own probe object
		}
		// Invariant 3: one consumer per queue. A notification for an object
		// outside this source's bucket or prefix belongs to someone else (a
		// shared or misrouted queue); deleting it would drop it for its
		// owner, so the source stops and the message stays.
		// guard: foreign-object-stops tests=TestNotification_ForeignObjectStops
		if ev.Bucket != n.cfg.Bucket || !hasPrefix(ev.Key, n.cfg.Prefix) {
			return fmt.Errorf("%w: message id %s names an object (key hash %s) outside bucket %q and prefix %q; the queue must carry this source's notifications only, and no other consumer may read it",
				ErrForeignObject, id, logsafe.KeyHash([]byte(ev.Key)), n.cfg.Bucket, n.cfg.Prefix)
		}
		h := position.DeliveredHash(ev.Key, ev.VersionID)
		if _, dup := n.inD[h]; dup {
			continue // delivered already (a duplicate notification)
		}
		if t := n.cfg.Reconcile; t != nil && t.Template != nil && ev.Kind == notify.Created {
			// The message stays: the source stops before reading it.
			if err := t.Template.Check(ev.Key, ev.EventTime, t.Tolerance); err != nil {
				return fmt.Errorf("%w (message id %s, key hash %s)", err, id, logsafe.KeyHash([]byte(ev.Key)))
			}
		}
		objs = append(objs, pendingObject{origin: position.OriginMessage, msgID: id, index: len(objs), ev: ev})
	}
	if len(objs) == 0 {
		// Every object it names was delivered by an earlier record (or is
		// not this source's): that record's own message or position covers
		// it, so this message carries nothing.
		return n.deleteNow(ctx, q, handle, id, "every object it names is delivered already")
	}
	n.mu.Lock()
	n.inflight[id] = &inflight{queue: q, handle: handle, firstReceive: firstReceive(m, n.cfg.Now()), count: len(objs), empty: make([]bool, len(objs)), acked: -1}
	n.mu.Unlock()
	n.pending = append(n.pending, objs...)
	return nil
}

func hasPrefix(key, prefix string) bool {
	return len(key) >= len(prefix) && key[:len(prefix)] == prefix
}

func firstReceive(m sqstypes.Message, now time.Time) time.Time {
	if t := msAttr(m.Attributes, sqstypes.MessageSystemAttributeNameApproximateFirstReceiveTimestamp); !t.IsZero() {
		return t
	}
	return now
}

func (n *NotificationIterator) deleteNow(ctx context.Context, q, handle, id, why string) error {
	if _, err := n.sqs.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(q), ReceiptHandle: aws.String(handle)}); err != nil {
		return fmt.Errorf("could not delete message id %s (%s): %w", id, why, err)
	}
	n.log.Debug().Str("message_id", id).Msg("deleted a notification with no object to deliver: " + why)
	return nil
}

// NextObject returns the next record: from the snapshot, then one per
// notified object.
func (n *NotificationIterator) NextObject(ctx context.Context) (Object, error) {
	if n.err != nil {
		return Object{}, n.err
	}
	if n.snap != nil {
		o, err := n.snap.NextObject(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			n.endSnapshot()
			return Object{}, sdk.ErrBackoffRetry
		}
		if err != nil {
			return Object{}, n.fail(err)
		}
		// Re-encode the snapshot position as notification mode's snapshot
		// phase, so a restart continues the snapshot in this mode.
		p, err := position.ParseV2(o.Record.Position)
		if err != nil || p.Snapshot == nil {
			return Object{}, n.fail(fmt.Errorf("snapshot record without a snapshot position: %w", err))
		}
		pos, err := position.NotificationV4{Snapshot: p.Snapshot}.ToRecordPosition()
		if err != nil {
			return Object{}, n.fail(err)
		}
		o.Record.Position = pos
		return o, nil
	}
	if len(n.pending) == 0 {
		return Object{}, sdk.ErrBackoffRetry
	}
	p := n.pending[0]
	o, err := n.read(ctx, p)
	if err != nil {
		return Object{}, n.fail(err)
	}
	n.pending = n.pending[1:]
	n.mu.Lock()
	if f, ok := n.inflight[p.msgID]; ok {
		f.read++
	}
	n.mu.Unlock()
	return o, nil
}

// read fetches the notified object version and builds its record.
func (n *NotificationIterator) read(ctx context.Context, p pendingObject) (Object, error) {
	ev := p.ev
	meta := opencdc.Metadata{}
	var body []byte
	modified := ev.EventTime
	if ev.Kind == notify.Created {
		in := &s3.GetObjectInput{Bucket: aws.String(n.cfg.Bucket), Key: aws.String(ev.Key)}
		if ev.VersionID != "" && ev.VersionID != nullVersionID {
			in.VersionId = aws.String(ev.VersionID)
		} else {
			in.IfMatch = aws.String(ev.ETag)
		}
		out, err := n.s3.GetObject(ctx, in)
		if err != nil {
			// Invariant 3: a notified object that cannot be read is never
			// skipped; the source stops and the message stays.
			// guard: notified-object-never-skipped tests=TestNotification_ObjectMissingStops
			if isGone(err) {
				code := ErrObjectMissing
				if in.IfMatch != nil && isPreconditionFailed(err) {
					code = ErrObjectOverwritten
				}
				return Object{}, fmt.Errorf("%w: the notified object with key hash %s (version id %q) cannot be read; restore it, or reset the pipeline's position",
					code, logsafe.KeyHash([]byte(ev.Key)), ev.VersionID)
			}
			return Object{}, fmt.Errorf("could not fetch the notified object with key hash %s: %w", logsafe.KeyHash([]byte(ev.Key)), err)
		}
		defer out.Body.Close()
		body, err = io.ReadAll(out.Body)
		if err != nil {
			return Object{}, fmt.Errorf("could not read the notified object with key hash %s: %w", logsafe.KeyHash([]byte(ev.Key)), err)
		}
		meta[MetadataS3HeaderPrefix+MetadataContentType] = aws.ToString(out.ContentType)
		for k, v := range out.Metadata {
			meta[k] = v
		}
		if out.LastModified != nil {
			modified = *out.LastModified
		}
	}
	h := position.DeliveredHash(ev.Key, ev.VersionID)
	if _, dup := n.inD[h]; !dup && len(n.delivered) >= n.cfg.MaxTracked {
		return Object{}, fmt.Errorf("%w: the delivered set holds %d object versions, reconcile.maxTracked", ErrSetLimit, len(n.delivered))
	}
	n.addDelivered(position.Delivered{Modified: modified.UTC().Truncate(time.Millisecond), Hash: h})
	if p.advanceTo != nil {
		// The last record of a pass carries the pass's target as W. Acks
		// are ordered, so this position is committed only after every
		// record of the pass is acked; a crash before that restarts from a
		// position with the old W, and the pass repeats.
		if err := n.advance(*p.advanceTo); err != nil {
			return Object{}, err
		}
	}
	var run uint64
	if p.origin == position.OriginMessage {
		run = n.run
	}
	pos, err := position.NotificationV4{
		W: n.w, LastReceive: n.lastReceive, Origin: p.origin, Run: run, MessageID: p.msgID,
		ObjectIndex: uint64(p.index), Delivered: n.delivered, //nolint:gosec // an index, never negative
	}.ToRecordPosition()
	if err != nil {
		return Object{}, fmt.Errorf("could not encode the position: %w", err)
	}
	key := opencdc.RawData(ev.Key)
	var rec opencdc.Record
	if ev.Kind == notify.Created {
		rec = sdk.Util.Source.NewRecordCreate(pos, meta, key, opencdc.RawData(body))
	} else {
		rec = sdk.Util.Source.NewRecordDelete(pos, meta, key, nil)
	}
	return Object{Record: rec, Key: ev.Key, VersionID: ev.VersionID, ETag: ev.ETag, Modified: modified}, nil
}

// Ack deletes a message once the final record of its last object is acked.
// Acks come in order, so that ack means every earlier record is acked too.
func (n *NotificationIterator) Ack(ctx context.Context, p opencdc.Position) error {
	if position.IsCursor(p) {
		return nil // a record before the last one of its object
	}
	if !position.IsNotification(p) {
		return nil
	}
	st, err := position.ParseNotification(p)
	if err != nil {
		return err
	}
	if st.Origin != position.OriginMessage {
		return nil
	}
	// Invariant 1: only a record this run emitted can delete. A record
	// from an earlier run names the same message id, but this run may have
	// received the message again and still have its objects in flight.
	// guard: ack-from-own-run-only tests=TestNotification_AckFromEarlierRunDeletesNothing
	if st.Run != n.run {
		return nil
	}
	n.mu.Lock()
	f, ok := n.inflight[st.MessageID]
	// Only a message this iterator holds can be deleted. An ack after Stop
	// (which forgets every message) deletes nothing: the message is received
	// again and its objects delivered again, a duplicate, never a delete of
	// work in flight.
	if !ok {
		n.mu.Unlock()
		return nil
	}
	if i := int(st.ObjectIndex); i > f.acked { //nolint:gosec // an index below count
		f.acked = i
	}
	n.mu.Unlock()
	n.deleteIfDone(ctx, st.MessageID)
	return nil
}

// EmptyObject records that the reader split o into no record. Such an
// object is handled as soon as it is read: with nothing to ack, it would
// otherwise hold its message forever (and redeliver the message's other
// objects every time it reappeared).
func (n *NotificationIterator) EmptyObject(ctx context.Context, o Object) {
	if !position.IsNotification(o.Record.Position) {
		return
	}
	st, err := position.ParseNotification(o.Record.Position)
	if err != nil || st.Origin != position.OriginMessage || st.Run != n.run {
		return
	}
	n.mu.Lock()
	f, ok := n.inflight[st.MessageID]
	if !ok || int(st.ObjectIndex) >= f.count { //nolint:gosec // an index
		n.mu.Unlock()
		return
	}
	// Invariant 1: an object with no record is done once read; the message
	// is deleted when every object with records is acked.
	// guard: empty-object-counts-as-done tests=TestNotification_EmptyObjects
	f.empty[st.ObjectIndex] = true
	n.mu.Unlock()
	n.deleteIfDone(ctx, st.MessageID)
}

// deleteIfDone deletes the message id once every object it names is
// durably handled (inflight.done).
func (n *NotificationIterator) deleteIfDone(ctx context.Context, id string) {
	n.mu.Lock()
	f, ok := n.inflight[id]
	// Invariant 1: delete only after every record of every object the
	// message names is acked.
	// guard: delete-after-final-ack tests=TestNotification_DeletedOnlyAfterFinalAck
	if !ok || !f.done() {
		n.mu.Unlock()
		return
	}
	delete(n.inflight, id)
	q, handle := f.queue, f.handle
	n.mu.Unlock()
	if _, err := n.sqs.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: aws.String(q), ReceiptHandle: aws.String(handle)}); err != nil {
		// Its objects are acked, so a failed delete only means the message
		// comes again: its objects are delivered again (duplicates).
		n.log.Warn().Err(err).Str("message_id", id).Msg("could not delete a notification whose objects are all handled; it will be received and delivered again")
	}
}

// extend keeps in-flight messages invisible, within SQS's cap of 12 hours
// from the first receive, of which the time already spent counts (N4).
func (n *NotificationIterator) extend() {
	defer close(n.done)
	// The extension calls end with Stop. Stop waits for this goroutine, and
	// the SDK's Teardown waits for Stop, so a call that outlived the stop (an
	// unreachable SQS endpoint) would keep Teardown from returning.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// guard: extend-ctx-ends-on-stop tests=TestNotification_StopEndsAHungVisibilityExtension
	n.cancelOnStop(ctx, cancel)
	t := time.NewTicker(n.cfg.Visibility / 2)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
		}
		n.mu.Lock()
		type ext struct {
			id, q, h string
			secs     int32
		}
		var todo []ext
		now := n.cfg.Now()
		for id, f := range n.inflight {
			if s := visibilityFor(now, f.firstReceive, n.cfg.Visibility); s > 0 {
				todo = append(todo, ext{id, f.queue, f.handle, s})
			}
		}
		n.mu.Unlock()
		for _, e := range todo {
			if _, err := n.sqs.ChangeMessageVisibility(ctx, &sqs.ChangeMessageVisibilityInput{
				QueueUrl: aws.String(e.q), ReceiptHandle: aws.String(e.h), VisibilityTimeout: e.secs,
			}); err != nil {
				n.log.Debug().Err(err).Str("message_id", e.id).Msg("could not extend a notification's visibility; if it reappears it is recognized and not read again")
			}
		}
	}
}

// cancelOnStop cancels the extender's calls when Stop closes n.stop.
func (n *NotificationIterator) cancelOnStop(ctx context.Context, cancel context.CancelFunc) {
	go func() {
		select {
		case <-n.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
}

// visibilityFor is the next extension in seconds: want, cut to what is left
// of the 12-hour cap since firstReceive (less a safety margin); 0 when
// nothing is left (the message will reappear and is recognized by id).
func visibilityFor(now, firstReceive time.Time, want time.Duration) int32 {
	left := maxVisibility - now.Sub(firstReceive) - visibilitySafety
	if left < want {
		want = left
	}
	if want < time.Second {
		return 0
	}
	return int32(want / time.Second) //nolint:gosec // at most 12 hours
}

// Stop ends the extender and turns Ack into a no-op: a stopped iterator
// deletes nothing.
func (n *NotificationIterator) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	// A stopped iterator deletes nothing: forgetting its messages turns
	// every later Ack into a no-op (another run may hold them by then).
	// guard: stop-forgets-messages tests=TestNotification_AckOfUnknownMessageDeletesNothing
	n.inflight = map[string]*inflight{}
	n.mu.Unlock()
	close(n.stop)
	<-n.done
}

func isPreconditionFailed(err error) bool {
	var re *smithyhttp.ResponseError
	return errors.As(err, &re) && re.HTTPStatusCode() == http.StatusPreconditionFailed
}

// Next is NextObject's record.
func (n *NotificationIterator) Next(ctx context.Context) (opencdc.Record, error) {
	o, err := n.NextObject(ctx)
	return o.Record, err
}
