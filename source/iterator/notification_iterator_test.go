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
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/source/notify"
	"github.com/conduitio/conduit-connector-s3/source/position"
	"github.com/conduitio/conduit-connector-s3/source/reader"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// fakeSQS is one standard queue that behaves as premise N4 found on AWS:
// every receive issues a new receipt handle, any handle ever issued for a
// message still deletes it (a stale one too), and a visibility change past
// 12 hours from the first receive, counting the time already spent, is
// refused.
type fakeSQS struct {
	mu      sync.Mutex
	now     func() time.Time
	msgs    []*fakeMsg
	seq     int
	deletes []string // handles used, in order
	changes []int32  // visibility seconds requested
	refused int      // visibility changes refused at the cap
}

type fakeMsg struct {
	id, body     string
	sent         time.Time
	firstReceive time.Time
	visibleAt    time.Time
	handles      []string
	deleted      bool
}

func (f *fakeSQS) send(body string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	id := fmt.Sprintf("m%03d", f.seq)
	f.msgs = append(f.msgs, &fakeMsg{id: id, body: body, sent: f.now()})
	return id
}

func (f *fakeSQS) GetQueueAttributes(context.Context, *sqs.GetQueueAttributesInput, ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	return &sqs.GetQueueAttributesOutput{Attributes: map[string]string{"QueueArn": "arn:q", "MessageRetentionPeriod": "345600"}}, nil
}

func (f *fakeSQS) ReceiveMessage(_ context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := f.now()
	var out []sqstypes.Message
	for _, m := range f.msgs {
		if m.deleted || now.Before(m.visibleAt) || len(out) >= int(in.MaxNumberOfMessages) {
			continue
		}
		if m.firstReceive.IsZero() {
			m.firstReceive = now
		}
		m.visibleAt = now.Add(time.Duration(in.VisibilityTimeout) * time.Second)
		h := fmt.Sprintf("%s-h%d", m.id, len(m.handles)+1)
		m.handles = append(m.handles, h)
		out = append(out, sqstypes.Message{MessageId: aws.String(m.id), ReceiptHandle: aws.String(h), Body: aws.String(m.body),
			Attributes: map[string]string{
				"SentTimestamp":                    strconv.FormatInt(m.sent.UnixMilli(), 10),
				"ApproximateFirstReceiveTimestamp": strconv.FormatInt(m.firstReceive.UnixMilli(), 10),
			}})
	}
	return &sqs.ReceiveMessageOutput{Messages: out}, nil
}

func (f *fakeSQS) byHandle(h string) *fakeMsg {
	for _, m := range f.msgs {
		for _, x := range m.handles {
			if x == h {
				return m
			}
		}
	}
	return nil
}

func (f *fakeSQS) DeleteMessage(_ context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	h := aws.ToString(in.ReceiptHandle)
	f.deletes = append(f.deletes, h)
	if m := f.byHandle(h); m != nil {
		m.deleted = true // a stale handle deletes too (N4)
	}
	return &sqs.DeleteMessageOutput{}, nil
}

func (f *fakeSQS) ChangeMessageVisibility(_ context.Context, in *sqs.ChangeMessageVisibilityInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.byHandle(aws.ToString(in.ReceiptHandle))
	if m == nil {
		return nil, &smithy.GenericAPIError{Code: "ReceiptHandleIsInvalid"}
	}
	f.changes = append(f.changes, in.VisibilityTimeout)
	now := f.now()
	if now.Sub(m.firstReceive)+time.Duration(in.VisibilityTimeout)*time.Second > 12*time.Hour {
		f.refused++
		return nil, &smithy.GenericAPIError{Code: "InvalidParameterValue", Message: "Total VisibilityTimeout for the message is beyond the limit [43200 seconds]."}
	}
	m.visibleAt = now.Add(time.Duration(in.VisibilityTimeout) * time.Second)
	return &sqs.ChangeMessageVisibilityOutput{}, nil
}

func (f *fakeSQS) live() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, m := range f.msgs {
		if !m.deleted {
			n++
		}
	}
	return n
}

// s3Event builds a direct S3 event body naming the given versions.
func s3Event(bucket string, vs ...*mVersion) string {
	var recs []string
	for _, v := range vs {
		key := strings.SplitN(v.body, "#", 2)[0]
		recs = append(recs, fmt.Sprintf(`{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","eventTime":%q,"s3":{"bucket":{"name":%q},"object":{"key":%q,"eTag":%q,"versionId":%q,"sequencer":"00"}}}`,
			v.modified.UTC().Format(time.RFC3339Nano), bucket, key, strings.Trim(v.etag, `"`), v.id))
	}
	return `{"Records":[` + strings.Join(recs, ",") + `]}`
}

type notifHarness struct {
	t   *testing.T
	m   *awsModel
	q   *fakeSQS
	cfg NotificationConfig
}

func newNotifHarness(t *testing.T) *notifHarness {
	m := newAWSModel(tNow, true)
	q := &fakeSQS{now: m.clock}
	return &notifHarness{t: t, m: m, q: q, cfg: NotificationConfig{
		Bucket: "b", Queues: []string{"q"}, Envelope: notify.EnvelopeDirect, Visibility: 2 * time.Second,
		MaxTracked: 100, Now: m.clock,
	}}
}

func (h *notifHarness) open(state position.NotificationV4) *NotificationIterator {
	n := NewNotificationIterator(h.cfg, h.q, h.m.client(), state, nil)
	h.t.Cleanup(n.Stop)
	return n
}

func (h *notifHarness) watching() position.NotificationV4 {
	return position.NotificationV4{W: tNow.Add(-time.Hour)}
}

// drain reads until nothing is pending.
func drain(t *testing.T, n *NotificationIterator) []opencdc.Record {
	t.Helper()
	ctx := context.Background()
	var out []opencdc.Record
	for n.HasNext(ctx) {
		r, err := n.Next(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			break
		}
		if err != nil {
			t.Fatalf("next: %v", err)
		}
		out = append(out, r)
	}
	return out
}

func TestNotification_DeletedOnlyAfterFinalAck(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	a, b := h.m.put("a", 0), h.m.put("b", 0)
	h.q.send(s3Event("b", a, b))
	n := h.open(h.watching())
	recs := drain(t, n)
	is.Equal(len(recs), 2)
	is.Equal(string(recs[0].Payload.After.Bytes()), a.body)

	st, err := position.ParseNotification(recs[1].Position)
	is.NoErr(err)
	is.Equal(st.Origin, position.OriginMessage)
	is.Equal(st.ObjectIndex, uint64(1))
	is.Equal(len(st.Delivered), 2)
	is.True(st.W.Equal(tNow.Add(-time.Hour)))

	is.NoErr(n.Ack(context.Background(), recs[0].Position))
	is.Equal(len(h.q.deletes), 0) // the second object is not acked yet
	is.Equal(h.q.live(), 1)
	is.NoErr(n.Ack(context.Background(), recs[1].Position))
	is.Equal(len(h.q.deletes), 1)
	is.Equal(h.q.live(), 0)
}

// The stale-handle premise (N4, ConduitIO/conduit#3804): a message whose
// visibility runs out is received again with a new handle, and the old
// handle would still delete it. With one consumer, the source is the only
// receiver: it recognizes the message by id, reads nothing again, keeps the
// newest handle, and deletes once, after the final ack, when every object
// is durably handled. So no copy of the message is in flight anywhere when
// it is deleted.
func TestNotification_ReReceivedMessageDeletedOnceAfterAck(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	a := h.m.put("a", 0)
	id := h.q.send(s3Event("b", a))
	n := h.open(h.watching())
	recs := drain(t, n)
	is.Equal(len(recs), 1)

	// The message becomes visible again (its visibility ran out) and is
	// received a second time while its record is still unacked.
	h.m.advance(10 * time.Second)
	again := drain(t, n)
	is.Equal(len(again), 0) // not read again
	h.q.mu.Lock()
	handles := append([]string(nil), h.q.msgs[0].handles...)
	h.q.mu.Unlock()
	is.Equal(len(handles), 2)
	is.Equal(len(h.q.deletes), 0) // nothing deleted while the record is in flight

	is.NoErr(n.Ack(context.Background(), recs[0].Position))
	is.Equal(h.q.deletes, []string{handles[1]}) // once, with the newest handle
	is.Equal(h.q.live(), 0)
	_ = id
}

// Acks that cannot vouch for this run's work delete nothing: a stopped
// iterator's, and an ack of a record from another run (whose message this
// iterator did not receive). The message is received again and its objects
// delivered again: a duplicate, never a delete of work still in flight.
func TestNotification_AckOfUnknownMessageDeletesNothing(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	a := h.m.put("a", 0)
	h.q.send(s3Event("b", a))

	first := h.open(h.watching())
	recs := drain(t, first)
	is.Equal(len(recs), 1)
	first.Stop() // a restart in the same process before the ack
	is.NoErr(first.Ack(context.Background(), recs[0].Position))
	is.Equal(len(h.q.deletes), 0)

	second := h.open(h.watching())
	is.NoErr(second.Ack(context.Background(), recs[0].Position)) // not received by second yet
	is.Equal(len(h.q.deletes), 0)

	h.m.advance(10 * time.Second) // visibility runs out
	again := drain(t, second)
	is.Equal(len(again), 1) // delivered again
	is.NoErr(second.Ack(context.Background(), again[0].Position))
	is.Equal(len(h.q.deletes), 1)
	is.Equal(h.q.live(), 0)
}

func TestNotification_DuplicateNotificationDeliveredOnce(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	a := h.m.put("a", 0)
	h.q.send(s3Event("b", a))
	n := h.open(h.watching())
	recs := drain(t, n)
	is.Equal(len(recs), 1)
	h.q.send(s3Event("b", a)) // a second notification for the same version
	is.Equal(len(drain(t, n)), 0)
	is.Equal(len(h.q.deletes), 1) // the duplicate carries nothing and goes
	is.NoErr(n.Ack(context.Background(), recs[0].Position))
	is.Equal(h.q.live(), 0)
}

func TestNotification_TestEventDeleted(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	h.q.send(`{"Service":"Amazon S3","Event":"s3:TestEvent","Time":"2026-12-15T07:06:02.357Z","Bucket":"b"}`)
	n := h.open(h.watching())
	is.Equal(len(drain(t, n)), 0)
	is.Equal(h.q.live(), 0)
}

func TestNotification_UnparseableStopsAndKeepsMessage(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	h.q.send(`not a notification`)
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(n.HasNext(ctx))
	_, err := n.Next(ctx)
	is.True(errors.Is(err, notify.ErrUnparseable))
	is.Equal(h.q.live(), 1)
	_, err = n.Next(ctx) // sticky
	is.True(errors.Is(err, notify.ErrUnparseable))
}

func TestNotification_ObjectMissingStops(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	a := h.m.put("a", 0)
	gone := &mVersion{id: "v-gone", etag: `"x"`, modified: tNow, body: "a#gone"}
	h.q.send(s3Event("b", gone))
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(n.HasNext(ctx))
	_, err := n.Next(ctx)
	is.True(errors.Is(err, ErrObjectMissing))
	is.Equal(h.q.live(), 1) // never skipped, never deleted
	_ = a
}

// One consumer per queue: a notification for an object outside the bucket
// or prefix means the queue is shared or misrouted. Deleting it would drop
// it for its owner, so the source stops and the message stays.
func TestNotification_ForeignObjectStops(t *testing.T) {
	for name, ev := range map[string]func(h *notifHarness) string{
		"other prefix": func(h *notifHarness) string { return s3Event("b", h.m.put("out/b", 0)) },
		"other bucket": func(h *notifHarness) string { return s3Event("another-bucket", h.m.put("in/c", 0)) },
		"mixed":        func(h *notifHarness) string { return s3Event("b", h.m.put("in/d", 0), h.m.put("out/e", 0)) },
	} {
		t.Run(name, func(t *testing.T) {
			is := is.New(t)
			h := newNotifHarness(t)
			h.cfg.Prefix = "in/"
			h.q.send(ev(h))
			n := h.open(h.watching())
			ctx := context.Background()
			is.True(n.HasNext(ctx))
			_, err := n.Next(ctx)
			is.True(errors.Is(err, ErrForeignObject))
			is.Equal(h.q.live(), 1)
			is.Equal(len(h.q.deletes), 0)
		})
	}
}

// A route-check probe object is skipped before the foreign-object check:
// its notification is consumed even outside the prefix, and the source keeps
// running.
func TestNotification_ProbeKeySkippedBeforeForeignCheck(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	h.cfg.Prefix = "in/"
	probe := &mVersion{id: "v-probe", etag: `"p"`, modified: tNow, body: ".conduit-probe/3f1c2b7e-5d4a-4c8b-9e2f-1a2b3c4d5e6f#x"}
	h.q.send(s3Event("b", probe))
	is.Equal(len(drain(t, h.open(h.watching()))), 0)
	is.Equal(h.q.live(), 0) // consumed, not a foreign_object stop
}

// A record emitted by an earlier run carries that run's nonce. Its ack must
// not delete the message this run received again and still has in flight.
func TestNotification_AckFromEarlierRunDeletesNothing(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	h.q.send(s3Event("b", h.m.put("a", 0), h.m.put("c", 0)))
	ctx := context.Background()

	first := h.open(h.watching())
	old := drain(t, first)
	is.Equal(len(old), 2)

	h.m.advance(10 * time.Second) // visibility runs out; another run receives it
	second := h.open(h.watching())
	recs := drain(t, second)
	is.Equal(len(recs), 2)

	is.NoErr(second.Ack(ctx, old[1].Position)) // the earlier run's final ack, late
	is.Equal(len(h.q.deletes), 0)
	is.Equal(h.q.live(), 1)

	is.NoErr(second.Ack(ctx, recs[0].Position))
	is.Equal(len(h.q.deletes), 0)
	is.NoErr(second.Ack(ctx, recs[1].Position))
	is.Equal(len(h.q.deletes), 1)
	is.Equal(h.q.live(), 0)
}

// putNotifBody writes key with body and returns the version as an event names it.
func putNotifBody(h *notifHarness, key, body string) *mVersion {
	v := h.m.put(key, 0)
	h.m.mu.Lock()
	v.body = body
	h.m.mu.Unlock()
	return &mVersion{id: v.id, etag: v.etag, modified: v.modified, body: key + "#x"}
}

func drainReader(t *testing.T, r *ReaderIterator) []opencdc.Record {
	t.Helper()
	ctx := context.Background()
	var recs []opencdc.Record
	for r.HasNext(ctx) {
		rec, err := r.Next(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			break
		}
		if err != nil {
			t.Fatalf("next: %v", err)
		}
		recs = append(recs, rec)
	}
	return recs
}

// An object the reader splits into no record has nothing to ack. It counts
// as handled once read, in ack order: the message goes once every object
// with records is acked, and at once when every object is empty.
func TestNotification_EmptyObjects(t *testing.T) {
	jsonl := reader.Config{Format: reader.FormatJSONL, Compression: reader.CompressionNone, MaxRecordBytes: 1 << 20}
	for _, tc := range []struct {
		name   string
		bodies []string
		acks   int // records to ack before the delete
	}{
		{"empty last object", []string{"{\"i\":0}\n", ""}, 1},
		{"empty middle object", []string{"{\"i\":0}\n", "", "{\"i\":1}\n"}, 2},
		{"every object empty", []string{"", ""}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			h := newNotifHarness(t)
			var vs []*mVersion
			for i, b := range tc.bodies {
				vs = append(vs, putNotifBody(h, fmt.Sprintf("k%d", i), b))
			}
			h.q.send(s3Event("b", vs...))
			n := h.open(h.watching())
			recs := drainReader(t, NewReaderIterator(jsonl, "b", h.m.client(), n, nil, nil))
			is.Equal(len(recs), tc.acks)
			ctx := context.Background()
			for _, r := range recs {
				is.Equal(len(h.q.deletes), 0) // this record is not acked yet
				is.NoErr(n.Ack(ctx, r.Position))
			}
			is.Equal(len(h.q.deletes), 1)
			is.Equal(h.q.live(), 0)
		})
	}
}

func TestNotification_SetLimit(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	h.cfg.MaxTracked = 1
	h.q.send(s3Event("b", h.m.put("a", 0), h.m.put("c", 0)))
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(n.HasNext(ctx))
	_, err := n.Next(ctx)
	is.NoErr(err)
	_, err = n.Next(ctx)
	is.True(errors.Is(err, ErrSetLimit))
}

func TestVisibilityFor(t *testing.T) {
	is := is.New(t)
	t0 := tNow
	is.Equal(visibilityFor(t0, t0, 5*time.Minute), int32(300))
	// near the cap, cut to what is left (less a minute)
	is.Equal(visibilityFor(t0.Add(12*time.Hour-3*time.Minute), t0, 5*time.Minute), int32(120))
	is.Equal(visibilityFor(t0.Add(12*time.Hour-30*time.Second), t0, 5*time.Minute), int32(0))
}

// The extender never asks past the 12-hour cap (premise N4: the time
// already spent counts, so asking for 12 hours is always refused).
func TestNotification_ExtenderStaysUnderTheCap(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	var mu sync.Mutex
	clock := tNow
	h.m.now = clock
	now := func() time.Time { mu.Lock(); defer mu.Unlock(); return clock }
	h.q.now = now
	h.cfg.Now = now
	h.q.send(s3Event("b", h.m.put("a", 0)))
	n := h.open(h.watching())
	is.Equal(len(drain(t, n)), 1)
	mu.Lock()
	clock = clock.Add(12*time.Hour - 90*time.Second)
	mu.Unlock()
	time.Sleep(3 * time.Second) // the extender ticks every second
	h.q.mu.Lock()
	defer h.q.mu.Unlock()
	is.True(len(h.q.changes) > 0)
	is.Equal(h.q.refused, 0)
	for _, s := range h.q.changes {
		is.True(s <= 30) // what was left of the cap, less the safety margin
	}
}

// The snapshot runs first in notification mode; its positions are v4
// snapshot-phase positions, and a restart continues the snapshot. Watching
// starts with W at the snapshot's cut.
func TestNotification_SnapshotThenWatch(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"x": "X", "y": "Y"})
	q := &fakeSQS{now: func() time.Time { return tNow }}
	cfg := NotificationConfig{Bucket: "b", Queues: []string{"q"}, Envelope: notify.EnvelopeDirect, Visibility: time.Minute, MaxTracked: 10,
		Now: func() time.Time { return tNow }, Snapshot: snapCfg()}
	cfg.Snapshot.Now = func() time.Time { return tNow }
	n := NewNotificationIterator(cfg, q, st.client(), position.NotificationV4{Snapshot: &position.SnapshotV2{}}, nil)
	defer n.Stop()
	ctx := context.Background()
	is.True(n.HasNext(ctx))
	r, err := n.Next(ctx)
	is.NoErr(err)
	p, err := position.ParseNotification(r.Position)
	is.NoErr(err)
	is.True(p.Snapshot != nil)
	is.Equal(p.Snapshot.LastKey, "x")

	// restart from the first record: the snapshot continues with y
	n2 := NewNotificationIterator(cfg, q, st.client(), p, nil)
	defer n2.Stop()
	is.True(n2.HasNext(ctx))
	r2, err := n2.Next(ctx)
	is.NoErr(err)
	is.Equal(string(r2.Key.Bytes()), "y")
	is.True(!n2.HasNext(ctx)) // snapshot over, queue empty
	is.True(n2.snap == nil)
	is.True(n2.w.Equal(tNow.Add(-5 * time.Minute))) // the cut: start minus lookback
}

// Objects split by a reader: every record but the object's last carries a
// cursor; only the last record's ack can delete the message.
func TestNotification_ReaderSplitObjects(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	v := h.m.put("a", 0)
	h.m.mu.Lock()
	v.body = "{\"i\":0}\n{\"i\":1}\n{\"i\":2}\n"
	h.m.mu.Unlock()
	h.q.send(s3Event("b", &mVersion{id: v.id, etag: v.etag, modified: v.modified, body: "a#x"}))
	n := h.open(h.watching())
	r := NewReaderIterator(reader.Config{Format: reader.FormatJSONL, Compression: reader.CompressionNone, MaxRecordBytes: 1 << 20}, "b", h.m.client(), n, nil, nil)
	ctx := context.Background()
	var recs []opencdc.Record
	for r.HasNext(ctx) {
		rec, err := r.Next(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			break
		}
		is.NoErr(err)
		recs = append(recs, rec)
	}
	is.Equal(len(recs), 3)
	is.True(position.IsCursor(recs[0].Position))
	is.True(position.IsNotification(recs[2].Position))
	is.NoErr(n.Ack(ctx, recs[0].Position))
	is.NoErr(n.Ack(ctx, recs[1].Position))
	is.Equal(len(h.q.deletes), 0)
	is.NoErr(n.Ack(ctx, recs[2].Position))
	is.Equal(len(h.q.deletes), 1)

	// a restart inside the object resumes after the acked record, from the
	// cursor whose object position is v4
	c, inner, err := SplitPosition(recs[0].Position)
	is.NoErr(err)
	is.True(position.IsNotification(inner))
	is.Equal(c.Index, uint64(0))
}
