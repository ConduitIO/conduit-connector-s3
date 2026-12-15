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
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/source/notify"
	"github.com/conduitio/conduit-connector-s3/source/position"
	"github.com/matryer/is"
)

func reconcileHarness(t *testing.T) *notifHarness {
	h := newNotifHarness(t)
	h.cfg.Reconcile = &ReconcileConfig{Interval: 10 * time.Minute, Margin: 5 * time.Minute, Settle: 5 * time.Minute,
		MaxListed: 1000, Tolerance: 24 * time.Hour, Multipart: true, MaxPending: 24 * time.Hour}
	return h
}

func posOf(t *testing.T, r opencdc.Record) position.NotificationV4 {
	t.Helper()
	p, err := position.ParseNotification(r.Position)
	if err != nil {
		t.Fatalf("position: %v", err)
	}
	return p
}

func keys(recs []opencdc.Record) []string {
	var out []string
	for _, r := range recs {
		out = append(out, string(r.Key.Bytes()))
	}
	return out
}

// A lost notification: the pass delivers the object, and only the pass's
// last record carries the new W, so W is committed only once every record
// of the pass is acked (acks are ordered).
func TestReconcile_WCommittedWithTheLastRecord(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	h.m.put("a", 0)
	h.m.put("b", 0)
	h.m.put("c", 0)
	h.m.advance(10 * time.Minute)
	n := h.open(h.watching())
	recs := drain(t, n)
	is.Equal(keys(recs), []string{"a", "b", "c"})
	old, target := tNow.Add(-time.Hour), tNow.Add(5*time.Minute)
	for i, r := range recs {
		p := posOf(t, r)
		is.Equal(p.Origin, position.OriginReconcile)
		if i < 2 {
			is.True(p.W.Equal(old)) // not committed before the last record
		} else {
			is.True(p.W.Equal(target)) // now - settle
		}
		is.Equal(len(p.Delivered), i+1)
	}
	is.Equal(len(h.q.deletes), 0) // no message involved
}

// Crash mid-pass: the source restarts from the last acked record, which
// carries the old W. The pass repeats and delivers what was not acked; the
// delivered set keeps the acked object from being delivered again.
func TestReconcile_CrashMidPassRepeats(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	h.m.put("a", 0)
	h.m.put("b", 0)
	h.m.put("c", 0)
	h.m.advance(10 * time.Minute)
	recs := drain(t, h.open(h.watching()))
	is.Equal(len(recs), 3)

	acked := posOf(t, recs[0]) // only a was acked before the crash
	is.True(acked.W.Equal(tNow.Add(-time.Hour)))
	n2 := h.open(acked)
	again := drain(t, n2)
	is.Equal(keys(again), []string{"b", "c"})
	is.True(posOf(t, again[1]).W.Equal(tNow.Add(5 * time.Minute)))
}

// A notification for an object a pass delivered is deleted unread; one for
// an object above the pass's target is delivered.
func TestReconcile_NotificationAfterPass(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	a := h.m.put("a", 0)
	h.m.advance(10 * time.Minute)
	b := h.m.put("b", 0) // above the target (now - settle)
	n := h.open(h.watching())
	is.Equal(keys(drain(t, n)), []string{"a"})
	h.q.send(s3Event("b", a, b))
	recs := drain(t, n)
	is.Equal(keys(recs), []string{"b"})
	p := posOf(t, recs[0])
	is.Equal(p.Origin, position.OriginMessage)
	is.True(p.W.Equal(tNow.Add(5 * time.Minute))) // carries the committed W
}

// The multipart hold: W never passes an upload in progress. AWS stamps the
// completed object with the initiation time, so a W past it would leave the
// object below W - margin, never listed again.
func TestReconcile_PendingUploadHoldsW(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	h.m.put("a", 0)
	h.m.advance(time.Minute)
	u := h.m.startUpload("big")
	h.m.advance(time.Minute)
	h.m.put("b", 0)
	h.m.advance(10 * time.Minute)
	n := h.open(h.watching())
	recs := drain(t, n)
	is.Equal(keys(recs), []string{"a"})
	is.True(posOf(t, recs[0]).W.Equal(tNow.Add(time.Minute))) // held at the initiation

	h.m.complete(u)
	h.m.advance(20 * time.Minute)
	recs = drain(t, n)
	is.Equal(keys(recs), []string{"big", "b"})
}

func TestReconcile_UploadPastMaxAgeStops(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	h.cfg.Reconcile.MaxPending = time.Hour
	h.m.startUpload("big")
	h.m.advance(2 * time.Hour)
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(n.HasNext(ctx))
	_, err := n.Next(ctx)
	is.True(errors.Is(err, ErrUploadPastMaxAge))

	h2 := reconcileHarness(t)
	h2.cfg.Reconcile.MaxPending, h2.cfg.Reconcile.AllowMissedUploads = time.Hour, true
	h2.m.startUpload("big")
	h2.m.advance(2 * time.Hour)
	n2 := h2.open(h2.watching())
	is.True(!n2.HasNext(ctx)) // passed with the named opt-in
	is.True(n2.w.Equal(tNow.Add(2*time.Hour - 5*time.Minute)))
}

func TestReconcile_UnboundedListing(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	h.cfg.Reconcile.MaxListed = 2
	h.m.put("a", 0)
	h.m.put("b", 0)
	h.m.put("c", 0)
	h.m.advance(10 * time.Minute)
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(n.HasNext(ctx))
	_, err := n.Next(ctx)
	is.True(errors.Is(err, ErrUnboundedListing))
	is.True(n.w.Equal(tNow.Add(-time.Hour))) // W did not move
}

func TestCheckListable(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(tNow, true)
	m.pageSize = 2
	for _, k := range []string{"p/a", "p/b", "p/c", "q/d"} {
		m.put(k, 0)
	}
	ctx := context.Background()
	is.NoErr(CheckListable(ctx, m.client(), "b", "p/", 3))
	is.True(errors.Is(CheckListable(ctx, m.client(), "b", "p/", 2), ErrUnboundedListing))
	is.True(errors.Is(CheckListable(ctx, m.client(), "b", "", 3), ErrUnboundedListing))
}

// The delivered set holds only entries a pass can still list: a pass that
// moves W drops every entry modified before W - margin.
func TestReconcile_PrunesDelivered(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(!n.HasNext(ctx)) // the first pass: nothing to deliver
	h.q.send(s3Event("b", h.m.put("a", 0), h.m.put("b", 0)))
	is.Equal(len(drain(t, n)), 2)
	is.Equal(len(n.delivered), 2)
	h.m.advance(11 * time.Minute) // target tNow+6m, floor tNow+1m
	is.True(!n.HasNext(ctx))
	is.True(n.w.Equal(tNow.Add(6 * time.Minute)))
	is.Equal(len(n.delivered), 0)
	h.q.send(s3Event("b", h.m.put("c", 0)))
	recs := drain(t, n)
	is.Equal(len(posOf(t, recs[0]).Delivered), 1)
}

// A delivered set three quarters full runs a pass before the interval.
func TestReconcile_EarlyPass(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	h.cfg.MaxTracked = 4
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(!n.HasNext(ctx))
	first := n.lastPass
	h.q.send(s3Event("b", h.m.put("a", 0), h.m.put("b", 0), h.m.put("c", 0)))
	is.Equal(len(drain(t, n)), 3)
	h.m.advance(2 * time.Minute) // under the interval, over a tenth of it
	is.True(!n.HasNext(ctx))
	is.True(n.lastPass.After(first))
}

// When a pass that moved W leaves the delivered set full, the source stops.
func TestReconcile_SetLimitAfterPass(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	h.cfg.MaxTracked = 2
	h.cfg.Reconcile.Margin = time.Hour // nothing is pruned
	h.m.put("a", 0)
	h.m.put("b", 0)
	h.m.advance(10 * time.Minute)
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(n.HasNext(ctx))
	_, err := n.Next(ctx)
	is.NoErr(err)
	_, err = n.Next(ctx) // the pass's last record moves W; the set is still full
	is.True(errors.Is(err, ErrSetLimit))
}

// With a date template, a pass lists from date(W - margin) - tolerance to
// date(now) + tolerance: a key written today into yesterday's prefix and one
// written into tomorrow's are both delivered with their notifications lost.
func TestReconcile_LateAndForwardKeys(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	tm, err := notify.ParseTemplate("logs/{YYYY}/{MM}/{DD}/", "UTC")
	is.NoErr(err)
	h.cfg.Reconcile.Template = tm
	h.m.put("logs/2026/10/14/late", 0)
	h.m.put("logs/2026/10/15/today", 0)
	h.m.put("logs/2026/10/16/forward", 0)
	h.m.put("logs/2026/10/12/outside", 0) // outside the tolerance: not listed
	h.m.advance(10 * time.Minute)
	recs := drain(t, h.open(h.watching()))
	is.Equal(len(recs), 3)
	got := map[string]bool{}
	for _, k := range keys(recs) {
		got[k] = true
	}
	is.True(got["logs/2026/10/14/late"])
	is.True(got["logs/2026/10/16/forward"])
	is.True(got["logs/2026/10/15/today"])
}

// A notified key outside the template's tolerance stops the source; the
// message stays in the queue.
func TestReconcile_TemplateMismatchStops(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	tm, err := notify.ParseTemplate("logs/{YYYY}/{MM}/{DD}/", "UTC")
	is.NoErr(err)
	h.cfg.Reconcile.Template = tm
	n := h.open(h.watching())
	ctx := context.Background()
	is.True(!n.HasNext(ctx))
	h.q.send(s3Event("b", h.m.put("logs/2026/10/10/old", 0)))
	is.True(n.HasNext(ctx))
	_, err = n.Next(ctx)
	is.True(errors.Is(err, notify.ErrTemplateMismatch))
	is.Equal(h.q.live(), 1)
}

// A delete marker no notification delivered is delivered as a delete.
func TestReconcile_DeleteMarker(t *testing.T) {
	is := is.New(t)
	h := reconcileHarness(t)
	h.m.del("gone")
	h.m.advance(10 * time.Minute)
	recs := drain(t, h.open(h.watching()))
	is.Equal(len(recs), 1)
	is.Equal(recs[0].Operation, opencdc.OperationDelete)
}

// Reconciliation off (nil) never lists the bucket.
func TestReconcile_OffNeverLists(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	h.m.put("a", 0)
	h.m.advance(time.Hour)
	is.Equal(len(drain(t, h.open(h.watching()))), 0)
	is.Equal(len(h.m.versionCalls), 0)
}
