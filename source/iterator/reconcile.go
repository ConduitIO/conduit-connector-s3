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
	"sort"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/internal/logsafe"
	"github.com/conduitio/conduit-connector-s3/source/notify"
	"github.com/conduitio/conduit-connector-s3/source/position"
)

// ErrUnboundedListing is the stable error code of a reconciliation listing
// larger than reconcile.maxListedObjects: S3 cannot list by time, so a pass
// lists the prefix (or the template's date prefixes) in full, and a listing
// that large is refused rather than truncated (a truncated pass would move
// the watermark past objects it never saw).
var ErrUnboundedListing = errors.New("s3.reconcile.unbounded_listing")

// ReconcileConfig configures reconciliation (design 1b, "Reconciliation").
type ReconcileConfig struct {
	Interval   time.Duration
	Margin     time.Duration
	Settle     time.Duration
	MaxListed  int
	Template   *notify.Template // nil: list the prefix in full
	Tolerance  time.Duration
	Multipart  bool // hold W below uploads in progress
	MaxPending time.Duration
	// AllowMissedUploads: see CDCConfig.AllowMissedUploads.
	AllowMissedUploads bool
}

// listedVersion is one version a pass selected.
type listedVersion struct {
	key, versionID, etag string
	modified             time.Time
	deleteMarker         bool
}

// pass lists the bucket and queues every version modified in
// [W - margin, T) that is not in the delivered set, where T is the store's
// clock (the first listing page's Date, capped at the host clock) minus
// settle, lowered below every multipart upload still in progress. The last
// queued object carries T: W moves to T with the record that follows every
// record of the pass, so a position never claims W = T before the pass's
// records are acked (acks are ordered).
func (n *NotificationIterator) pass(ctx context.Context) error {
	rc := n.cfg.Reconcile
	host := n.cfg.Now()
	n.lastPass = host
	tu := host
	var pending []listedVersionUpload
	if rc.Multipart {
		uploads, date, err := listUploads(ctx, n.s3, n.cfg.Bucket, n.cfg.Prefix, host, n.log)
		if err != nil {
			return err
		}
		tu = date
		for _, u := range uploads {
			if config.IsProbeKey(aws.ToString(u.Key)) || u.Initiated == nil {
				continue
			}
			pending = append(pending, listedVersionUpload{key: aws.ToString(u.Key), initiated: *u.Initiated})
		}
	}
	versions, tl, err := n.listVersions(ctx, host)
	if err != nil {
		return err
	}
	t, err := n.holdBelowUploads(earliest(tu, tl, host).Add(-rc.Settle).UTC().Truncate(time.Millisecond), pending, host)
	if err != nil {
		return err
	}
	if !t.After(n.w) {
		return nil
	}
	lower := n.w.Add(-rc.Margin)
	var todo []listedVersion
	for _, v := range versions {
		if v.modified.Before(lower) || !v.modified.Before(t) {
			continue
		}
		if _, dup := n.inD[position.DeliveredHash(v.key, v.versionID)]; dup {
			continue
		}
		todo = append(todo, v)
	}
	sort.Slice(todo, func(i, j int) bool {
		if !todo[i].modified.Equal(todo[j].modified) {
			return todo[i].modified.Before(todo[j].modified)
		}
		if todo[i].key != todo[j].key {
			return todo[i].key < todo[j].key
		}
		return todo[i].versionID < todo[j].versionID
	})
	if len(todo) == 0 {
		// Nothing of the pass is in flight: every version in the window is
		// in the delivered set, emitted by an earlier record, which is acked
		// before any record emitted from now on.
		return n.advance(t)
	}
	n.log.Info().Str("code", "s3.reconcile.backfill").Int("objects", len(todo)).Time("watermark", n.w).Time("target", t).
		Msg("reconciliation found objects no notification delivered")
	for i, v := range todo {
		ev := notify.Event{Kind: notify.Created, Bucket: n.cfg.Bucket, Key: v.key, VersionID: v.versionID, ETag: v.etag, EventTime: v.modified}
		if v.deleteMarker {
			ev.Kind = notify.Deleted
		}
		p := pendingObject{origin: position.OriginReconcile, ev: ev}
		if i == len(todo)-1 {
			target := t
			p.advanceTo = &target
		}
		n.pending = append(n.pending, p)
	}
	return nil
}

// passDue reports whether a pass runs now: reconciliation is on, nothing is
// pending (a pass queues behind no unread notification, so it never lists
// an object a queued notification is about to deliver), and either the
// interval has passed or the delivered set is three quarters full (an early
// pass, at most one per tenth of the interval).
func (n *NotificationIterator) passDue() bool {
	rc := n.cfg.Reconcile
	if rc == nil || n.snap != nil || len(n.pending) > 0 {
		return false
	}
	since := n.cfg.Now().Sub(n.lastPass)
	if since >= rc.Interval {
		return true
	}
	return len(n.delivered)*4 >= n.cfg.MaxTracked*3 && since >= rc.Interval/10
}

// holdBelowUploads lowers the pass's target t below every upload in
// progress.
func (n *NotificationIterator) holdBelowUploads(t time.Time, pending []listedVersionUpload, host time.Time) (time.Time, error) {
	rc := n.cfg.Reconcile
	for _, u := range pending {
		// Invariant 2: W never passes the initiation time of an upload in
		// progress; the completed object is stamped with it (premise N3),
		// so it would land below W and never be listed again.
		// guard: reconcile-pending-uploads tests=TestReconcile_PendingUploadHoldsW
		if u.initiated.Before(t) {
			if host.Sub(u.initiated) > rc.MaxPending {
				if !rc.AllowMissedUploads {
					return time.Time{}, fmt.Errorf("%w: a multipart upload (key hash %s) has been in progress for %s, more than cdc.maxPendingUploadAge; reconciliation cannot pass it without missing its object; abort it, raise cdc.maxPendingUploadAge, or set cdc.allowMissedUploads",
						ErrUploadPastMaxAge, logsafe.KeyHash([]byte(u.key)), host.Sub(u.initiated).Round(time.Second))
				}
				n.log.Error().Str("code", "s3.source.stale_upload_ignored").Str("key_hash", logsafe.KeyHash([]byte(u.key))).
					Msg("cdc.allowMissedUploads: the watermark passes a multipart upload older than cdc.maxPendingUploadAge; its object can be missed")
				continue
			}
			t = u.initiated.UTC().Truncate(time.Millisecond)
		}
	}
	return t, nil
}

type listedVersionUpload struct {
	key       string
	initiated time.Time
}

// listVersions lists the prefix in full, or the template's date prefixes,
// and returns the versions under the source's prefix and the first page's
// Date (capped at host).
func (n *NotificationIterator) listVersions(ctx context.Context, host time.Time) ([]listedVersion, time.Time, error) {
	rc := n.cfg.Reconcile
	prefixes := []string{n.cfg.Prefix}
	if rc.Template != nil {
		prefixes = rc.Template.Prefixes(n.w.Add(-rc.Margin), host, rc.Tolerance)
	}
	var out []listedVersion
	tl := time.Time{}
	listed := 0
	for _, prefix := range prefixes {
		in := &s3.ListObjectVersionsInput{Bucket: aws.String(n.cfg.Bucket), Prefix: aws.String(prefix)}
		for {
			page, err := n.s3.ListObjectVersions(ctx, in)
			if err != nil {
				return nil, time.Time{}, fmt.Errorf("could not list object versions for reconciliation: %w", err)
			}
			if tl.IsZero() {
				tl = responseDate(page.ResultMetadata, host, n.log)
			}
			listed += len(page.Versions) + len(page.DeleteMarkers)
			// Invariant 3: a pass that did not see every key must not move
			// the watermark, so a listing over the bound stops instead.
			// guard: reconcile-listing-bounded tests=TestReconcile_UnboundedListing
			if listed > rc.MaxListed {
				return nil, time.Time{}, fmt.Errorf("%w: reconciliation lists more than reconcile.maxListedObjects (%d) versions under %q; use a smaller prefix, a write-time producer with reconcile.prefixTemplate, or expire noncurrent versions",
					ErrUnboundedListing, rc.MaxListed, n.cfg.Prefix)
			}
			for _, v := range page.Versions {
				k := aws.ToString(v.Key)
				if !hasPrefix(k, n.cfg.Prefix) || config.IsProbeKey(k) || v.LastModified == nil {
					continue
				}
				out = append(out, listedVersion{key: k, versionID: versionOrNull(aws.ToString(v.VersionId)), etag: aws.ToString(v.ETag), modified: *v.LastModified})
			}
			for _, d := range page.DeleteMarkers {
				k := aws.ToString(d.Key)
				if !hasPrefix(k, n.cfg.Prefix) || config.IsProbeKey(k) || d.LastModified == nil {
					continue
				}
				out = append(out, listedVersion{key: k, versionID: versionOrNull(aws.ToString(d.VersionId)), modified: *d.LastModified, deleteMarker: true})
			}
			if !aws.ToBool(page.IsTruncated) {
				break
			}
			if page.NextKeyMarker == nil && page.NextVersionIdMarker == nil {
				return nil, time.Time{}, errors.New("could not list object versions for reconciliation: the listing is truncated but has no next marker")
			}
			in.KeyMarker, in.VersionIdMarker = page.NextKeyMarker, page.NextVersionIdMarker
		}
	}
	if tl.IsZero() {
		tl = host
	}
	return out, tl, nil
}

// CheckListable refuses, with ErrUnboundedListing, a prefix holding more
// than limit object versions and delete markers: reconciliation lists it in
// full every pass. It stops counting at limit+1.
func CheckListable(ctx context.Context, client *s3.Client, bucket, prefix string, limit int) error {
	in := &s3.ListObjectVersionsInput{Bucket: aws.String(bucket), Prefix: aws.String(prefix)}
	listed := 0
	for {
		page, err := client.ListObjectVersions(ctx, in)
		if err != nil {
			return fmt.Errorf("could not list object versions to size reconciliation: %w", err)
		}
		listed += len(page.Versions) + len(page.DeleteMarkers)
		// Invariant 3: Open refuses a prefix that a pass could not list in
		// full, rather than reconcile part of it.
		// guard: reconcile-listable-at-open tests=TestCheckListable
		if listed > limit {
			return fmt.Errorf("%w: the prefix %q holds more than reconcile.maxListedObjects (%d) object versions, and reconciliation lists it in full every pass; use a smaller prefix, expire noncurrent versions, or raise reconcile.maxListedObjects",
				ErrUnboundedListing, prefix, limit)
		}
		if !aws.ToBool(page.IsTruncated) || (page.NextKeyMarker == nil && page.NextVersionIdMarker == nil) {
			return nil
		}
		in.KeyMarker, in.VersionIdMarker = page.NextKeyMarker, page.NextVersionIdMarker
	}
}

// versionOrNull names the version of an unversioned object as listings do.
func versionOrNull(v string) string {
	if v == "" {
		return nullVersionID
	}
	return v
}

// advance commits W = t in the positions of the records emitted from now on,
// and drops the delivered entries a pass can no longer list.
func (n *NotificationIterator) advance(t time.Time) error {
	n.w = t
	floor := t.Add(-n.cfg.Reconcile.Margin)
	keep := n.delivered[:0]
	for _, d := range n.delivered {
		if d.Modified.Before(floor) {
			delete(n.inD, d.Hash)
			continue
		}
		keep = append(keep, d)
	}
	n.delivered = keep
	// Invariant 2: the delivered set is part of every position; when a
	// pass that moved W cannot bring it under reconcile.maxTracked, the
	// source stops rather than grow positions without bound.
	// guard: reconcile-set-limit tests=TestReconcile_SetLimitAfterPass
	if len(n.delivered) >= n.cfg.MaxTracked {
		return fmt.Errorf("%w: after a reconciliation pass the delivered set still holds %d object versions (reconcile.maxTracked %d); objects arrive faster than reconcile.interval lets the watermark move: lower reconcile.interval, or raise reconcile.maxTracked",
			ErrSetLimit, len(n.delivered), n.cfg.MaxTracked)
	}
	return nil
}
