// Copyright © 2022 Meroxa, Inc.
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
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/internal/logsafe"
	"github.com/conduitio/conduit-connector-s3/source/position"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/rs/zerolog"
)

const (
	MetadataS3HeaderPrefix = "s3.header."
	MetadataContentType    = "contentType"
)

// Object is one record of an iterator together with the identity of the
// object version it was read from. A reader that splits the object into
// several records needs the identity to read the same version again when it
// resumes inside it. For a delete only Key is meaningful.
type Object struct {
	Record    opencdc.Record
	Key       string
	VersionID string
	ETag      string
	Modified  time.Time
}

// CombinedConfig configures a CombinedIterator.
type CombinedConfig struct {
	Bucket, Prefix      string
	PollingPeriod       time.Duration
	Lookback            time.Duration
	MultipartHold       bool
	MaxTrackedUploads   int
	MaxPendingUploadAge time.Duration
	AllowMissedUploads  bool
	// CheckVersioning, if set, runs before every CDC poll; an error stops the
	// iterator with it.
	CheckVersioning        func(ctx context.Context) error
	MaxEarlyObjects        int
	MaxSettledBytesPerPoll int64
}

// CombinedIterator runs the snapshot, then change capture.
//
// Every snapshot record carries a snapshot position. When the snapshot listing
// is exhausted (in this run, or right away when resuming from the position of
// the last snapshot record), the iterator switches to change capture from the
// snapshot cut. There is no look-ahead: a snapshot record never carries a
// change capture position (design N5).
type CombinedIterator struct {
	snapshotIterator *SnapshotIterator
	cdcIterator      *CDCIterator

	cfg    CombinedConfig
	client *s3.Client
	log    *zerolog.Logger
	// failed is a handoff failure. It is sticky so that a retry cannot skip
	// the record that was in hand when the handoff failed.
	failed error
}

func NewCombinedIterator(ctx context.Context, cfg CombinedConfig, client *s3.Client, rp opencdc.Position) (*CombinedIterator, error) {
	c := &CombinedIterator{cfg: cfg, client: client, log: sdk.Logger(ctx)}
	parsed, err := position.Parse(rp)
	if err != nil {
		return nil, err
	}
	// Invariant 2: a position inside an object means the rest of that object
	// is not delivered yet. Starting from the object's own position here
	// would skip it, so the iterator refuses; the source resolves the cursor
	// (ReaderIterator) and passes only the object's position.
	// guard: cursor-needs-reader tests=TestCombined_RefusesObjectCursor
	if parsed.Cursor != nil {
		return nil, fmt.Errorf("%w: the position is inside an object and needs the reader to resume", position.ErrInvalid)
	}
	// Invariant 2: a notification-mode position says nothing listing mode
	// can resume from exactly (its watermark is not a settled cut, and the
	// objects notifications delivered since are not in E), so listing mode
	// refuses it instead of guessing.
	// guard: listing-refuses-notification-position tests=TestCombined_RefusesNotificationPosition
	if parsed.Notification != nil {
		return nil, fmt.Errorf("%w: the saved position was written in notification mode; set mode back to notifications, or reset the pipeline's position (objects are delivered again)",
			position.ErrModeSwitchUnsupported)
	}
	switch {
	case parsed.V2 != nil && parsed.V2.Snapshot != nil:
		c.snapshotIterator = NewSnapshotIterator(c.snapshotConfig(), client, parsed.V2.Snapshot, c.log)
	case parsed.V2 != nil:
		c.cdcIterator = NewCDCIterator(c.cdcConfig(), client, *parsed.V2.CDC, c.log)
	case parsed.V1 != nil && parsed.V1.Type == position.TypeCDC:
		c.log.Warn().Str("code", "s3.source.position_upgraded").Int("position_size", len(rp)).Str("position_hash", logsafe.KeyHash(rp)).
			Msg("resuming from a change capture position written by an earlier version: the lookback window is delivered once more; positions from now on resume exactly")
		c.cdcIterator = NewCDCIteratorFromV1(c.cdcConfig(), client, *parsed.V1, c.log)
	default:
		if parsed.V1 != nil {
			// A v1 snapshot position holds no snapshot cut, so the snapshot
			// cannot be resumed exactly; it starts over once, as v1 itself
			// did on every restart.
			c.log.Warn().Str("code", "s3.source.position_upgraded").Int("position_size", len(rp)).Str("position_hash", logsafe.KeyHash(rp)).
				Msg("resuming from a snapshot position written by an earlier version: the snapshot starts over once; positions from now on resume exactly")
		}
		c.snapshotIterator = NewSnapshotIterator(c.snapshotConfig(), client, nil, c.log)
	}
	return c, nil
}

func (c *CombinedIterator) snapshotConfig() SnapshotConfig {
	return SnapshotConfig{
		Bucket: c.cfg.Bucket, Prefix: c.cfg.Prefix, Lookback: c.cfg.Lookback,
		MultipartHold: c.cfg.MultipartHold, MaxTrackedUploads: c.cfg.MaxTrackedUploads,
		MaxPendingUploadAge: c.cfg.MaxPendingUploadAge, AllowMissedUploads: c.cfg.AllowMissedUploads,
	}
}

func (c *CombinedIterator) cdcConfig() CDCConfig {
	return CDCConfig{
		Bucket: c.cfg.Bucket, Prefix: c.cfg.Prefix, PollingPeriod: c.cfg.PollingPeriod, Lookback: c.cfg.Lookback,
		MultipartHold: c.cfg.MultipartHold, MaxTrackedUploads: c.cfg.MaxTrackedUploads,
		MaxPendingUploadAge: c.cfg.MaxPendingUploadAge, AllowMissedUploads: c.cfg.AllowMissedUploads, CheckVersioning: c.cfg.CheckVersioning, MaxEarlyObjects: c.cfg.MaxEarlyObjects,
		MaxSettledBytesPerPoll: c.cfg.MaxSettledBytesPerPoll,
	}
}

func (c *CombinedIterator) HasNext(ctx context.Context) bool {
	if c.failed != nil {
		return true // Next reports the error
	}
	switch {
	case c.snapshotIterator != nil:
		if c.snapshotIterator.HasNext(ctx) {
			return true
		}
		// The listing is exhausted (a failure would have returned true).
		if err := c.switchToCDCIterator(); err != nil {
			c.failed = err
			return true
		}
		return false
	case c.cdcIterator != nil:
		return c.cdcIterator.HasNext(ctx)
	default:
		return false
	}
}

func (c *CombinedIterator) Next(ctx context.Context) (opencdc.Record, error) {
	o, err := c.NextObject(ctx)
	return o.Record, err
}

// NextObject is Next with the identity of the object version the record was
// read from.
func (c *CombinedIterator) NextObject(ctx context.Context) (Object, error) {
	if c.failed != nil {
		return Object{}, c.failed
	}
	switch {
	case c.snapshotIterator != nil:
		o, err := c.snapshotIterator.NextObject(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			if err := c.switchToCDCIterator(); err != nil {
				c.failed = err
				return Object{}, err
			}
		}
		return o, err
	case c.cdcIterator != nil:
		return c.cdcIterator.NextObject(ctx)
	default:
		return Object{}, errors.New("no initialized iterator")
	}
}

func (c *CombinedIterator) Stop() {
	if c.cdcIterator != nil {
		c.cdcIterator.Stop()
	}
}

// switchToCDCIterator starts change capture from the snapshot cut: S = (C0,
// +inf), E empty, R = R0. The snapshot delivered exactly the settled objects
// at or below C0 (except tracked uploads), so this is exact (design
// "Snapshot", handoff).
func (c *CombinedIterator) switchToCDCIterator() error {
	cut, tracked := c.snapshotIterator.Cut()
	c.cdcIterator = NewCDCIterator(c.cdcConfig(), c.client, position.CDCV2{
		S:       position.Tuple{Time: cut.UTC().Truncate(time.Millisecond), Inf: true},
		Tracked: tracked,
	}, c.log)
	c.snapshotIterator = nil
	return nil
}
