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

package source

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/source/position"
	"github.com/conduitio/conduit-connector-s3/source/reader"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

const (
	// MaxLookbackPeriod is the largest accepted lookbackPeriod.
	MaxLookbackPeriod = 24 * time.Hour
	// WarnLookbackPeriod is the lookbackPeriod above which Open warns.
	WarnLookbackPeriod = time.Hour

	// ConfigKeyPollingPeriod is the config name for the S3 CDC polling period
	ConfigKeyPollingPeriod = "pollingPeriod"
	// ConfigKeyLookbackPeriod is the config name for the CDC lookback window
	ConfigKeyLookbackPeriod = "lookbackPeriod"

	ConfigKeyMaxEarlyObjects        = "cdc.maxEarlyObjects"
	ConfigKeyMaxSettledBytesPerPoll = "cdc.maxSettledBytesPerPoll"
	ConfigKeyMultipartHold          = "cdc.multipartHold"
	ConfigKeyMaxTrackedUploads      = "cdc.maxTrackedUploads"
	ConfigKeyMaxPendingUploadAge    = "cdc.maxPendingUploadAge"
	ConfigKeyAllowMissedUploads     = "cdc.allowMissedUploads"
	ConfigKeyAllowUnversionedBucket = "cdc.allowUnversionedBucket"
	ConfigKeyAllowLossyListing      = "cdc.allowLossyListing"

	ConfigKeyReaderFormat         = "reader.format"
	ConfigKeyReaderCompression    = "reader.compression"
	ConfigKeyReaderMaxRecordBytes = "reader.maxRecordBytes"

	ConfigKeyReaderParquetMaxRowGroupBytes = "reader.parquet.maxRowGroupBytes"

	// MinExactLookback is the smallest lookbackPeriod exact resume is claimed
	// for. Values from 1s up to it are deprecated (accepted with a warning,
	// rejected two minor releases later); 0 is accepted and lossy.
	MinExactLookback = 30 * time.Second
	// maxEarlyBound is the largest cdc.maxEarlyObjects the position format
	// holds (position.MaxEarlyEntries). It is the SDK acceptance suite's
	// maximum batch (10000) rounded up to the next power of two, so a full
	// burst plus the objects already in flight fits without being deferred
	// for lookbackPeriod.
	maxEarlyBound = 16384
	// maxTrackedBound is the largest cdc.maxTrackedUploads the position
	// format holds (position.MaxTrackedUploads).
	maxTrackedBound = 10000
)

// Config represents source configuration with S3 configurations
type Config struct {
	sdk.DefaultSourceMiddleware
	config.Config

	// polling period for the CDC mode, formatted as a time.Duration string.
	PollingPeriod time.Duration `json:"pollingPeriod" default:"1s"`

	// The late-visibility tolerance of change capture. An object is
	// "settled" once it is older than this (by the store's clock); the
	// source assumes that no object becomes visible in listings later than
	// this after its LastModified (replication lag, a slow PUT and clock skew
	// between store nodes must stay below it; multipart uploads are tracked
	// separately). New objects are delivered at once while they fit
	// cdc.maxEarlyObjects, the rest when they settle, so this is also the
	// maximum extra latency on a busy bucket. Positions resume exactly
	// whatever the value. 30s or more is supported; 1s to 29s is deprecated
	// (a warning; rejected in a later release); above 24h is rejected. Any
	// value, 0 included, is lossy for an object visible later than this:
	// listing mode needs cdc.allowLossyListing (see there).
	LookbackPeriod time.Duration `json:"lookbackPeriod" default:"5m"`

	// The largest number of new objects delivered before they settle (the
	// early set kept in every position, about 20 bytes per object). A bucket
	// written faster than cdc.maxEarlyObjects / lookbackPeriod gets the excess
	// up to lookbackPeriod later. Memory: positions take up to records in
	// flight x (80 + key length + 20 x this) bytes. 0 delivers everything only
	// once settled. At most 16384. The default delivers a burst of the SDK
	// acceptance suite's maximum batch (10000) at once instead of deferring
	// it for lookbackPeriod.
	MaxEarlyObjects int `json:"cdc.maxEarlyObjects" default:"16384"`
	// The memory budget, in bytes, for the settled objects one poll delivers
	// (a catch-up after downtime continues on the next poll).
	MaxSettledBytesPerPoll int `json:"cdc.maxSettledBytesPerPoll" default:"67108864"`
	// Track in-progress multipart uploads, so that an upload running longer
	// than lookbackPeriod is not missed (AWS stamps the completed object with
	// the time the upload started). Needs s3:ListBucketMultipartUploads.
	// UNSAFE when false, can lose data: such an upload is silently missed. Open
	// refuses false with the error code s3.source.multipart_hold_disabled
	// unless cdc.allowMissedUploads is true too.
	MultipartHold bool `json:"cdc.multipartHold" default:"true"`
	// The largest number of long-running multipart uploads tracked in a
	// position. When more run at once, the oldest untracked one delays
	// settling until a slot frees up. At most 10000.
	MaxTrackedUploads int `json:"cdc.maxTrackedUploads" default:"256"`
	// Multipart uploads initiated longer ago than this are not tracked (an
	// abandoned upload would otherwise occupy a slot forever). One that
	// cannot be tracked and reaches this age stops the source with the error
	// code s3.source.upload_past_max_age, because its object would be missed
	// if it completed; abort it, add an AbortIncompleteMultipartUpload
	// lifecycle rule with DaysAfterInitiation at most this, raise this, or
	// set cdc.allowMissedUploads. Must be at least lookbackPeriod.
	MaxPendingUploadAge time.Duration `json:"cdc.maxPendingUploadAge" default:"24h"`
	// UNSAFE, can lose data. A multipart upload older than
	// cdc.maxPendingUploadAge that the source cannot track is refused by
	// default: the source stops with the error code
	// s3.source.upload_past_max_age, because if the upload completes its
	// object is missed. true logs it (code s3.source.stale_upload_ignored) and
	// goes on; the object of such an upload is then silently not delivered.
	AllowMissedUploads bool `json:"cdc.allowMissedUploads" default:"false"`
	// UNSAFE, loses deletes and updates. Change capture on a bucket without
	// versioning reports a delete never and an overwrite as a create, so Open
	// refuses such a bucket (and a bucket whose versioning cannot be read) with
	// the error code s3.source.bucket_unversioned. Enable versioning on the
	// bucket (needs s3:GetBucketVersioning to verify), or set this to true to
	// accept that deletes are not captured and overwrites arrive as creates.
	AllowUnversionedBucket bool `json:"cdc.allowUnversionedBucket" default:"false"`
	// UNSAFE, can lose change events. Change capture in listing mode (the
	// default mode) misses, with no error: (b) an object that becomes visible
	// later than lookbackPeriod after its LastModified (replica lag, a slow
	// PUT, a restore); (c) an identical re-put within the same second; (e) in
	// a versioned bucket, intermediate versions written within one poll (only
	// the latest is emitted); (f) an undelete, or a permanent delete of the
	// latest version. Open refuses listing mode with the error code
	// s3.source.listing_lossy unless this is true. Use mode: notifications for
	// lossless change capture (ConduitIO/conduit-connector-s3#1183).
	AllowLossyListing bool `json:"cdc.allowLossyListing" default:"false"`

	// How an object is split into records. object (the default) emits the
	// whole object as one record, as before. jsonl emits one record per
	// line holding a JSON value. cloudtrail emits one record per element of
	// a CloudTrail log file's Records array. parquet emits one record per
	// row, as a JSON object (the value mapping is in the README). An object
	// that does not decode to its end stops the source with the error code
	// s3.reader.<format>_failed, naming the record index and the byte offset;
	// none of its records are emitted.
	ReaderFormat string `json:"reader.format" default:"object" validate:"inclusion=object|jsonl|cloudtrail|parquet"`
	// Decompression applied to an object before reader.format: none (the
	// default) or gzip. gzip works with object, jsonl and cloudtrail, not
	// with parquet (refused with s3.source.config_invalid). A corrupt or
	// truncated gzip stream stops the source with the error code
	// s3.reader.gzip_failed.
	ReaderCompression string `json:"reader.compression" default:"none" validate:"inclusion=none|gzip"`
	// The largest record a reader emits, in bytes (with reader.format object
	// and gzip, the largest decompressed object). A larger record stops the
	// source with s3.reader.<format>_failed. It also bounds the decompressed
	// input a reader buffers. 0 is the default.
	ReaderMaxRecordBytes int `json:"reader.maxRecordBytes" default:"67108864"`
	// The memory bound of the parquet reader, in bytes. A row group or
	// column chunk that declares more than this uncompressed, or a page
	// whose header declares more, fails the object with
	// s3.reader.parquet_failed before anything is allocated for it, and
	// decoding one row group may allocate at most twice this. The default,
	// 256 MiB, is the largest row group Amazon Security Lake accepts. 0 is
	// the default.
	ReaderParquetMaxRowGroupBytes int64 `json:"reader.parquet.maxRowGroupBytes" default:"268435456"`

	// How the source finds new objects. listing (the default) lists the
	// bucket every pollingPeriod; it can miss change events (see
	// cdc.allowLossyListing) and Open refuses it unless
	// cdc.allowLossyListing is true. notifications reads S3 event
	// notifications from an SQS queue and reconciles against the bucket
	// listing (see "Notification mode").
	Mode string `json:"mode" default:"listing" validate:"inclusion=listing|notifications"`
	// The URL of the SQS queue that receives the bucket's event
	// notifications (notification mode).
	NotificationsQueueURL string `json:"notifications.queueURL"`
	// How notifications reach the queue: direct (S3 to SQS), sns (S3 to SNS
	// to SQS) or eventbridge (S3 to EventBridge to SQS). Configured, never
	// guessed (notification mode).
	NotificationsEnvelope string `json:"notifications.envelope"`
	// The URL of the queue's redrive dead-letter queue, read as a second
	// input. A queue with a redrive policy is refused unless this is set
	// (notification mode).
	NotificationsRedriveQueueURL string `json:"notifications.redriveQueueURL"`
	// How often the queue's redrive policy, retention and the bucket's
	// routing are checked again (notification mode).
	NotificationsVerifyInterval time.Duration `json:"notifications.verifyInterval" default:"10m"`
	// Where a new pipeline starts (notification mode). snapshot (the
	// default) delivers the objects already in the bucket first, then the
	// notified ones. now skips the existing objects and delivers only what is
	// notified from now on (a named opt-in, approved by DeVaris on
	// 2026-12-15).
	NotificationsStart string `json:"notifications.start" default:"snapshot" validate:"inclusion=snapshot|now"`
	// verify (the default) checks that the bucket routes its notifications
	// to the queue. skip is the named way past a routing check that cannot
	// run (for example a bucket in another account); it requires
	// reconciliation (notification mode).
	NotificationsRouteCheck string `json:"notifications.routeCheck" default:"verify" validate:"inclusion=verify|skip"`
	// The objects are never overwritten (log buckets usually are not). Lets
	// notification mode read an unversioned bucket, where an overwrite
	// between a notification and the read would deliver the new bytes.
	NotificationsObjectsImmutable bool `json:"notifications.objectsImmutable" default:"false"`
	// watermark (the default) reconciles notifications against the bucket
	// listing from a committed watermark, which delivers objects whose
	// notifications were lost. none turns reconciliation off and needs
	// notifications.allowUnreconciled.
	NotificationsReconcile string `json:"notifications.reconcile" default:"watermark" validate:"inclusion=watermark|none"`
	// UNSAFE, can lose data. Required with notifications.reconcile none: an
	// object whose notification is lost (queue purged, message expired,
	// routing changed) is then never delivered.
	NotificationsAllowUnreconciled bool `json:"notifications.allowUnreconciled" default:"false"`

	// What writes the objects: cloudtrail, vpc-flow-logs or logpush
	// (producers whose keys are dated by write time), or other. Only a
	// declared write-time producer may use reconcile.prefixTemplate; with
	// other the prefix is listed in full. A producer whose key layout has not
	// been verified yet is refused with s3.reconcile.producer_unverified.
	ReconcileProducer string `json:"reconcile.producer"`
	// The date layout of the keys, for example
	// AWSLogs/<account>/CloudTrail/<region>/{YYYY}/{MM}/{DD}/. Tokens: {YYYY},
	// {MM}, {DD}, optionally {HH}.
	ReconcilePrefixTemplate string `json:"reconcile.prefixTemplate"`
	// The time zone of the dates in reconcile.prefixTemplate.
	ReconcileTemplateTimeZone string `json:"reconcile.templateTimeZone" default:"UTC"`
	// How far a notified key's template date may be from the notification's
	// event time, earlier or later, before the source stops with
	// s3.reconcile.template_mismatch.
	ReconcileTemplateTolerance time.Duration `json:"reconcile.templateTolerance" default:"24h"`
	// How often a reconciliation pass runs.
	ReconcileInterval time.Duration `json:"reconcile.interval" default:"10m"`
	// How far below the watermark a pass lists (late-visible objects).
	ReconcileMargin time.Duration `json:"reconcile.margin" default:"5m"`
	// How old an object must be before a pass considers it settled.
	ReconcileSettle time.Duration `json:"reconcile.settle" default:"5m"`
	// The largest delivered set kept in every position (about 20 bytes per
	// object version delivered since the watermark). Over it the source runs
	// a pass early; if that does not bring it under, it stops with
	// s3.reconcile.set_limit. At most 65536.
	ReconcileMaxTracked int `json:"reconcile.maxTracked" default:"16384"`
	// The most object versions and delete markers under the prefix that
	// reconciliation lists in full each pass. Open refuses a larger prefix,
	// and a pass that finds more stops, with s3.reconcile.unbounded_listing.
	ReconcileMaxListedObjects int `json:"reconcile.maxListedObjects" default:"100000"`
}

// Values of mode and its settings.
const (
	ModeListing       = "listing"
	ModeNotifications = "notifications"

	ConfigKeyMode = "mode"

	EnvelopeDirect      = "direct"
	EnvelopeSNS         = "sns"
	EnvelopeEventBridge = "eventbridge"

	ReconcileWatermark = "watermark"
	ReconcileNone      = "none"
	RouteCheckSkip     = "skip"

	ProducerCloudTrail  = "cloudtrail"
	ProducerVPCFlowLogs = "vpc-flow-logs"
	ProducerLogpush     = "logpush"
	ProducerOther       = "other"
)

// ErrProducerUnverified is the stable error code of a reconcile.producer
// whose write-time key layout has not been verified against real objects
// (design D10).
var ErrProducerUnverified = errors.New("s3.reconcile.producer_unverified")

// verifiedProducers are the write-time producers whose key layout has been
// verified against real objects. Each is added by its own PR with the
// evidence (design D10); none is yet.
var verifiedProducers = map[string]bool{}

// validateNotifications checks the notification-mode settings that need no
// I/O. The order puts the loss-related refusals first, so their codes are
// what an operator sees.
func (c *Config) validateNotifications() error {
	invalid := func(format string, a ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrConfigInvalid}, a...)...)
	}
	if c.NotificationsQueueURL == "" {
		return invalid("notifications.queueURL is required with mode notifications")
	}
	switch c.NotificationsEnvelope {
	case EnvelopeDirect, EnvelopeSNS, EnvelopeEventBridge:
	case "":
		return invalid("notifications.envelope is required with mode notifications (direct, sns or eventbridge); it is never guessed")
	default:
		return invalid("notifications.envelope %q is not direct, sns or eventbridge", c.NotificationsEnvelope)
	}
	reconcile := c.NotificationsReconcile != ReconcileNone
	// Invariant 3: without reconciliation an object whose notification is
	// lost is never delivered; that is a named opt-in, never a default.
	// guard: unreconciled-needs-opt-in tests=TestConfig_Validate_Notifications
	if !reconcile && !c.NotificationsAllowUnreconciled {
		return invalid("notifications.reconcile none loses every object whose notification is lost (queue purged, message expired, routing changed); set notifications.allowUnreconciled true to accept that, or keep reconcile watermark")
	}
	if c.NotificationsRouteCheck == RouteCheckSkip && !reconcile {
		return invalid("notifications.routeCheck skip requires reconciliation: without the routing check, only reconciliation delivers objects that are not routed to the queue")
	}
	if c.NotificationsVerifyInterval <= 0 {
		return invalid("notifications.verifyInterval must be positive")
	}
	if !reconcile {
		return nil
	}
	return c.validateReconcile()
}

// validateReconcile checks the reconciliation settings (no I/O).
func (c *Config) validateReconcile() error {
	invalid := func(format string, a ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{ErrConfigInvalid}, a...)...)
	}
	switch c.ReconcileProducer {
	case ProducerCloudTrail, ProducerVPCFlowLogs, ProducerLogpush, ProducerOther:
	case "":
		return invalid("reconcile.producer is required with reconciliation (cloudtrail, vpc-flow-logs, logpush or other)")
	default:
		return invalid("reconcile.producer %q is not cloudtrail, vpc-flow-logs, logpush or other", c.ReconcileProducer)
	}
	writeTime := c.ReconcileProducer != ProducerOther
	// Invariant 3: a date template is only safe for a producer that dates
	// keys by write time and whose layout was verified against real objects
	// (D10); any other producer is refused, never assumed.
	// guard: producer-must-be-verified tests=TestConfig_Validate_Notifications
	if writeTime && !verifiedProducers[c.ReconcileProducer] {
		return fmt.Errorf("%w: reconcile.producer %s: its key layout has not been verified against real objects yet; use other with a prefix small enough to list in full",
			ErrProducerUnverified, c.ReconcileProducer)
	}
	if c.ReconcilePrefixTemplate != "" {
		if !writeTime {
			return invalid("reconcile.prefixTemplate is only allowed for a declared write-time producer (cloudtrail, vpc-flow-logs, logpush); with other the prefix is listed in full")
		}
		if err := checkPrefixTemplate(c.ReconcilePrefixTemplate); err != nil {
			return invalid("reconcile.prefixTemplate: %v", err)
		}
	}
	if _, err := time.LoadLocation(c.ReconcileTemplateTimeZone); err != nil {
		return invalid("reconcile.templateTimeZone %q is not a known time zone", c.ReconcileTemplateTimeZone)
	}
	switch {
	case c.ReconcileTemplateTolerance <= 0:
		return invalid("reconcile.templateTolerance must be positive")
	case c.ReconcileInterval <= 0:
		return invalid("reconcile.interval must be positive")
	case c.ReconcileMargin < 0 || c.ReconcileSettle < 0:
		return invalid("reconcile.margin and reconcile.settle must not be negative")
	case c.ReconcileMaxTracked < 1 || c.ReconcileMaxTracked > position.MaxDeliveredEntries:
		return invalid("reconcile.maxTracked: %d is outside 1 to %d", c.ReconcileMaxTracked, position.MaxDeliveredEntries)
	case c.ReconcileMaxListedObjects < 1 || c.ReconcileMaxListedObjects > maxListedBound:
		return invalid("reconcile.maxListedObjects: %d is outside 1 to %d", c.ReconcileMaxListedObjects, maxListedBound)
	}
	return nil
}

// checkPrefixTemplate requires {YYYY}, {MM} and {DD} once each, in that
// order, optionally {HH} after {DD}, and no other brace.
func checkPrefixTemplate(t string) error {
	rest := t
	var order []string
	for {
		i := strings.IndexByte(rest, '{')
		if i < 0 {
			if strings.ContainsRune(rest, '}') {
				return errors.New("an unmatched }")
			}
			break
		}
		if strings.ContainsRune(rest[:i], '}') {
			return errors.New("an unmatched }")
		}
		j := strings.IndexByte(rest[i:], '}')
		if j < 0 {
			return errors.New("an unmatched {")
		}
		tok := rest[i+1 : i+j]
		switch tok {
		case "YYYY", "MM", "DD", "HH":
		default:
			return fmt.Errorf("unknown token {%s} (use {YYYY}, {MM}, {DD}, {HH})", tok)
		}
		order = append(order, tok)
		rest = rest[i+j+1:]
	}
	got := strings.Join(order, ",")
	if got != "YYYY,MM,DD" && got != "YYYY,MM,DD,HH" {
		return fmt.Errorf("the tokens must be {YYYY}, {MM}, {DD} in that order, optionally followed by {HH}; got %q", got)
	}
	return nil
}

// maxListedBound caps reconcile.maxListedObjects: a pass holds the listed
// versions in memory (about 200 bytes each).
const maxListedBound = 5_000_000

// ErrConfigInvalid is the stable error code of a source configuration that
// passes the parameter specification but cannot be used.
var ErrConfigInvalid = errors.New("s3.source.config_invalid")

// ReaderConfig returns the reader settings. Unset values (a Config built in
// code rather than parsed with the specification's defaults) are the
// defaults.
func (c *Config) ReaderConfig() reader.Config {
	rc := reader.Config{Format: c.ReaderFormat, Compression: c.ReaderCompression, MaxRecordBytes: c.ReaderMaxRecordBytes, MaxRowGroupBytes: c.ReaderParquetMaxRowGroupBytes}
	if rc.Format == "" {
		rc.Format = reader.FormatObject
	}
	if rc.Compression == "" {
		rc.Compression = reader.CompressionNone
	}
	if rc.MaxRecordBytes == 0 {
		rc.MaxRecordBytes = reader.DefaultMaxRecordBytes
	}
	if rc.MaxRowGroupBytes == 0 {
		rc.MaxRowGroupBytes = reader.DefaultMaxRowGroupBytes
	}
	return rc
}

// Validate implements sdk.Validatable: the SDK calls it automatically after
// configuration parsing. It runs the middleware validations and the ones the
// parameter specifications cannot express, such as the aws.endpoint URL shape and
// the both-or-neither rule for the static AWS credentials.
func (c *Config) Validate(ctx context.Context) error {
	if err := c.DefaultSourceMiddleware.Validate(ctx); err != nil {
		return err
	}
	if c.LookbackPeriod < 0 {
		return fmt.Errorf("%s: must not be negative, got %v", ConfigKeyLookbackPeriod, c.LookbackPeriod)
	}
	if c.LookbackPeriod > MaxLookbackPeriod {
		return fmt.Errorf("%s: %v is above the maximum of %v; use a smaller value", ConfigKeyLookbackPeriod, c.LookbackPeriod, MaxLookbackPeriod)
	}
	if c.MaxEarlyObjects < 0 || c.MaxEarlyObjects > maxEarlyBound {
		return fmt.Errorf("%s: %d is outside 0 to %d", ConfigKeyMaxEarlyObjects, c.MaxEarlyObjects, maxEarlyBound)
	}
	if c.MaxTrackedUploads < 0 || c.MaxTrackedUploads > maxTrackedBound {
		return fmt.Errorf("%s: %d is outside 0 to %d", ConfigKeyMaxTrackedUploads, c.MaxTrackedUploads, maxTrackedBound)
	}
	if c.MaxSettledBytesPerPoll < 1 {
		return fmt.Errorf("%s: must be positive, got %d", ConfigKeyMaxSettledBytesPerPoll, c.MaxSettledBytesPerPoll)
	}
	if c.MaxPendingUploadAge < c.LookbackPeriod {
		return fmt.Errorf("%s: %v is below %s (%v); an upload younger than the lookback must always be tracked, so raise %s",
			ConfigKeyMaxPendingUploadAge, c.MaxPendingUploadAge, ConfigKeyLookbackPeriod, c.LookbackPeriod, ConfigKeyMaxPendingUploadAge)
	}
	if c.Mode == ModeNotifications {
		if err := c.validateNotifications(); err != nil {
			return err
		}
	}
	if err := c.ReaderConfig().Validate(); err != nil {
		return fmt.Errorf("%w: %s, %s, %s, %s: %w", ErrConfigInvalid, ConfigKeyReaderFormat, ConfigKeyReaderCompression,
			ConfigKeyReaderMaxRecordBytes, ConfigKeyReaderParquetMaxRowGroupBytes, err)
	}
	if err := config.ValidateEndpoint(c.AWSEndpoint); err != nil {
		return err
	}
	return c.ValidateAuth(ctx)
}
