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

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/conduitio/conduit-commons/lang"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/internal/logsafe"
	"github.com/conduitio/conduit-connector-s3/source/iterator"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

type Iterator interface {
	HasNext(ctx context.Context) bool
	Next(ctx context.Context) (opencdc.Record, error)
	Stop()
}

// Source connector
type Source struct {
	sdk.UnimplementedSource

	config   Config
	iterator Iterator
	client   *s3.Client
	auth     config.Auth
	// notif is the notification-mode iterator, which Ack reaches (nil in
	// listing mode).
	notif *iterator.NotificationIterator
}

// NewSource returns the source wrapped in the SDK middleware its
// configuration declares.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(newSource())
}

// newSource returns the source without the SDK middleware, with the
// middleware defaults this connector pins. Tests wrap it to put a stub between
// the middleware and the connector.
func newSource() *Source {
	return &Source{
		config: Config{
			DefaultSourceMiddleware: sdk.DefaultSourceMiddleware{
				// Pin the SDK's source batching off (sdk.batch.size 0, delay 0),
				// which is what this connector shipped with. Since SDK v0.18.0
				// the default is 100 (adaptive drain), and each S3 record holds a
				// whole object in memory (io.ReadAll), so read-ahead of up to
				// ~3x100 objects has no byte bound. Revisit when source batches
				// have one (design: docs/design-documents/
				// 20261027-default-source-batching.md in ConduitIO/conduit).
				// Non-nil pointers to 0 are what make specgen emit the zero
				// default into connector.yaml. TestSourceSpec_BatchingPinned
				// guards this.
				SourceWithBatch: sdk.SourceWithBatch{
					BatchSize:  lang.Ptr(0),
					BatchDelay: lang.Ptr(time.Duration(0)),
				},
				SourceWithSchemaExtraction: sdk.SourceWithSchemaExtraction{
					PayloadEnabled: lang.Ptr(false),
					KeyEnabled:     lang.Ptr(false),
				},
			},
		},
	}
}

func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open prepare the plugin to start sending records from the given position
func (s *Source) Open(ctx context.Context, rp opencdc.Position) error {
	s.config.LogEndpointWarnings(ctx)
	// Invariant 3: without the uploads listing a multipart upload longer than
	// lookbackPeriod is silently missed, which is what cdc.allowMissedUploads
	// accepts. Not accepting it, the source does not start.
	// guard: multipart-hold-off-refused tests=TestOpen_MultipartHoldOff
	if !s.config.MultipartHold && !s.config.AllowMissedUploads {
		return fmt.Errorf("%w: %s is false, which stops the source from tracking in-progress multipart uploads, so an upload that runs longer than %s is silently missed; "+
			"set %s back to true (the default; needs s3:ListBucketMultipartUploads), or set %s=true as well to accept the loss",
			ErrMultipartHoldDisabled, ConfigKeyMultipartHold, ConfigKeyLookbackPeriod, ConfigKeyMultipartHold, ConfigKeyAllowMissedUploads)
	}
	// Invariant 3: listing-mode change capture misses change events with no
	// error (limits b, c, e and f, see ErrListingLossy). It runs only when the
	// operator accepted that by name.
	// guard: listing-lossy-refused tests=^TestOpen_ListingLossy$
	if s.config.Mode != ModeNotifications {
		if !s.config.AllowLossyListing {
			return fmt.Errorf("%w: %s", ErrListingLossy, listingLossyMessage(s.config.LookbackPeriod)+
				"; use "+ConfigKeyMode+": "+ModeNotifications+" for lossless change capture, or set "+ConfigKeyAllowLossyListing+"=true to accept the loss (ConduitIO/conduit-connector-s3#1183)")
		}
		sdk.Logger(ctx).Error().Str("code", ErrListingLossy.Error()).Dur(ConfigKeyLookbackPeriod, s.config.LookbackPeriod).
			Msg(ConfigKeyAllowLossyListing + " is true: " + listingLossyMessage(s.config.LookbackPeriod) + "; these change events are lost without an error. " +
				ConfigKeyMode + ": " + ModeNotifications + " captures them (ConduitIO/conduit-connector-s3#1183)")
	}
	s.logLookbackWarnings(ctx)
	if err := checkBucketName(s.config.AWSBucket); err != nil {
		return err
	}

	client, auth, err := config.NewS3Client(ctx, s.config.ClientParams(), config.PurposeOpen)
	if err != nil {
		return err
	}
	s.client, s.auth = client, auth

	// check if bucket exists
	err = s.bucketExists(ctx, s.config.AWSBucket)
	if err != nil {
		return s.auth.Scrub(ctx, err)
	}
	if s.config.Mode == ModeNotifications {
		return s.openNotifications(ctx, rp)
	}
	if err := s.probeListings(ctx); err != nil {
		return err
	}
	// Invariant 6: an unversioned bucket would report deletes never and
	// overwrites as creates; Open refuses it (see checkVersioning).
	// guard: unversioned-bucket-refused tests=TestOpen_Versioning
	if err := s.checkVersioning(ctx); err != nil {
		return err
	}

	// A position inside an object (v3) holds the object's own position; the
	// inner iterator resumes from that, and the reader delivers the rest of
	// the object first.
	cursor, innerPos, err := iterator.SplitPosition(rp)
	if err != nil {
		return err
	}
	combined, err := iterator.NewCombinedIterator(ctx, iterator.CombinedConfig{
		Bucket:                 s.config.AWSBucket,
		Prefix:                 s.config.Prefix,
		PollingPeriod:          s.config.PollingPeriod,
		Lookback:               s.config.LookbackPeriod,
		MultipartHold:          s.config.MultipartHold,
		MaxTrackedUploads:      s.config.MaxTrackedUploads,
		MaxPendingUploadAge:    s.config.MaxPendingUploadAge,
		AllowMissedUploads:     s.config.AllowMissedUploads,
		CheckVersioning:        s.versioningRecheck(),
		MaxEarlyObjects:        s.config.MaxEarlyObjects,
		MaxSettledBytesPerPoll: int64(s.config.MaxSettledBytesPerPoll),
	}, s.client, innerPos)
	if err != nil {
		// The iterator lists the bucket at creation, so this can carry AWS
		// identity details (AccessDenied with the assumed-role ARN).
		return fmt.Errorf("couldn't create a combined iterator: %w", s.auth.Scrub(ctx, err))
	}
	s.iterator = combined
	// The default reader passes objects through untouched, so a pipeline
	// that does not set reader.* reads exactly as before. A cursor is
	// resolved whatever the reader: the records after it are not delivered
	// yet.
	if rcfg := s.config.ReaderConfig(); !rcfg.PassThrough() || cursor != nil {
		s.iterator = iterator.NewReaderIterator(rcfg, s.config.AWSBucket, s.client, combined, cursor, sdk.Logger(ctx))
	}
	return nil
}

// Read gets the next object from the S3 bucket
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	if !s.iterator.HasNext(ctx) {
		return opencdc.Record{}, sdk.ErrBackoffRetry
	}
	r, err := s.iterator.Next(ctx)
	if err != nil {
		return opencdc.Record{}, s.auth.Scrub(ctx, err)
	}
	return r, nil
}

func (s *Source) Teardown(_ context.Context) error {
	if s.iterator != nil {
		s.iterator.Stop()
	}
	return nil
}

func (s *Source) bucketExists(ctx context.Context, bucketName string) error {
	// check if the bucket exists
	_, err := s.client.HeadBucket(ctx, &s3.HeadBucketInput{
		Bucket: aws.String(bucketName),
	})
	return err
}

func (s *Source) Ack(ctx context.Context, position opencdc.Position) error {
	// A position holds the object key, so only its size and a hash are logged.
	sdk.Logger(ctx).Debug().Int("position_size", len(position)).Str("position_hash", logsafe.KeyHash(position)).Msg("got ack")
	if s.notif != nil {
		// Notification mode deletes a queue message once every record of
		// every object it names is acked.
		return s.auth.Scrub(ctx, s.notif.Ack(ctx, position))
	}
	return nil // listing mode keeps nothing upstream to acknowledge
}

// ErrStoreUnsupported is the stable error code of a store whose listing does
// not support listing-based change capture.
var ErrStoreUnsupported = errors.New("s3.source.store_unsupported")

// ErrListingLossy is the stable error code of a source in listing mode (the
// default) without cdc.allowLossyListing. Listing-based change capture misses
// change events silently, so Open refuses it unless the operator accepts the
// loss by name; mode: notifications is the lossless alternative.
var ErrListingLossy = errors.New("s3.source.listing_lossy")

// listingLossyMessage names what listing-mode change capture misses. The
// letters match the limits listed in the README and in
// ConduitIO/conduit-connector-s3#1150 and #1183.
func listingLossyMessage(lookback time.Duration) string {
	b := fmt.Sprintf("(b) an object that becomes visible later than %s (%v) after its LastModified, through replica lag, a slow PUT or a restore, is never delivered", ConfigKeyLookbackPeriod, lookback)
	if lookback == 0 {
		b = fmt.Sprintf("(b) with %s 0, any object that becomes visible after its LastModified (replica lag, a slow PUT, a restore) can be missed", ConfigKeyLookbackPeriod)
	}
	return "listing-mode change capture misses change events: " + b +
		"; (c) an identical re-put of an object within the same second is not seen" +
		"; (e) in a versioned bucket, versions written and superseded within one poll are collapsed to the latest" +
		"; (f) an undelete (a removed delete marker) and a permanent delete of the latest version are not emitted"
}

// ErrMultipartHoldDisabled is the stable error code of a source configured
// with cdc.multipartHold=false and without cdc.allowMissedUploads.
var ErrMultipartHoldDisabled = errors.New("s3.source.multipart_hold_disabled")

// ErrBucketUnversioned is the stable error code of a source opened on a bucket
// whose versioning is not enabled (never enabled, or suspended). Change capture
// reads the versions listing: without versions a delete is never reported and
// an overwrite is reported as a create.
var ErrBucketUnversioned = errors.New("s3.source.bucket_unversioned")

// ErrVersioningUnverifiable is the stable error code of a source that could
// not read the bucket's versioning state (permission denied, or the store does
// not answer GetBucketVersioning), so it cannot tell whether change capture is
// safe.
var ErrVersioningUnverifiable = errors.New("s3.source.versioning_unverifiable")

func (s *Source) logLookbackWarnings(ctx context.Context) {
	lb := s.config.LookbackPeriod
	log := sdk.Logger(ctx).Warn().Dur(ConfigKeyLookbackPeriod, lb)
	switch {
	case lb == 0:
		// Covered by the error-level line of cdc.allowLossyListing, without
		// which Open refuses listing mode.
	case lb < MinExactLookback:
		log.Str("code", "s3.source.lookback_short").Dur("supported_minimum", MinExactLookback).
			Msg("lookbackPeriod below 30s is deprecated and will be rejected in a later release: it gives almost no tolerance for late-visible objects (the store's Date is rounded down by up to a second, and a listing takes time of its own)")
	case lb > WarnLookbackPeriod:
		log.Msg("lookbackPeriod is large: new objects that do not fit cdc.maxEarlyObjects wait up to this long before they are delivered")
	}
	if !s.config.MultipartHold {
		sdk.Logger(ctx).Warn().Str("code", "s3.source.multipart_hold_disabled").
			Msg("cdc.multipartHold is false: a multipart upload that runs longer than lookbackPeriod is stamped with its start time and can be missed. Exact resume is not claimed for this setting")
	}
}

// checkBucketName rejects S3 Express One Zone directory buckets: they have no
// versions listing and do not list in key order.
func checkBucketName(bucket string) error {
	if strings.HasSuffix(bucket, "--x-s3") {
		return fmt.Errorf("%w: %q is an S3 Express One Zone directory bucket, which cannot be read with listing-based change capture (no versions listing, no key order); use a general purpose bucket", ErrStoreUnsupported, bucket)
	}
	return nil
}

// probeListings checks, once at Open, that the store supports the listings
// change capture needs and that the credentials may use them. A failure here
// is cheaper to act on than an iterator that stops later.
func (s *Source) probeListings(ctx context.Context) error {
	_, err := s.client.ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket: aws.String(s.config.AWSBucket), Prefix: aws.String(s.config.Prefix), MaxKeys: aws.Int32(1),
	})
	if err != nil {
		switch apiCode(err) {
		case "NotImplemented", "MethodNotAllowed", "InvalidRequest":
			return fmt.Errorf("%w: the store does not support ListObjectVersions (%s), which change capture needs; tested stores are AWS S3 and MinIO: %w", ErrStoreUnsupported, apiCode(err), err)
		case codeAccessDenied:
			return fmt.Errorf("listing object versions was denied; grant s3:ListBucketVersions on bucket %q: %w", s.config.AWSBucket, err)
		}
		return fmt.Errorf("could not list object versions: %w", err)
	}
	if !s.config.MultipartHold {
		return nil
	}
	_, err = s.client.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{
		Bucket: aws.String(s.config.AWSBucket), Prefix: aws.String(s.config.Prefix), MaxUploads: aws.Int32(1),
	})
	if err != nil {
		if apiCode(err) == codeAccessDenied {
			return fmt.Errorf("%w: listing in-progress multipart uploads under %q was denied; grant s3:ListBucketMultipartUploads, or set %s to false together with %s=true (lossy for multipart uploads longer than %s): %w",
				iterator.ErrMultipartListingDenied, s.config.Prefix, ConfigKeyMultipartHold, ConfigKeyAllowMissedUploads, ConfigKeyLookbackPeriod, err)
		}
		return fmt.Errorf("could not list multipart uploads: %w", err)
	}
	return nil
}

// codeAccessDenied is the S3 error code of a missing permission.
const codeAccessDenied = "AccessDenied"

func apiCode(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}

// checkVersioning verifies at Open that the bucket has versioning enabled.
// Every source runs change capture once its snapshot is done, and on an
// unversioned bucket (or a suspended one, where new writes replace the null
// version) change capture misreports: a delete is never emitted and an
// overwrite is emitted as a create.
//
// Invariant 6: a silently changed event type is not acceptable, so Open fails
// closed. When it cannot tell whether the bucket is versioned, it also stops.
// cdc.allowUnversionedBucket accepts the loss; the check still runs then, to
// warn only when it applies, but its failure does not stop Open.
// The guard is marked where Open calls it (unversioned-bucket-refused).
func (s *Source) checkVersioning(ctx context.Context) error {
	out, err := s.client.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: aws.String(s.config.AWSBucket)})
	if err != nil {
		err = s.auth.Scrub(ctx, err)
		if s.config.AllowUnversionedBucket {
			sdk.Logger(ctx).Warn().Str("code", "s3.source.versioning_unverified").Str("error_code", apiCode(err)).
				Msg("cdc.allowUnversionedBucket is true and the bucket's versioning could not be read: if the bucket is not versioned, deletes are not captured and overwrites are emitted as creates")
			return nil
		}
		if apiCode(err) == codeAccessDenied {
			return fmt.Errorf("%w: reading the versioning state of bucket %q was denied; grant s3:GetBucketVersioning, or set %s=true to run without the check (deletes and updates are lost on an unversioned bucket): %w",
				ErrVersioningUnverifiable, s.config.AWSBucket, ConfigKeyAllowUnversionedBucket, err)
		}
		return fmt.Errorf("%w: could not read the versioning state of bucket %q (GetBucketVersioning); set %s=true to run without the check (deletes and updates are lost on an unversioned bucket): %w",
			ErrVersioningUnverifiable, s.config.AWSBucket, ConfigKeyAllowUnversionedBucket, err)
	}
	if out.Status == types.BucketVersioningStatusEnabled {
		return nil
	}
	state := "not enabled"
	if out.Status == types.BucketVersioningStatusSuspended {
		state = "suspended"
	}
	if s.config.AllowUnversionedBucket {
		sdk.Logger(ctx).Warn().Str("code", "s3.source.unversioned_bucket_allowed").Str("versioning", state).
			Msg("cdc.allowUnversionedBucket is true and the bucket's versioning is " + state + ": deletes are not captured and overwrites are emitted as creates")
		return nil
	}
	return fmt.Errorf("%w: versioning of bucket %q is %s, so change capture would never report a delete and would report an overwrite as a create; enable versioning on the bucket, or set %s=true to accept that",
		ErrBucketUnversioned, s.config.AWSBucket, state, ConfigKeyAllowUnversionedBucket)
}

// versioningRecheck is the check change capture runs before every poll:
// versioning can be suspended while the pipeline runs, and from then on an
// overwrite replaces the null version and a delete marker replaces it too, so
// events change silently. nil when cdc.allowUnversionedBucket accepts that
// (the check ran once at Open to warn).
//
// Window: GetBucketVersioning has no history, so a suspension that starts and
// ends between two checks is unseen. The gap is the duration of a poll plus
// pollingPeriod, plus any time the source is down, paused or in restart
// backoff; a suspend and restore inside the snapshot is also unseen. The harm
// is a null version replaced unseen and an overwrite labelled a create.
// The guard is marked where change capture runs the check before each poll
// (versioning-recheck, source/iterator/cdc_iterator.go).
func (s *Source) versioningRecheck() func(ctx context.Context) error {
	if s.config.AllowUnversionedBucket {
		return nil
	}
	return s.checkVersioning
}
