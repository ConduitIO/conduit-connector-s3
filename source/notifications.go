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

package source

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/source/iterator"
	"github.com/conduitio/conduit-connector-s3/source/notify"
	"github.com/conduitio/conduit-connector-s3/source/position"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// ErrAmbientUnsupported is the stable error code of notification mode with
// ambient credentials. The ambient-credential policy covers the S3 client
// only; extending it to SQS, SNS and EventBridge is its own change (design
// D8). Until then notification mode needs static keys.
var ErrAmbientUnsupported = errors.New("s3.notification.ambient_unsupported")

// startNow is the notifications.start value that skips the bucket's existing
// objects (DeVaris's approval, 2026-12-15, on ConduitIO/conduit#3799).
const startNow = "now"

// openNotifications opens notification mode (design 1b): the checks at
// Open, then the iterator that runs the snapshot (unless start is now) and
// watches the queue.
func (s *Source) openNotifications(ctx context.Context, rp opencdc.Position) error {
	if s.auth.Ambient() {
		return fmt.Errorf("%w: notification mode needs aws.accessKeyId and aws.secretAccessKey; the ambient-credential policy does not cover SQS, SNS and EventBridge yet", ErrAmbientUnsupported)
	}
	if err := s.checkNotificationVersioning(ctx); err != nil {
		return err
	}
	cursor, innerPos, err := iterator.SplitPosition(rp)
	if err != nil {
		return err
	}
	parsed, err := position.Parse(innerPos)
	if err != nil {
		return err
	}
	state, err := position.StartNotifications(parsed)
	if err != nil {
		return err
	}
	if state.Snapshot != nil && state.Snapshot.Cut.IsZero() && s.config.NotificationsStart == startNow {
		// Named opt-in: the existing objects are not delivered.
		sdk.Logger(ctx).Warn().Str("code", "s3.notification.start_now").
			Msg("notifications.start is now: the objects already in the bucket are not delivered; only objects notified from now on are")
		state = position.NotificationV4{W: time.Now().UTC().Truncate(time.Millisecond)}
	}

	p := s.config.ClientParams()
	// The same static or assumed credentials as the S3 client.
	awsCfg, err := config.AWSConfig(ctx, p)
	if err != nil {
		return err
	}
	endpoint := func() *string {
		if p.Endpoint != "" {
			return aws.String(p.Endpoint)
		}
		return nil
	}()
	sqsc := sqs.NewFromConfig(awsCfg, func(o *sqs.Options) { o.BaseEndpoint = endpoint })
	snsc := sns.NewFromConfig(awsCfg, func(o *sns.Options) { o.BaseEndpoint = endpoint })
	evc := eventbridge.NewFromConfig(awsCfg, func(o *eventbridge.Options) { o.BaseEndpoint = endpoint })

	queues := []string{s.config.NotificationsQueueURL}
	if s.config.NotificationsRedriveQueueURL != "" {
		queues = append(queues, s.config.NotificationsRedriveQueueURL)
	}
	verify := func(ctx context.Context) (notify.QueueInfo, error) {
		info, err := notify.CheckQueue(ctx, sqsc, s.config.NotificationsQueueURL, s.config.NotificationsRedriveQueueURL)
		if err != nil {
			return info, err
		}
		if s.config.NotificationsRouteCheck == RouteCheckSkip {
			return info, nil
		}
		return info, notify.CheckRoute(ctx, notify.Route{
			Envelope: s.config.NotificationsEnvelope, Bucket: s.config.AWSBucket, Prefix: s.config.Prefix,
			QueueARN: info.ARN, Deletes: !s.config.NotificationsObjectsImmutable,
		}, s.client, snsc, evc)
	}
	info, err := verify(ctx)
	if err != nil {
		return s.auth.Scrub(ctx, err)
	}
	if err := s.checkRetention(ctx, state, info.Retention, time.Now()); err != nil {
		return err
	}
	rc, err := s.reconcileConfig(ctx)
	if err != nil {
		return err
	}
	n := iterator.NewNotificationIterator(iterator.NotificationConfig{
		Bucket: s.config.AWSBucket, Prefix: s.config.Prefix, Queues: queues, Envelope: s.config.NotificationsEnvelope,
		ObjectsImmutable: s.config.NotificationsObjectsImmutable, MaxTracked: s.config.ReconcileMaxTracked,
		RetentionAtRisk: info.Retention / 2, VerifyInterval: s.config.NotificationsVerifyInterval,
		Verify:    func(ctx context.Context) error { _, err := verify(ctx); return s.auth.Scrub(ctx, err) },
		Reconcile: rc,
		Snapshot: iterator.SnapshotConfig{
			Bucket: s.config.AWSBucket, Prefix: s.config.Prefix, Lookback: s.config.LookbackPeriod,
			MultipartHold: s.config.MultipartHold, MaxTrackedUploads: s.config.MaxTrackedUploads,
			MaxPendingUploadAge: s.config.MaxPendingUploadAge, AllowMissedUploads: s.config.AllowMissedUploads,
		},
	}, sqsc, s.client, state, sdk.Logger(ctx))
	s.notif = n
	s.iterator = n
	if rcfg := s.config.ReaderConfig(); !rcfg.PassThrough() || cursor != nil {
		s.iterator = iterator.NewReaderIterator(rcfg, s.config.AWSBucket, s.client, n, cursor, sdk.Logger(ctx))
	}
	return nil
}

// reconcileConfig builds the reconciliation settings, nil when
// reconciliation is off (notifications.reconcile none with
// notifications.allowUnreconciled, checked by Validate). Without a date
// template the prefix is listed in full each pass, so Open refuses a prefix
// larger than reconcile.maxListedObjects.
func (s *Source) reconcileConfig(ctx context.Context) (*iterator.ReconcileConfig, error) {
	if s.config.NotificationsReconcile == ReconcileNone {
		return nil, nil
	}
	rc := &iterator.ReconcileConfig{
		Interval: s.config.ReconcileInterval, Margin: s.config.ReconcileMargin, Settle: s.config.ReconcileSettle,
		MaxListed: s.config.ReconcileMaxListedObjects, Tolerance: s.config.ReconcileTemplateTolerance,
		Multipart: s.config.MultipartHold, MaxPending: s.config.MaxPendingUploadAge, AllowMissedUploads: s.config.AllowMissedUploads,
	}
	if s.config.ReconcilePrefixTemplate != "" {
		t, err := notify.ParseTemplate(s.config.ReconcilePrefixTemplate, s.config.ReconcileTemplateTimeZone)
		if err != nil {
			return nil, fmt.Errorf("%w: reconcile.prefixTemplate: %w", ErrConfigInvalid, err)
		}
		rc.Template = t
		return rc, nil
	}
	if err := iterator.CheckListable(ctx, s.client, s.config.AWSBucket, s.config.Prefix, rc.MaxListed); err != nil {
		return nil, s.auth.Scrub(ctx, err)
	}
	return rc, nil
}

// checkNotificationVersioning requires a versioned bucket unless the
// objects are declared immutable.
func (s *Source) checkNotificationVersioning(ctx context.Context) error {
	// Invariant 6: without versioning a notified object can be overwritten
	// before it is read, and the source would deliver the new bytes as the
	// notified object; only objects declared immutable may skip versioning.
	// guard: notification-versioning-or-immutable tests=TestCheckNotificationVersioning
	if !s.config.NotificationsObjectsImmutable {
		return s.checkVersioning(ctx)
	}
	return nil
}

// checkRetention decides what a stop longer than the queue's retention
// means: reconciliation recovers the objects of expired messages; without
// it the source stops.
func (s *Source) checkRetention(ctx context.Context, state position.NotificationV4, retention time.Duration, now time.Time) error {
	if state.Snapshot != nil || !notify.RetentionExceeded(state.LastReceive, now, retention) {
		return nil
	}
	// Invariant 3: messages may have expired while the pipeline was
	// stopped. Reconciliation delivers their objects from the watermark;
	// without it nothing would, so the source stops.
	// guard: retention-exceeded-without-reconcile-stops tests=TestCheckRetention
	if s.config.NotificationsReconcile == ReconcileNone {
		return fmt.Errorf("%w: the pipeline last received at %s, longer ago than the queue keeps messages (%s); notifications may have expired and reconciliation is off, so their objects would be lost; reset the position to start over with a snapshot",
			notify.ErrRetentionExceeded, state.LastReceive.Format(time.RFC3339), retention)
	}
	sdk.Logger(ctx).Warn().Str("code", notify.ErrRetentionExceeded.Error()).Time("last_receive", state.LastReceive).Dur("retention", retention).
		Msg("the pipeline was stopped longer than the queue keeps messages; reconciliation delivers the objects of any expired notification")
	return nil
}
