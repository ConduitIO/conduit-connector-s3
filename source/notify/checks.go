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

package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/aws/smithy-go"
)

// Stable error codes of the queue and routing checks (design 1b, "Queue
// checks at Open and every notifications.verifyInterval").
var (
	// ErrQueueRedrive: the queue has a redrive policy, so repeated receives
	// can move a notification to a dead-letter queue the source does not
	// read. Refused unless that queue is configured as
	// notifications.redriveQueueURL.
	ErrQueueRedrive = errors.New("s3.notification.queue_redrive")
	// ErrRetentionExceeded: the pipeline was stopped longer than the queue
	// keeps messages, so notifications may have expired.
	ErrRetentionExceeded = errors.New("s3.notification.retention_exceeded")
	// ErrUnrouted: the bucket does not route every configured event under
	// the prefix to this queue.
	ErrUnrouted = errors.New("s3.notification.unrouted")
	// ErrRouteUnverifiable: the routing could not be read (access denied).
	ErrRouteUnverifiable = errors.New("s3.notification.route_unverifiable")
)

// CodeRetentionAtRisk is the log code of the running alert: the oldest
// message seen is older than half the retention period.
const CodeRetentionAtRisk = "s3.notification.retention_at_risk"

// attrTrue is how SQS and SNS write a true attribute.
const attrTrue = "true"

// QueueAPI is the part of the SQS client the checks use.
type QueueAPI interface {
	GetQueueAttributes(ctx context.Context, in *sqs.GetQueueAttributesInput, opts ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error)
}

// QueueInfo is what the checks learned about the queue.
type QueueInfo struct {
	ARN       string
	Retention time.Duration
}

// CheckQueue reads the queue's attributes and refuses a FIFO queue (S3
// cannot notify one, premise N5) and a redrive policy whose dead-letter queue
// is not read as redriveURL.
func CheckQueue(ctx context.Context, q QueueAPI, queueURL, redriveURL string) (QueueInfo, error) {
	out, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(queueURL), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameAll}})
	if err != nil {
		return QueueInfo{}, fmt.Errorf("could not read the queue's attributes: %w", err)
	}
	a := out.Attributes
	info := QueueInfo{ARN: a[string(sqstypes.QueueAttributeNameQueueArn)]}
	if a[string(sqstypes.QueueAttributeNameFifoQueue)] == attrTrue {
		return info, fmt.Errorf("%w: the queue is a FIFO queue, which S3 cannot send notifications to; use a standard queue", ErrUnrouted)
	}
	secs, err := strconv.Atoi(a[string(sqstypes.QueueAttributeNameMessageRetentionPeriod)])
	if err != nil || secs <= 0 {
		return info, fmt.Errorf("the queue reports no usable MessageRetentionPeriod")
	}
	info.Retention = time.Duration(secs) * time.Second
	if rp := a[string(sqstypes.QueueAttributeNameRedrivePolicy)]; rp != "" {
		var p struct {
			DeadLetterTargetArn string `json:"deadLetterTargetArn"`
		}
		if err := json.Unmarshal([]byte(rp), &p); err != nil || p.DeadLetterTargetArn == "" {
			return info, fmt.Errorf("%w: the queue's redrive policy does not parse; refusing rather than assuming no dead-letter queue", ErrQueueRedrive)
		}
		// Invariant 3: a notification moved to a dead-letter queue the
		// source never reads is lost to it.
		// guard: redrive-dlq-must-be-read tests=TestCheckQueue
		if redriveURL == "" {
			return info, fmt.Errorf("%w: the queue moves messages to a dead-letter queue after repeated receives, where the source never reads them; set notifications.redriveQueueURL to that queue, or remove the redrive policy", ErrQueueRedrive)
		}
		d, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(redriveURL), AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameQueueArn}})
		if err != nil {
			return info, fmt.Errorf("could not read the redrive queue's attributes: %w", err)
		}
		if got := d.Attributes[string(sqstypes.QueueAttributeNameQueueArn)]; got != p.DeadLetterTargetArn {
			return info, fmt.Errorf("%w: notifications.redriveQueueURL is not the queue the redrive policy moves messages to", ErrQueueRedrive)
		}
	}
	return info, nil
}

// RetentionMargin is how close to the retention period a stop may come
// before Open treats messages as possibly expired: a tenth of the period,
// at least five minutes (attribute changes can take up to 15 minutes to
// apply, premise N5's API reference).
func RetentionMargin(retention time.Duration) time.Duration {
	m := retention / 10
	if m < 5*time.Minute {
		m = 5 * time.Minute
	}
	return m
}

// RetentionExceeded reports whether a pipeline last received at lastReceive
// may have lost messages to expiry by now. A pipeline that never received
// has nothing to lose yet.
func RetentionExceeded(lastReceive, now time.Time, retention time.Duration) bool {
	if lastReceive.IsZero() {
		return false
	}
	return now.Sub(lastReceive) > retention-RetentionMargin(retention)
}

// BucketAPI is the part of the S3 client the routing check uses.
type BucketAPI interface {
	GetBucketNotificationConfiguration(ctx context.Context, in *s3.GetBucketNotificationConfigurationInput, opts ...func(*s3.Options)) (*s3.GetBucketNotificationConfigurationOutput, error)
}

// SNSAPI is the part of the SNS client the routing check uses.
type SNSAPI interface {
	ListSubscriptionsByTopic(ctx context.Context, in *sns.ListSubscriptionsByTopicInput, opts ...func(*sns.Options)) (*sns.ListSubscriptionsByTopicOutput, error)
	GetSubscriptionAttributes(ctx context.Context, in *sns.GetSubscriptionAttributesInput, opts ...func(*sns.Options)) (*sns.GetSubscriptionAttributesOutput, error)
}

// EventsAPI is the part of the EventBridge client the routing check uses.
type EventsAPI interface {
	ListRuleNamesByTarget(ctx context.Context, in *eventbridge.ListRuleNamesByTargetInput, opts ...func(*eventbridge.Options)) (*eventbridge.ListRuleNamesByTargetOutput, error)
	DescribeRule(ctx context.Context, in *eventbridge.DescribeRuleInput, opts ...func(*eventbridge.Options)) (*eventbridge.DescribeRuleOutput, error)
	TestEventPattern(ctx context.Context, in *eventbridge.TestEventPatternInput, opts ...func(*eventbridge.Options)) (*eventbridge.TestEventPatternOutput, error)
}

// Route describes what the routing check must prove.
type Route struct {
	Envelope string
	Bucket   string
	Prefix   string
	QueueARN string
	// Deletes: deletes must be routed too (false when objects are
	// immutable, notifications.objectsImmutable).
	Deletes bool
}

func isDenied(err error) bool {
	var ae smithy.APIError
	if errors.As(err, &ae) {
		switch ae.ErrorCode() {
		case "AccessDenied", "AccessDeniedException", "AuthorizationError":
			return true
		}
	}
	return false
}

func unverifiable(what string, err error) error {
	return fmt.Errorf("%w: %s was denied, so the source cannot tell whether the bucket routes its notifications to the queue; grant the permission, or set notifications.routeCheck skip (requires reconciliation): %w", ErrRouteUnverifiable, what, err)
}

// CheckRoute proves that the bucket routes every created object (and every
// delete, with r.Deletes) under r.Prefix to the queue, through the
// configured envelope. A permission it lacks is ErrRouteUnverifiable, a route
// it cannot find is ErrUnrouted; it never assumes.
func CheckRoute(ctx context.Context, r Route, b BucketAPI, n SNSAPI, e EventsAPI) error {
	cfg, err := b.GetBucketNotificationConfiguration(ctx, &s3.GetBucketNotificationConfigurationInput{Bucket: aws.String(r.Bucket)})
	if err != nil {
		if isDenied(err) {
			return unverifiable("s3:GetBucketNotification", err)
		}
		return fmt.Errorf("could not read the bucket's notification configuration: %w", err)
	}
	var cov coverage
	switch r.Envelope {
	case EnvelopeDirect:
		for _, q := range cfg.QueueConfigurations {
			if aws.ToString(q.QueueArn) == r.QueueARN && coversPrefix(q.Filter, r.Prefix) {
				cov.add(q.Events)
			}
		}
		// SNS with raw message delivery delivers the direct body (N1).
		if err := cov.addTopics(ctx, cfg.TopicConfigurations, r, n, true); err != nil {
			return err
		}
	case EnvelopeSNS:
		if err := cov.addTopics(ctx, cfg.TopicConfigurations, r, n, false); err != nil {
			return err
		}
	case EnvelopeEventBridge:
		if cfg.EventBridgeConfiguration == nil {
			return fmt.Errorf("%w: the bucket does not send events to EventBridge", ErrUnrouted)
		}
		return checkEventBridge(ctx, r, e)
	default:
		return fmt.Errorf("unknown envelope %q", r.Envelope)
	}
	// Invariant 3: an object event the bucket never sends to the queue is
	// never delivered; the routing must cover every event under the prefix.
	// guard: route-must-cover-events tests=TestCheckRoute
	if missing := cov.missing(r.Deletes); missing != "" {
		return fmt.Errorf("%w: no notification sends %s events for every key under prefix %q to the queue through envelope %s", ErrUnrouted, missing, r.Prefix, r.Envelope)
	}
	return nil
}

type coverage struct {
	created, put, post, copied, multipart bool
	removed, del, marker                  bool
}

func (c *coverage) add(events []s3types.Event) {
	for _, ev := range events {
		switch string(ev) {
		case "s3:ObjectCreated:*":
			c.created = true
		case "s3:ObjectCreated:Put":
			c.put = true
		case "s3:ObjectCreated:Post":
			c.post = true
		case "s3:ObjectCreated:Copy":
			c.copied = true
		case "s3:ObjectCreated:CompleteMultipartUpload":
			c.multipart = true
		case "s3:ObjectRemoved:*":
			c.removed = true
		case "s3:ObjectRemoved:Delete":
			c.del = true
		case "s3:ObjectRemoved:DeleteMarkerCreated":
			c.marker = true
		}
	}
}

func (c *coverage) missing(deletes bool) string {
	allCreated := c.created || (c.put && c.post && c.copied && c.multipart)
	allRemoved := c.removed || (c.del && c.marker)
	switch {
	case !allCreated:
		return "ObjectCreated"
	case deletes && !allRemoved:
		return "ObjectRemoved"
	}
	return ""
}

func (c *coverage) addTopics(ctx context.Context, topics []s3types.TopicConfiguration, r Route, n SNSAPI, raw bool) error {
	for _, t := range topics {
		if !coversPrefix(t.Filter, r.Prefix) {
			continue
		}
		ok, err := subscribed(ctx, n, aws.ToString(t.TopicArn), r.QueueARN, raw)
		if err != nil {
			return err
		}
		if ok {
			c.add(t.Events)
		}
	}
	return nil
}

func subscribed(ctx context.Context, n SNSAPI, topic, queue string, raw bool) (bool, error) {
	var token *string
	for {
		out, err := n.ListSubscriptionsByTopic(ctx, &sns.ListSubscriptionsByTopicInput{TopicArn: aws.String(topic), NextToken: token})
		if err != nil {
			if isDenied(err) {
				return false, unverifiable("sns:ListSubscriptionsByTopic", err)
			}
			return false, fmt.Errorf("could not list the topic's subscriptions: %w", err)
		}
		for _, s := range out.Subscriptions {
			if aws.ToString(s.Protocol) != "sqs" || aws.ToString(s.Endpoint) != queue {
				continue
			}
			a, err := n.GetSubscriptionAttributes(ctx, &sns.GetSubscriptionAttributesInput{SubscriptionArn: s.SubscriptionArn})
			if err != nil {
				if isDenied(err) {
					return false, unverifiable("sns:GetSubscriptionAttributes", err)
				}
				return false, fmt.Errorf("could not read the subscription's attributes: %w", err)
			}
			if (a.Attributes["RawMessageDelivery"] == attrTrue) == raw {
				return true, nil
			}
		}
		if out.NextToken == nil {
			return false, nil
		}
		token = out.NextToken
	}
}

// coversPrefix reports whether every key under prefix passes the filter: no
// suffix rule, and the filter's prefix (if any) is a prefix of it.
func coversPrefix(f *s3types.NotificationConfigurationFilter, prefix string) bool {
	if f == nil || f.Key == nil {
		return true
	}
	for _, rule := range f.Key.FilterRules {
		v := aws.ToString(rule.Value)
		switch strings.ToLower(string(rule.Name)) {
		case "prefix":
			if !strings.HasPrefix(prefix, v) {
				return false
			}
		case "suffix":
			if v != "" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// checkEventBridge tests each enabled rule that targets the queue with
// sample events shaped as S3 sends them (premise N1) for keys under the
// prefix. The samples are a probe, not a proof over every key; they include
// a nested key and an unusual suffix to catch narrower patterns.
func checkEventBridge(ctx context.Context, r Route, e EventsAPI) error {
	var rules []string
	var token *string
	for {
		out, err := e.ListRuleNamesByTarget(ctx, &eventbridge.ListRuleNamesByTargetInput{TargetArn: aws.String(r.QueueARN), NextToken: token})
		if err != nil {
			if isDenied(err) {
				return unverifiable("events:ListRuleNamesByTarget", err)
			}
			return fmt.Errorf("could not list the EventBridge rules targeting the queue: %w", err)
		}
		rules = append(rules, out.RuleNames...)
		if out.NextToken == nil {
			break
		}
		token = out.NextToken
	}
	var patterns []string
	for _, name := range rules {
		d, err := e.DescribeRule(ctx, &eventbridge.DescribeRuleInput{Name: aws.String(name)})
		if err != nil {
			if isDenied(err) {
				return unverifiable("events:DescribeRule", err)
			}
			return fmt.Errorf("could not describe EventBridge rule: %w", err)
		}
		if string(d.State) == "ENABLED" && aws.ToString(d.EventPattern) != "" {
			patterns = append(patterns, aws.ToString(d.EventPattern))
		}
	}
	kinds := []string{"Object Created"}
	if r.Deletes {
		kinds = append(kinds, "Object Deleted")
	}
	for _, kind := range kinds {
		for _, key := range []string{r.Prefix + "conduit-route-check", r.Prefix + "a/b/conduit-route-check.unusual-suffix"} {
			ev := sampleEvent(r.Bucket, key, kind)
			matched := false
			for _, p := range patterns {
				out, err := e.TestEventPattern(ctx, &eventbridge.TestEventPatternInput{EventPattern: aws.String(p), Event: aws.String(ev)})
				if err != nil {
					if isDenied(err) {
						return unverifiable("events:TestEventPattern", err)
					}
					return fmt.Errorf("could not test an EventBridge pattern: %w", err)
				}
				if out.Result {
					matched = true
					break
				}
			}
			if !matched {
				return fmt.Errorf("%w: no enabled EventBridge rule targeting the queue matches %q events for keys under prefix %q", ErrUnrouted, kind, r.Prefix)
			}
		}
	}
	return nil
}

func sampleEvent(bucket, key, kind string) string {
	ev := map[string]any{
		"version": "0", "id": "00000000-0000-0000-0000-000000000000", "detail-type": kind, "source": "aws.s3",
		"account": "123456789012", "time": time.Now().UTC().Format(time.RFC3339), "region": "us-east-1",
		"resources": []string{"arn:aws:s3:::" + bucket},
		"detail": map[string]any{
			"version": "0", "bucket": map[string]any{"name": bucket},
			"object":     map[string]any{"key": key, "size": 1, "etag": "d41d8cd98f00b204e9800998ecf8427e", "version-id": "v", "sequencer": "00"},
			"request-id": "R", "requester": "123456789012", "reason": "PutObject",
		},
	}
	b, _ := json.Marshal(ev)
	return string(b)
}
