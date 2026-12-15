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
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	snstypes "github.com/aws/aws-sdk-go-v2/service/sns/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/smithy-go"
	"github.com/matryer/is"
)

// The fixtures are real message bodies recorded on AWS (us-west-1,
// 2026-12-15, ConduitIO/conduit#3804), redacted.
func fixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile("testdata/aws-2026-12-15/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestParse_RecordedMessages(t *testing.T) {
	is := is.New(t)
	for _, tc := range []struct {
		envelope, file string
		key, etag      string
	}{
		{EnvelopeDirect, "direct-put.json", "direct/a b+c ü.txt", `"5d41402abc4b2a76b9719d911017c592"`},
		{EnvelopeDirect, "sns-raw-put.json", "sns/x y+z.txt", `"5d41402abc4b2a76b9719d911017c592"`},
		{EnvelopeSNS, "sns-envelope-put.json", "sns/x y+z.txt", `"5d41402abc4b2a76b9719d911017c592"`},
		// EventBridge keys are not URL-encoded (N2): the '+' stays a '+'.
		{EnvelopeEventBridge, "eventbridge-put.json", "eb/k l+m.txt", `"5d41402abc4b2a76b9719d911017c592"`},
		{EnvelopeDirect, "direct-copy.json", "direct/copy.txt", ""},
		{EnvelopeDirect, "direct-multipart.json", "direct/mp.bin", `"64a3b22c51ddc101b3e6d623279b60e9-1"`},
	} {
		m, err := Parse(tc.envelope, fixture(t, tc.file))
		is.NoErr(err)
		is.True(!m.Test)
		is.Equal(len(m.Events), 1)
		ev := m.Events[0]
		is.Equal(ev.Kind, Created)
		is.Equal(ev.Key, tc.key)
		is.True(ev.VersionID != "")
		is.True(ev.Sequencer != "")
		is.True(!ev.EventTime.IsZero())
		if tc.etag != "" {
			is.Equal(ev.ETag, tc.etag)
		}
	}
	for env, file := range map[string]string{
		EnvelopeDirect: "direct-test-event.json",
		EnvelopeSNS:    "sns-envelope-test-event.json",
	} {
		m, err := Parse(env, fixture(t, file))
		is.NoErr(err)
		is.True(m.Test)
	}
	m, err := Parse(EnvelopeDirect, fixture(t, "sns-raw-test-event.json"))
	is.NoErr(err)
	is.True(m.Test)
}

// The envelope is configured, never guessed: a body in another envelope is
// unparseable, and so is anything that names no object version.
func TestParse_Unparseable(t *testing.T) {
	for _, tc := range []struct{ envelope, body string }{
		{EnvelopeSNS, fixture(t, "direct-put.json")},
		{EnvelopeEventBridge, fixture(t, "direct-put.json")},
		{EnvelopeDirect, fixture(t, "eventbridge-put.json")},
		{EnvelopeDirect, fixture(t, "sns-envelope-put.json")},
		{EnvelopeDirect, `not json`},
		{EnvelopeDirect, `{"Records":[]}`},
		{EnvelopeDirect, `{"Records":[{"eventSource":"aws:s3","eventName":"ObjectRestore:Completed","eventTime":"2026-12-15T07:07:04.150Z","s3":{"bucket":{"name":"b"},"object":{"key":"k"}}}]}`},
		{EnvelopeDirect, `{"Records":[{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","eventTime":"nope","s3":{"bucket":{"name":"b"},"object":{"key":"k"}}}]}`},
		{EnvelopeDirect, `{"Records":[{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","eventTime":"2026-12-15T07:07:04.150Z","s3":{"bucket":{"name":"b"},"object":{"key":"%zz"}}}]}`},
		{EnvelopeEventBridge, strings.Replace(fixture(t, "eventbridge-put.json"), "Object Created", "Object Restore Completed", 1)},
		{"guess", fixture(t, "direct-put.json")},
	} {
		_, err := Parse(tc.envelope, tc.body)
		if !errors.Is(err, ErrUnparseable) {
			t.Errorf("%s %.40q: want ErrUnparseable, got %v", tc.envelope, tc.body, err)
		}
	}
}

func TestParse_Deletes(t *testing.T) {
	is := is.New(t)
	body := `{"Records":[{"eventSource":"aws:s3","eventName":"ObjectRemoved:DeleteMarkerCreated","eventTime":"2026-12-15T07:07:04.150Z","s3":{"bucket":{"name":"b"},"object":{"key":"a+b","versionId":"v2","sequencer":"01"}}}]}`
	m, err := Parse(EnvelopeDirect, body)
	is.NoErr(err)
	is.Equal(m.Events[0].Kind, Deleted)
	is.Equal(m.Events[0].Key, "a b")
	is.Equal(m.Events[0].ETag, "")
}

type fakeQueue struct {
	attrs map[string]map[string]string
	err   error
}

func (f fakeQueue) GetQueueAttributes(_ context.Context, in *sqs.GetQueueAttributesInput, _ ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	if f.err != nil {
		return nil, f.err
	}
	a, ok := f.attrs[aws.ToString(in.QueueUrl)]
	if !ok { // as SQS answers an unknown queue URL
		return nil, &smithy.GenericAPIError{Code: "AWS.SimpleQueueService.NonExistentQueue", Message: "The specified queue does not exist."}
	}
	return &sqs.GetQueueAttributesOutput{Attributes: a}, nil
}

func recordedQueueAttrs(t *testing.T) map[string]string {
	var a map[string]string
	if err := json.Unmarshal([]byte(fixture(t, "queue-attributes.json")), &a); err != nil {
		t.Fatal(err)
	}
	return a
}

func TestCheckQueue(t *testing.T) {
	is := is.New(t)
	rec := recordedQueueAttrs(t) // has a RedrivePolicy (N5)
	var rp struct{ DeadLetterTargetArn string }
	is.NoErr(json.Unmarshal([]byte(rec["RedrivePolicy"]), &rp))
	plain := map[string]string{}
	for k, v := range rec {
		if k != "RedrivePolicy" {
			plain[k] = v
		}
	}
	q := fakeQueue{attrs: map[string]map[string]string{
		"q":     rec,
		"plain": plain,
		"dlq":   {"QueueArn": rp.DeadLetterTargetArn},
		"other": {"QueueArn": "arn:aws:sqs:us-west-1:123456789012:something-else"},
		"fifo":  {"QueueArn": "arn", "FifoQueue": "true", "MessageRetentionPeriod": "60"},
	}}
	info, err := CheckQueue(context.Background(), q, "plain", "")
	is.NoErr(err)
	is.Equal(info.Retention, time.Hour)
	_, err = CheckQueue(context.Background(), q, "q", "")
	is.True(errors.Is(err, ErrQueueRedrive)) // a redrive DLQ nobody reads
	_, err = CheckQueue(context.Background(), q, "q", "other")
	is.True(errors.Is(err, ErrQueueRedrive)) // not the DLQ the policy names
	_, err = CheckQueue(context.Background(), q, "q", "dlq")
	is.NoErr(err)
	_, err = CheckQueue(context.Background(), q, "fifo", "")
	is.True(errors.Is(err, ErrUnrouted))
}

func TestRetentionExceeded(t *testing.T) {
	is := is.New(t)
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	is.True(!RetentionExceeded(time.Time{}, now, time.Hour))              // never received
	is.True(!RetentionExceeded(now.Add(-50*time.Minute), now, time.Hour)) // within the margin
	is.True(RetentionExceeded(now.Add(-56*time.Minute), now, time.Hour))  // within 5 min of expiry
	is.Equal(RetentionMargin(4*24*time.Hour), 4*24*time.Hour/10)
}

type fakeBucket struct {
	cfg *s3.GetBucketNotificationConfigurationOutput
	err error
}

func (f fakeBucket) GetBucketNotificationConfiguration(context.Context, *s3.GetBucketNotificationConfigurationInput, ...func(*s3.Options)) (*s3.GetBucketNotificationConfigurationOutput, error) {
	return f.cfg, f.err
}

type fakeSNS struct {
	subs []snstypes.Subscription
	raw  map[string]string
	err  error
}

func (f fakeSNS) ListSubscriptionsByTopic(context.Context, *sns.ListSubscriptionsByTopicInput, ...func(*sns.Options)) (*sns.ListSubscriptionsByTopicOutput, error) {
	if f.err != nil {
		return nil, f.err
	}
	return &sns.ListSubscriptionsByTopicOutput{Subscriptions: f.subs}, nil
}

func (f fakeSNS) GetSubscriptionAttributes(_ context.Context, in *sns.GetSubscriptionAttributesInput, _ ...func(*sns.Options)) (*sns.GetSubscriptionAttributesOutput, error) {
	return &sns.GetSubscriptionAttributesOutput{Attributes: map[string]string{"RawMessageDelivery": f.raw[aws.ToString(in.SubscriptionArn)]}}, nil
}

type fakeEvents struct {
	rules   map[string]string // name -> pattern
	matches func(pattern, event string) bool
	err     error
}

func (f fakeEvents) ListRuleNamesByTarget(context.Context, *eventbridge.ListRuleNamesByTargetInput, ...func(*eventbridge.Options)) (*eventbridge.ListRuleNamesByTargetOutput, error) {
	if f.err != nil {
		return nil, f.err
	}
	var names []string
	for n := range f.rules {
		names = append(names, n)
	}
	return &eventbridge.ListRuleNamesByTargetOutput{RuleNames: names}, nil
}

func (f fakeEvents) DescribeRule(_ context.Context, in *eventbridge.DescribeRuleInput, _ ...func(*eventbridge.Options)) (*eventbridge.DescribeRuleOutput, error) {
	return &eventbridge.DescribeRuleOutput{State: ebtypes.RuleStateEnabled, EventPattern: aws.String(f.rules[aws.ToString(in.Name)])}, nil
}

func (f fakeEvents) TestEventPattern(_ context.Context, in *eventbridge.TestEventPatternInput, _ ...func(*eventbridge.Options)) (*eventbridge.TestEventPatternOutput, error) {
	return &eventbridge.TestEventPatternOutput{Result: f.matches(aws.ToString(in.EventPattern), aws.ToString(in.Event))}, nil
}

var errDenied = &smithy.GenericAPIError{Code: "AccessDenied", Message: "denied"}

func queueCfg(arn string, prefix string, events ...string) s3types.QueueConfiguration {
	var evs []s3types.Event
	for _, e := range events {
		evs = append(evs, s3types.Event(e))
	}
	q := s3types.QueueConfiguration{QueueArn: aws.String(arn), Events: evs}
	if prefix != "" {
		q.Filter = &s3types.NotificationConfigurationFilter{Key: &s3types.S3KeyFilter{FilterRules: []s3types.FilterRule{{Name: "Prefix", Value: aws.String(prefix)}}}}
	}
	return q
}

func TestCheckRoute(t *testing.T) {
	ctx := context.Background()
	const qarn = "arn:aws:sqs:us-west-1:123456789012:q"
	direct := func(cfgs ...s3types.QueueConfiguration) fakeBucket {
		return fakeBucket{cfg: &s3.GetBucketNotificationConfigurationOutput{QueueConfigurations: cfgs}}
	}
	r := Route{Envelope: EnvelopeDirect, Bucket: "b", Prefix: "logs/", QueueARN: qarn, Deletes: true}
	for _, tc := range []struct {
		name string
		b    fakeBucket
		r    Route
		want error
	}{
		{"all events, no filter", direct(queueCfg(qarn, "", "s3:ObjectCreated:*", "s3:ObjectRemoved:*")), r, nil},
		{"split over two configurations", direct(queueCfg(qarn, "logs/", "s3:ObjectCreated:*"), queueCfg(qarn, "", "s3:ObjectRemoved:Delete", "s3:ObjectRemoved:DeleteMarkerCreated")), r, nil},
		{"each create event named", direct(queueCfg(qarn, "", "s3:ObjectCreated:Put", "s3:ObjectCreated:Post", "s3:ObjectCreated:Copy", "s3:ObjectCreated:CompleteMultipartUpload", "s3:ObjectRemoved:*")), r, nil},
		{"multipart completions not routed", direct(queueCfg(qarn, "", "s3:ObjectCreated:Put", "s3:ObjectCreated:Post", "s3:ObjectCreated:Copy", "s3:ObjectRemoved:*")), r, ErrUnrouted},
		{"deletes not routed", direct(queueCfg(qarn, "", "s3:ObjectCreated:*")), r, ErrUnrouted},
		{"deletes not needed for immutable objects", direct(queueCfg(qarn, "", "s3:ObjectCreated:*")), Route{Envelope: EnvelopeDirect, Bucket: "b", Prefix: "logs/", QueueARN: qarn}, nil},
		{"a narrower filter prefix", direct(queueCfg(qarn, "logs/a/", "s3:ObjectCreated:*", "s3:ObjectRemoved:*")), r, ErrUnrouted},
		{"another queue", direct(queueCfg(qarn+"2", "", "s3:ObjectCreated:*", "s3:ObjectRemoved:*")), r, ErrUnrouted},
		{"no configuration", direct(), r, ErrUnrouted},
		{"denied", fakeBucket{err: errDenied}, r, ErrRouteUnverifiable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckRoute(ctx, tc.r, tc.b, fakeSNS{}, fakeEvents{})
			if (tc.want == nil) != (err == nil) || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("want %v, got %v", tc.want, err)
			}
		})
	}
	t.Run("suffix filter never covers", func(t *testing.T) {
		q := queueCfg(qarn, "", "s3:ObjectCreated:*", "s3:ObjectRemoved:*")
		q.Filter = &s3types.NotificationConfigurationFilter{Key: &s3types.S3KeyFilter{FilterRules: []s3types.FilterRule{{Name: "Suffix", Value: aws.String(".gz")}}}}
		if err := CheckRoute(ctx, r, direct(q), fakeSNS{}, fakeEvents{}); !errors.Is(err, ErrUnrouted) {
			t.Fatalf("got %v", err)
		}
	})

	topic := "arn:aws:sns:us-west-1:123456789012:t"
	snsBucket := fakeBucket{cfg: &s3.GetBucketNotificationConfigurationOutput{TopicConfigurations: []s3types.TopicConfiguration{{TopicArn: aws.String(topic), Events: []s3types.Event{"s3:ObjectCreated:*", "s3:ObjectRemoved:*"}}}}}
	subs := []snstypes.Subscription{{Protocol: aws.String("sqs"), Endpoint: aws.String(qarn), SubscriptionArn: aws.String("sub")}}
	t.Run("sns envelope needs raw delivery off", func(t *testing.T) {
		is := is.New(t)
		rs := r
		rs.Envelope = EnvelopeSNS
		is.NoErr(CheckRoute(ctx, rs, snsBucket, fakeSNS{subs: subs, raw: map[string]string{"sub": "false"}}, fakeEvents{}))
		is.True(errors.Is(CheckRoute(ctx, rs, snsBucket, fakeSNS{subs: subs, raw: map[string]string{"sub": "true"}}, fakeEvents{}), ErrUnrouted))
		// raw delivery sends the direct body (N1)
		is.NoErr(CheckRoute(ctx, r, snsBucket, fakeSNS{subs: subs, raw: map[string]string{"sub": "true"}}, fakeEvents{}))
		is.True(errors.Is(CheckRoute(ctx, rs, snsBucket, fakeSNS{err: errDenied}, fakeEvents{}), ErrRouteUnverifiable))
	})

	t.Run("eventbridge", func(t *testing.T) {
		is := is.New(t)
		re := r
		re.Envelope = EnvelopeEventBridge
		eb := fakeBucket{cfg: &s3.GetBucketNotificationConfigurationOutput{EventBridgeConfiguration: &s3types.EventBridgeConfiguration{}}}
		matchAll := func(_, ev string) bool { return strings.Contains(ev, `"source":"aws.s3"`) }
		createdOnly := func(_, ev string) bool { return strings.Contains(ev, "Object Created") }
		gzOnly := func(_, ev string) bool { return !strings.Contains(ev, "unusual-suffix") }
		is.NoErr(CheckRoute(ctx, re, eb, fakeSNS{}, fakeEvents{rules: map[string]string{"r": "p"}, matches: matchAll}))
		is.True(errors.Is(CheckRoute(ctx, re, eb, fakeSNS{}, fakeEvents{rules: map[string]string{"r": "p"}, matches: createdOnly}), ErrUnrouted))
		is.True(errors.Is(CheckRoute(ctx, re, eb, fakeSNS{}, fakeEvents{rules: map[string]string{"r": "p"}, matches: gzOnly}), ErrUnrouted))
		is.True(errors.Is(CheckRoute(ctx, re, eb, fakeSNS{}, fakeEvents{rules: map[string]string{}, matches: matchAll}), ErrUnrouted))
		is.True(errors.Is(CheckRoute(ctx, re, fakeBucket{cfg: &s3.GetBucketNotificationConfigurationOutput{}}, fakeSNS{}, fakeEvents{}), ErrUnrouted))
		is.True(errors.Is(CheckRoute(ctx, re, eb, fakeSNS{}, fakeEvents{err: errDenied}), ErrRouteUnverifiable))
	})

	t.Run("the recorded configuration routes direct/ to the direct queue", func(t *testing.T) {
		is := is.New(t)
		var raw map[string]json.RawMessage
		is.NoErr(json.Unmarshal([]byte(fixture(t, "bucket-notification-configuration.json")), &raw))
		var qs []struct {
			QueueArn string
			Events   []string
			Filter   struct {
				Key struct {
					FilterRules []struct{ Name, Value string }
				}
			}
		}
		is.NoErr(json.Unmarshal(raw["QueueConfigurations"], &qs))
		var cfgs []s3types.QueueConfiguration
		for _, q := range qs {
			prefix := ""
			for _, fr := range q.Filter.Key.FilterRules {
				if strings.EqualFold(fr.Name, "prefix") {
					prefix = fr.Value
				}
			}
			cfgs = append(cfgs, queueCfg(q.QueueArn, prefix, q.Events...))
		}
		rr := Route{Envelope: EnvelopeDirect, Bucket: "b", Prefix: "direct/", QueueARN: qs[0].QueueArn}
		is.NoErr(CheckRoute(ctx, rr, direct(cfgs...), fakeSNS{}, fakeEvents{}))
		rr.Prefix = "other/"
		is.True(errors.Is(CheckRoute(ctx, rr, direct(cfgs...), fakeSNS{}, fakeEvents{}), ErrUnrouted))
	})
}

func FuzzParse(f *testing.F) {
	for _, n := range []string{"direct-put.json", "sns-envelope-put.json", "eventbridge-put.json", "direct-test-event.json"} {
		b, err := os.ReadFile("testdata/aws-2026-12-15/" + n)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(string(b))
	}
	f.Fuzz(func(t *testing.T, body string) {
		for _, env := range []string{EnvelopeDirect, EnvelopeSNS, EnvelopeEventBridge} {
			m, err := Parse(env, body)
			if err != nil {
				if !errors.Is(err, ErrUnparseable) {
					t.Fatalf("error without code: %v", err)
				}
				continue
			}
			if !m.Test && len(m.Events) == 0 {
				t.Fatalf("a parsed message names nothing")
			}
			for _, ev := range m.Events {
				if ev.Kind != Created && ev.Kind != Deleted {
					t.Fatalf("unknown kind")
				}
			}
		}
	})
}
