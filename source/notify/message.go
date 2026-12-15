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
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"
)

// ErrUnparseable is the stable error code of a queue message the source
// cannot read as an S3 event notification. The source stops and does not
// delete the message (there is no source-side dead-letter queue).
var ErrUnparseable = errors.New("s3.notification.unparseable")

// Envelopes (notifications.envelope).
const (
	// EnvelopeDirect: S3 sends to the queue, or SNS does with raw message
	// delivery on (the same body, premise N1).
	EnvelopeDirect = "direct"
	// EnvelopeSNS: SNS sends its own envelope; the S3 event is the
	// envelope's Message, as a JSON string.
	EnvelopeSNS = "sns"
	// EnvelopeEventBridge: an EventBridge rule sends its event; the object
	// is in detail.object.
	EnvelopeEventBridge = "eventbridge"
)

// Kind of an object event.
type Kind int

const (
	// Created: a new object version (ObjectCreated:*, EventBridge
	// "Object Created").
	Created Kind = iota + 1
	// Deleted: a version deleted or a delete marker created
	// (ObjectRemoved:*, EventBridge "Object Deleted").
	Deleted
)

// Event is one object event of a message.
type Event struct {
	Kind      Kind
	Bucket    string
	Key       string // decoded: the key as stored in S3
	VersionID string // "" in an unversioned bucket
	ETag      string // "" for a delete
	Sequencer string
	EventTime time.Time
}

// Message is a parsed queue message: object events, or a test event (which
// names no object).
type Message struct {
	Test   bool
	Events []Event
}

// Parse reads a message body in the configured envelope (never guessed).
// Every failure wraps ErrUnparseable and says why without quoting the body.
func Parse(envelope, body string) (Message, error) {
	switch envelope {
	case EnvelopeDirect:
		return parseS3(body)
	case EnvelopeSNS:
		var env struct {
			Type    string `json:"Type"`
			Message *string
		}
		if err := json.Unmarshal([]byte(body), &env); err != nil {
			return Message{}, unparseable("not a JSON object")
		}
		if env.Type != "Notification" || env.Message == nil {
			return Message{}, unparseable("not an SNS notification envelope (configured envelope sns; with raw message delivery on, use direct)")
		}
		return parseS3(*env.Message)
	case EnvelopeEventBridge:
		return parseEventBridge(body)
	}
	return Message{}, unparseable(fmt.Sprintf("unknown envelope %q", envelope))
}

func unparseable(why string) error {
	return fmt.Errorf("%w: %s", ErrUnparseable, why)
}

type s3Event struct {
	Records []struct {
		EventSource string `json:"eventSource"`
		EventTime   string `json:"eventTime"`
		EventName   string `json:"eventName"`
		S3          *struct {
			Bucket struct {
				Name string `json:"name"`
			} `json:"bucket"`
			Object *struct {
				Key       *string `json:"key"`
				ETag      string  `json:"eTag"`
				VersionID string  `json:"versionId"`
				Sequencer string  `json:"sequencer"`
			} `json:"object"`
		} `json:"s3"`
	} `json:"Records"`
	// a test event
	Event   string `json:"Event"`
	Service string `json:"Service"`
}

func parseS3(body string) (Message, error) {
	var e s3Event
	if err := json.Unmarshal([]byte(body), &e); err != nil {
		return Message{}, unparseable("not a JSON object")
	}
	if e.Records == nil {
		if e.Event == "s3:TestEvent" && e.Service == "Amazon S3" {
			return Message{Test: true}, nil
		}
		return Message{}, unparseable("no Records and not an S3 test event")
	}
	if len(e.Records) == 0 {
		return Message{}, unparseable("an empty Records array")
	}
	var m Message
	for i, r := range e.Records {
		if r.EventSource != "aws:s3" || r.S3 == nil || r.S3.Object == nil || r.S3.Object.Key == nil {
			return Message{}, unparseable(fmt.Sprintf("record %d is not an S3 object event", i))
		}
		kind, err := s3Kind(r.EventName)
		if err != nil {
			return Message{}, unparseable(fmt.Sprintf("record %d: %v", i, err))
		}
		t, err := time.Parse(time.RFC3339Nano, r.EventTime)
		if err != nil {
			return Message{}, unparseable(fmt.Sprintf("record %d has no valid eventTime", i))
		}
		// S3 and SNS bodies carry the key form-encoded: a space as '+', a
		// '+' as %2B (premise N2). EventBridge does not (parseEventBridge).
		key, err := url.QueryUnescape(*r.S3.Object.Key)
		if err != nil {
			return Message{}, unparseable(fmt.Sprintf("record %d has a key that does not URL-decode", i))
		}
		ev := Event{Kind: kind, Bucket: r.S3.Bucket.Name, Key: key, VersionID: r.S3.Object.VersionID,
			Sequencer: r.S3.Object.Sequencer, EventTime: t.UTC()}
		if kind == Created {
			ev.ETag = quoteETag(r.S3.Object.ETag)
		}
		m.Events = append(m.Events, ev)
	}
	return m, nil
}

// s3Kind maps an S3 event name. Only creates and removals name an object
// version to deliver; any other event routed to the queue (restores,
// replication, lifecycle transitions) stops the source rather than being
// skipped silently: route only ObjectCreated and ObjectRemoved events.
func s3Kind(name string) (Kind, error) {
	switch {
	case strings.HasPrefix(name, "ObjectCreated:"):
		return Created, nil
	case strings.HasPrefix(name, "ObjectRemoved:"):
		return Deleted, nil
	}
	return 0, fmt.Errorf("event %q is neither ObjectCreated nor ObjectRemoved; route only those events to the queue", name)
}

func parseEventBridge(body string) (Message, error) {
	var e struct {
		Source     string `json:"source"`
		DetailType string `json:"detail-type"`
		Time       string `json:"time"`
		Detail     *struct {
			Bucket struct {
				Name string `json:"name"`
			} `json:"bucket"`
			Object *struct {
				Key       *string `json:"key"`
				ETag      string  `json:"etag"`
				VersionID string  `json:"version-id"`
				Sequencer string  `json:"sequencer"`
			} `json:"object"`
		} `json:"detail"`
	}
	if err := json.Unmarshal([]byte(body), &e); err != nil {
		return Message{}, unparseable("not a JSON object")
	}
	if e.Source != "aws.s3" || e.Detail == nil || e.Detail.Object == nil || e.Detail.Object.Key == nil {
		return Message{}, unparseable("not an S3 EventBridge event")
	}
	var kind Kind
	switch e.DetailType {
	case "Object Created":
		kind = Created
	case "Object Deleted":
		kind = Deleted
	default:
		return Message{}, unparseable(fmt.Sprintf("EventBridge detail-type %q is neither Object Created nor Object Deleted; match only those in the rule", e.DetailType))
	}
	t, err := time.Parse(time.RFC3339, e.Time)
	if err != nil {
		return Message{}, unparseable("no valid time")
	}
	o := e.Detail.Object
	// Not URL-decoded: EventBridge carries the key as stored (premise N2).
	ev := Event{Kind: kind, Bucket: e.Detail.Bucket.Name, Key: *o.Key, VersionID: o.VersionID, Sequencer: o.Sequencer, EventTime: t.UTC()}
	if kind == Created {
		ev.ETag = quoteETag(o.ETag)
	}
	return Message{Events: []Event{ev}}, nil
}

// quoteETag returns the ETag in the quoted form S3's object APIs use. Event
// bodies carry it bare (premise N1: "eTag":"5d41...", while PutObject returns
// "\"5d41...\"").
func quoteETag(e string) string {
	return `"` + strings.Trim(e, `"`) + `"`
}
