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
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/conduitio/conduit-connector-s3/source/position"
	"github.com/matryer/is"
)

// The SDK's Teardown waits for the reader and returns
// sdk.source.reader_not_stopped, skipping the connector's Teardown, when it
// does not stop: since v0.18.4 with read-ahead batching, and since v0.18.5 in
// passthrough too, which is this connector's default
// (ConduitIO/conduit-connector-sdk#453). These tests pin that Stop leaves
// nothing running behind it and never waits on a call that ignores the stop.

// hungVisibilitySQS blocks ChangeMessageVisibility until the call's context
// ends, as an unreachable SQS endpoint does.
type hungVisibilitySQS struct {
	*fakeSQS
	called atomic.Bool
}

func (h *hungVisibilitySQS) ChangeMessageVisibility(ctx context.Context, _ *sqs.ChangeMessageVisibilityInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	h.called.Store(true)
	<-ctx.Done()
	return nil, ctx.Err()
}

// The extender's SQS calls end when Stop is called. They used to run under
// context.Background(), so a visibility call that hung kept Stop (and so the
// connector's Teardown) from ever returning.
func TestNotification_StopEndsAHungVisibilityExtension(t *testing.T) {
	is := is.New(t)
	h := newNotifHarness(t)
	hung := &hungVisibilitySQS{fakeSQS: h.q}
	h.q.send(s3Event("b", h.m.put("a", 0)))
	n := NewNotificationIterator(h.cfg, hung, h.m.client(), h.watching(), nil)
	is.Equal(len(drain(t, n)), 1) // one message in flight, so the extender has work

	deadline := time.Now().Add(10 * time.Second)
	for !hung.called.Load() && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	is.True(hung.called.Load()) // the extender is inside the hung call

	stopped := make(chan struct{})
	go func() { n.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return while a visibility extension was hung")
	}
}

// Stop returns only once the poll goroutine has ended, so Teardown does not
// leave a listing running against the bucket after it returned.
func TestCDC_StopWaitsForThePollGoroutine(t *testing.T) {
	is := is.New(t)
	entered := make(chan struct{}, 1)
	cfg := CDCConfig{
		Bucket: "b", PollingPeriod: 10 * time.Millisecond,
		CheckVersioning: func(ctx context.Context) error {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-ctx.Done()
			// a client that takes a moment to give up after its context ends
			time.Sleep(300 * time.Millisecond)
			return ctx.Err()
		},
	}
	w := NewCDCIterator(cfg, nil, position.CDCV2{S: position.Tuple{Time: tNow, Inf: true}}, nil)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the poll never started")
	}
	w.Stop()
	select {
	case <-w.tomb.Dead():
	default:
		is.Fail() // Stop returned while the poll goroutine was still running
	}
}
