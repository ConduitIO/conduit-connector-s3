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

package source_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	s3Conn "github.com/conduitio/conduit-connector-s3"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/source"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
)

// hangingList answers Open's probes like probeStore and hangs the object
// listing, the call the snapshot's first Read blocks in.
type hangingList struct {
	probeStore
	listing atomic.Bool
}

func (h *hangingList) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("list-type") == "2" {
		h.listing.Store(true)
		<-r.Context().Done()
		return
	}
	h.probeStore.ServeHTTP(w, r)
}

func sourceConfig(endpoint string) map[string]string {
	return map[string]string{
		config.ConfigKeyAWSAccessKeyID:       "fake",
		config.ConfigKeyAWSSecretAccessKey:   "fake",
		config.ConfigKeyAWSRegion:            "us-east-1",
		config.ConfigKeyAWSBucket:            "probe-bucket",
		config.ConfigKeyAWSEndpoint:          endpoint,
		config.ConfigKeyAWSPathStyle:         "true",
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
		source.ConfigKeyAllowLossyListing:    "true",
	}
}

// Read blocked in the snapshot listing returns as soon as its context ends,
// and Teardown then returns too, with the real middleware chain around the
// source.
//
// The source pins sdk.batch.size and sdk.batch.delay to 0, so by default the
// SDK runs it in passthrough mode: there is no read-ahead goroutine, and the
// adapter calls Read directly. In that mode SDK v0.18.4's 30 s reader wait and
// sdk.source.reader_not_stopped cover only Open, not Read
// (ConduitIO/conduit-connector-sdk#453). At stop the adapter cancels the Read
// context, waits up to 1 min for Run, and then calls the connector's Teardown
// even if Read is still running. So what keeps Teardown from running beside
// Read is Read honouring its context, which is what this test checks: the
// test cancels the Read context itself, as the adapter does, and does not rely
// on Teardown to do it.
func TestTeardown_WhileReadIsBlockedInTheSnapshotListing(t *testing.T) {
	is := is.New(t)
	store := &hangingList{}
	srv := httptest.NewServer(store)
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL", "")

	ctx := context.Background()
	s := source.NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, sourceConfig(srv.URL), s.Config(), s3Conn.Connector.NewSpecification().SourceParams))
	is.NoErr(s.Open(ctx, nil))

	readCtx, cancel := context.WithCancel(ctx)
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		_, _ = s.Read(readCtx)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for !store.listing.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	is.True(store.listing.Load()) // Read is inside the listing

	cancel() // what the SDK does to the Read context at Stop and Teardown
	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Read did not return after its context ended")
	}
	teardownDone := make(chan error, 1)
	go func() { teardownDone <- s.Teardown(ctx) }()
	select {
	case err := <-teardownDone:
		is.NoErr(err)
	case <-time.After(5 * time.Second):
		t.Fatal("Teardown did not return")
	}
}

// Teardown without Open, and Teardown after a failed Open, release nothing
// and do not fail or panic.
func TestTeardown_WithoutOpenAndAfterFailedOpen(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	is.NoErr(source.NewSource().Teardown(ctx))

	srv := httptest.NewServer(&probeStore{versionsStatus: 403, versionsCode: "AccessDenied"})
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL", "")
	s := source.NewSource()
	is.NoErr(sdk.Util.ParseConfig(ctx, sourceConfig(srv.URL), s.Config(), s3Conn.Connector.NewSpecification().SourceParams))
	is.True(s.Open(ctx, nil) != nil)
	is.NoErr(s.Teardown(ctx))
}
