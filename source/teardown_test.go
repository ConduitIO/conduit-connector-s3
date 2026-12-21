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
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-protocol/pconnector"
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
// adapter calls Read directly. Since SDK v0.18.5 the adapter's Teardown
// cancels that Read and waits up to 30 s for it; a Read still running then
// makes Teardown return sdk.source.reader_not_stopped and skip the connector's
// Teardown (ConduitIO/conduit-connector-sdk#453; with SDK v0.18.4 this wait
// covered Open and read-ahead only, not a passthrough Read). Either way a Read
// that does not honour its context leaves the source open, so this test checks
// that Read returns when its context ends: it cancels the Read context itself,
// as the adapter does, and does not rely on Teardown to do it.
// TestTeardown_PassthroughReadIgnoringCancel pins the adapter's side.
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

// stuckRead stands in for the connector's Read and ReadN with calls that
// ignore their context until released. Everything else, Teardown included,
// goes to the real source. It sits under the SDK middleware, where the
// connector's own Read sits.
type stuckRead struct {
	sdk.Source
	entered     chan struct{}
	enterOnce   sync.Once
	release     chan struct{}
	releaseOnce sync.Once
	tornDown    atomic.Int32
}

func newStuckRead(src sdk.Source) *stuckRead {
	return &stuckRead{Source: src, entered: make(chan struct{}), release: make(chan struct{})}
}

func (s *stuckRead) block() {
	s.enterOnce.Do(func() { close(s.entered) })
	<-s.release // ignores ctx
}

func (s *stuckRead) Read(context.Context) (opencdc.Record, error) {
	s.block()
	return opencdc.Record{}, context.Canceled
}

func (s *stuckRead) ReadN(context.Context, int) ([]opencdc.Record, error) {
	s.block()
	return nil, context.Canceled
}

func (s *stuckRead) Teardown(ctx context.Context) error {
	s.tornDown.Add(1)
	return s.Source.Teardown(ctx)
}

func (s *stuckRead) unblock() { s.releaseOnce.Do(func() { close(s.release) }) }

// idleRunStream is the engine's end of Run's stream: it sends no acks and
// takes any records, and its Recv returns io.EOF once closed.
type idleRunStream struct{ closed chan struct{} }

func (s idleRunStream) Client() pconnector.SourceRunStreamClient { return nil }
func (s idleRunStream) Server() pconnector.SourceRunStreamServer { return s }
func (s idleRunStream) Send(pconnector.SourceRunResponse) error  { return nil }
func (s idleRunStream) Recv() (pconnector.SourceRunRequest, error) {
	<-s.closed
	return pconnector.SourceRunRequest{}, io.EOF
}

// With this connector's default batching (passthrough), a Read that ignores
// its context makes Teardown return sdk.source.reader_not_stopped and skip
// the connector's Teardown, instead of tearing the source down beside the
// live Read (ConduitIO/conduit-connector-sdk#453, fixed in SDK v0.18.5). With
// SDK v0.18.4 Teardown called the connector's Teardown and returned an
// uncoded error, and this test fails.
//
// The test drives the SDK's plugin adapter the way the engine does
// (Configure, Open, Run, Teardown), with the connector's spec and its pinned
// middleware, and gives Teardown a context without a deadline, so it runs
// into the adapter's own 30 s bound. A Teardown context that expires first
// would not prove the fix: SDK v0.18.4's batch middleware also reports
// reader_not_stopped when handed an expired context.
func TestTeardown_PassthroughReadIgnoringCancel(t *testing.T) {
	is := is.New(t)
	srv := httptest.NewServer(&probeStore{})
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL", "")

	ctx := context.Background()
	stuck := newStuckRead(source.NewUnwrappedSource())
	t.Cleanup(stuck.unblock)
	a := sdk.NewSourcePlugin(sdk.SourceWithMiddleware(stuck), pconnector.PluginConfig{}, s3Conn.Connector.NewSpecification().SourceParams)
	_, err := a.Configure(ctx, pconnector.SourceConfigureRequest{Config: sourceConfig(srv.URL)})
	is.NoErr(err)
	_, err = a.Open(ctx, pconnector.SourceOpenRequest{})
	is.NoErr(err)

	stream := idleRunStream{closed: make(chan struct{})}
	runErr := make(chan error, 1)
	go func() { runErr <- a.Run(ctx, stream) }()
	select {
	case <-stuck.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not call Read")
	}

	start := time.Now()
	_, err = a.Teardown(ctx, pconnector.SourceTeardownRequest{})
	took := time.Since(start)
	code, ok := sdk.CodeFromError(err)
	is.True(ok)                                              // Teardown returns a coded error
	is.Equal(code, sdk.CodeSourceReaderNotStopped)           // Teardown reports the Read it could not stop
	is.Equal(stuck.tornDown.Load(), int32(0))                // the connector's Teardown did not run beside the live Read
	is.True(took >= 29*time.Second && took < 45*time.Second) // the wait is the SDK's 30 s bound
	select {
	case err := <-runErr:
		code, _ := sdk.CodeFromError(err)
		is.Equal(code, sdk.CodeSourceReaderNotStopped) // Run returns instead of waiting on the Read
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after Teardown")
	}

	// Once the Read returns, a second Teardown releases the source.
	stuck.unblock()
	close(stream.closed)
	_, err = a.Teardown(ctx, pconnector.SourceTeardownRequest{})
	is.NoErr(err)
	is.Equal(stuck.tornDown.Load(), int32(1))
}
