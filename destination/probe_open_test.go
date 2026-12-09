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

package destination_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	s3Conn "github.com/conduitio/conduit-connector-s3"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/destination"
	"github.com/conduitio/conduit-connector-s3/destination/writer"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// ignoringStore accepts every PutObject, whatever its conditions: a store that
// ignores If-None-Match: *.
type ignoringStore struct{ puts atomic.Int32 }

func (s *ignoringStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	if r.Method == http.MethodPut {
		s.puts.Add(1)
	}
	w.Header().Set("ETag", `"e"`)
	w.WriteHeader(http.StatusOK)
}

func openParams(endpoint string, extra map[string]string) map[string]string {
	cfg := map[string]string{
		config.ConfigKeyAWSAccessKeyID:       "a",
		config.ConfigKeyAWSSecretAccessKey:   "b",
		config.ConfigKeyAWSRegion:            "us-east-1",
		config.ConfigKeyAWSBucket:            "probe-bucket",
		config.ConfigKeyAWSEndpoint:          endpoint,
		config.ConfigKeyAWSPathStyle:         "true",
		destination.ConfigKeyFormat:          "json",
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	return cfg
}

func openErr(t *testing.T, endpoint string, extra map[string]string) error {
	t.Helper()
	ctx := context.Background()
	t.Setenv("AWS_ENDPOINT_URL", "")
	d := &destination.Destination{}
	if err := sdk.Util.ParseConfig(ctx, openParams(endpoint, extra), d.Config(), s3Conn.Connector.NewSpecification().DestinationParams); err != nil {
		t.Fatalf("parse config: %v", err)
	}
	return d.Open(ctx)
}

// Invariant 1 and 3: Open refuses a store that ignores If-None-Match: *, with
// the stable code, instead of running without the overwrite protection.
func TestDestination_Open_RefusesStoreIgnoringConditionalWrites(t *testing.T) {
	store := &ignoringStore{}
	srv := httptest.NewServer(store)
	t.Cleanup(srv.Close)

	err := openErr(t, srv.URL, nil)
	if !errors.Is(err, writer.ErrConditionalWritesIgnored) {
		t.Fatalf("Open err=%v, want %v", err, writer.ErrConditionalWritesIgnored)
	}
	if !strings.Contains(err.Error(), srv.URL) {
		t.Fatalf("the error must name the endpoint: %v", err)
	}
}

// The loudly named opt-out: conditionalWrites=false opens on the same store,
// and sends no probe.
func TestDestination_Open_ConditionalWritesOffSkipsProbe(t *testing.T) {
	store := &ignoringStore{}
	srv := httptest.NewServer(store)
	t.Cleanup(srv.Close)

	if err := openErr(t, srv.URL, map[string]string{destination.ConfigKeyConditionalWrites: "false"}); err != nil {
		t.Fatal(err)
	}
	if n := store.puts.Load(); n != 0 {
		t.Fatalf("%d PutObjects sent at Open with conditionalWrites=false, want 0", n)
	}
}
