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
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	s3Conn "github.com/conduitio/conduit-connector-s3"
	"github.com/conduitio/conduit-connector-s3/destination"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
)

func lakeParams() map[string]string {
	return map[string]string{
		destination.ConfigKeyFormat: "parquet",
		"layout":                    "security-lake",
		"securityLake.sources":      "3002:okta-auth:1.0",
		"securityLake.accountId":    "123456789012",
		"aws.region":                "us-west-1",
	}
}

// The layout writes no Open probe: under a custom source's location the
// probe object can neither be deleted nor expire (#3807, SL8). On a store
// that ignores If-None-Match the probe would refuse to open, so an Open that
// succeeds with no PutObject shows the probe did not run.
func TestSecurityLake_OpenWritesNoProbe(t *testing.T) {
	is := is.New(t)
	store := &ignoringStore{}
	srv := httptest.NewServer(store)
	t.Cleanup(srv.Close)
	is.NoErr(openErr(t, srv.URL, lakeParams()))
	is.Equal(store.puts.Load(), int32(0))
}

// The layout never changes the batch settings (an explicit 1000 and 1s are
// indistinguishable from the defaults); it warns with a code when what it
// sees would cut small objects, or when it sees no batching (arch-v2
// configures the plugin with 0).
func TestSecurityLake_BatchSettingsKeptAndWarned(t *testing.T) {
	is := is.New(t)
	store := &ignoringStore{}
	srv := httptest.NewServer(store)
	t.Cleanup(srv.Close)
	open := func(extra map[string]string) (*destination.Config, string) {
		var logs bytes.Buffer
		logger := zerolog.New(&logs)
		ctx := logger.WithContext(context.Background())
		t.Setenv("AWS_ENDPOINT_URL", "")
		d := destination.NewDestination()
		params := openParams(srv.URL, lakeParams())
		for k, v := range extra {
			params[k] = v
		}
		is.NoErr(sdk.Util.ParseConfig(ctx, params, d.Config(), s3Conn.Connector.NewSpecification().DestinationParams))
		is.NoErr(d.Open(ctx))
		return d.Config().(*destination.Config), logs.String()
	}
	c, logs := open(nil)
	is.Equal(c.BatchSize, 1000) // the destination default, kept
	is.Equal(c.BatchDelay, time.Second)
	is.True(strings.Contains(logs, destination.CodeSecurityLakeSmallObjects))
	c, logs = open(map[string]string{"sdk.batch.size": "1000", "sdk.batch.delay": "1s"})
	is.Equal(c.BatchSize, 1000) // explicit, kept
	is.Equal(c.BatchDelay, time.Second)
	is.True(strings.Contains(logs, destination.CodeSecurityLakeSmallObjects))
	c, logs = open(map[string]string{"sdk.batch.size": "100000", "sdk.batch.delay": "5m"})
	is.Equal(c.BatchSize, 100000)
	is.Equal(c.BatchDelay, 5*time.Minute)
	is.True(!strings.Contains(logs, "securitylake.small_objects") && !strings.Contains(logs, "securitylake.batch_unseen"))
	_, logs = open(map[string]string{"sdk.batch.size": "0", "sdk.batch.delay": "0s"})
	is.True(strings.Contains(logs, destination.CodeSecurityLakeBatchUnseen))
}

// headerStore records the headers of every PutObject.
type headerStore struct {
	mu      sync.Mutex
	acl     []string
	ifNone  []string
	keys    []string
	present []bool
}

func (s *headerStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	if r.Method == http.MethodPut {
		s.mu.Lock()
		_, has := r.Header["X-Amz-Acl"]
		s.present = append(s.present, has)
		s.acl = append(s.acl, r.Header.Get("X-Amz-Acl"))
		s.ifNone = append(s.ifNone, r.Header.Get("If-None-Match"))
		s.keys = append(s.keys, r.URL.Path)
		s.mu.Unlock()
	}
	w.Header().Set("ETag", `"e"`)
	w.WriteHeader(http.StatusOK)
}

// Every lake PutObject keeps If-None-Match: * (no overwrite without the
// probe) and sends no ACL header (the writes verified against a real lake
// sent none, #3807 SL7).
func TestSecurityLake_PutHeaders(t *testing.T) {
	is := is.New(t)
	store := &headerStore{}
	srv := httptest.NewServer(store)
	t.Cleanup(srv.Close)
	ctx := context.Background()
	t.Setenv("AWS_ENDPOINT_URL", "")
	d := destination.NewDestination()
	is.NoErr(sdk.Util.ParseConfig(ctx, openParams(srv.URL, lakeParams()), d.Config(), s3Conn.Connector.NewSpecification().DestinationParams))
	is.NoErr(d.Open(ctx))
	ev := `{"class_uid":3002,"category_uid":3,"activity_id":1,"type_uid":300201,"severity_id":1,"time":1797336000000,` +
		`"metadata":{"version":"1.3.0","product":{"name":"p","vendor_name":"v"}}}`
	n, err := d.Write(ctx, []opencdc.Record{{Position: opencdc.Position("p"), Operation: opencdc.OperationCreate,
		Payload: opencdc.Change{After: opencdc.RawData(ev)}}})
	is.NoErr(err)
	is.Equal(n, 1)
	store.mu.Lock()
	defer store.mu.Unlock()
	is.Equal(len(store.keys), 1)
	is.True(strings.HasPrefix(store.keys[0], "/probe-bucket/ext/okta-auth/1.0/region=us-west-1/accountId=external/eventDay=20261215/"))
	is.Equal(store.ifNone[0], "*")
	is.True(!store.present[0])
}
