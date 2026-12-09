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
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/destination"
	"github.com/matryer/is"
)

// Invariant 6: a collection named like the probe directory is written, and its
// object does not have the probe shape, so a source emits it. It is never
// refused or skipped.
func TestWrite_CollectionNamedLikeTheProbeDirIsWrittenAndNotMatched(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	srv := &objectCapture{}
	ts := httptest.NewServer(srv)
	defer ts.Close()
	d := openAgainst(ctx, t, ts.URL, map[string]string{
		destination.ConfigKeyFormat: "json", "partitioner": "default", config.ConfigKeyPrefix: ".conduit-probe",
	})
	rec := raw("p0", "a")
	rec.Metadata = opencdc.Metadata{opencdc.MetadataCollection: ".conduit-probe", "kafka.partition": "0"}
	n, err := d.Write(ctx, []opencdc.Record{rec})
	is.NoErr(err)
	is.Equal(n, 1)
	is.Equal(len(srv.keys), 1)
	is.True(strings.Contains(srv.keys[0], "/.conduit-probe/"))
	is.True(!config.IsProbeKey(srv.keys[0]))
}
