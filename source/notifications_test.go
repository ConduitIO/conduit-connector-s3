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
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/conduitio/conduit-connector-s3/source/notify"
	"github.com/conduitio/conduit-connector-s3/source/position"
	"github.com/matryer/is"
)

// versioningServer answers GetBucketVersioning with status ("" = never enabled).
func versioningServer(t *testing.T, status string) *s3.Client {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/xml")
		body := `<?xml version="1.0"?><VersioningConfiguration>`
		if status != "" {
			body += `<Status>` + status + `</Status>`
		}
		_, _ = io.WriteString(w, body+`</VersioningConfiguration>`)
	}))
	t.Cleanup(srv.Close)
	return s3.New(s3.Options{Region: "us-east-1", BaseEndpoint: aws.String(srv.URL), UsePathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("a", "b", ""), Retryer: aws.NopRetryer{}})
}

// Notification mode reads a notified version by id; without versioning an
// overwrite before the read would be delivered as the notified object, so
// only objects declared immutable may skip versioning.
func TestCheckNotificationVersioning(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	s := &Source{}
	s.config.AWSBucket = "b"

	s.client = versioningServer(t, "")
	is.True(errors.Is(s.checkNotificationVersioning(ctx), ErrBucketUnversioned))
	s.client = versioningServer(t, "Suspended")
	is.True(errors.Is(s.checkNotificationVersioning(ctx), ErrBucketUnversioned))
	s.client = versioningServer(t, "Enabled")
	is.NoErr(s.checkNotificationVersioning(ctx))

	s.config.NotificationsObjectsImmutable = true
	s.client = versioningServer(t, "")
	is.NoErr(s.checkNotificationVersioning(ctx))
}

func TestCheckRetention(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	stale := position.NotificationV4{W: now.Add(-48 * time.Hour), LastReceive: now.Add(-47 * time.Hour)}
	fresh := position.NotificationV4{W: now.Add(-time.Hour), LastReceive: now.Add(-time.Minute)}
	s := &Source{}

	s.config.NotificationsReconcile = ReconcileNone
	is.True(errors.Is(s.checkRetention(ctx, stale, 24*time.Hour, now), notify.ErrRetentionExceeded))
	is.NoErr(s.checkRetention(ctx, fresh, 24*time.Hour, now))
	is.NoErr(s.checkRetention(ctx, position.NotificationV4{Snapshot: &position.SnapshotV2{}}, 24*time.Hour, now))

	// with reconciliation the objects of expired messages are recovered:
	// a warning, not a stop
	s.config.NotificationsReconcile = ReconcileWatermark
	is.NoErr(s.checkRetention(ctx, stale, 24*time.Hour, now))
}
