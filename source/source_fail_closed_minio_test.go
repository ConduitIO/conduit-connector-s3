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
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/source"
	"github.com/conduitio/conduit-connector-s3/source/iterator"
	"github.com/matryer/is"
)

func enableVersioning(ctx context.Context, t *testing.T, client *s3.Client, bucket string, status types.BucketVersioningStatus) {
	t.Helper()
	if _, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: &bucket,
		VersioningConfiguration: &types.VersioningConfiguration{Status: status}}); err != nil {
		t.Fatal(err)
	}
}

// TestMinIO_VersioningRefusedWithoutOptIn: change capture on an unversioned or
// suspended bucket never reports a delete, so Open refuses it with
// s3.source.bucket_unversioned; the opt-in opens it; a versioned bucket opens
// without any opt-in.
func TestMinIO_VersioningRefusedWithoutOptIn(t *testing.T) {
	ctx := context.Background()
	client, cfg := minioSourceEnv(t, "")
	bucket := cfg[config.ConfigKeyAWSBucket]
	strict := func() map[string]string {
		c := map[string]string{}
		for k, v := range cfg {
			c[k] = v
		}
		delete(c, source.ConfigKeyAllowUnversionedBucket)
		return c
	}

	t.Run("never enabled", func(t *testing.T) {
		is := is.New(t)
		_, err := tryOpenSource(ctx, t, strict(), nil)
		is.True(errors.Is(err, source.ErrBucketUnversioned))
		_, err = tryOpenSource(ctx, t, cfg, nil) // cfg carries the opt-in
		is.NoErr(err)
	})
	t.Run("suspended", func(t *testing.T) {
		is := is.New(t)
		enableVersioning(ctx, t, client, bucket, types.BucketVersioningStatusEnabled)
		enableVersioning(ctx, t, client, bucket, types.BucketVersioningStatusSuspended)
		_, err := tryOpenSource(ctx, t, strict(), nil)
		is.True(errors.Is(err, source.ErrBucketUnversioned))
	})
	t.Run("enabled", func(t *testing.T) {
		is := is.New(t)
		enableVersioning(ctx, t, client, bucket, types.BucketVersioningStatusEnabled)
		putObject(ctx, t, client, bucket, "doomed")
		c := strict()
		setLookback(c, "2s")
		s := openSource(ctx, t, c, nil)
		seen := map[string]int{}
		drainUntil(ctx, s, seen, waitBudget, func(m map[string]int) bool { return m["doomed"] > 0 })
		is.True(seen["doomed"] > 0)
		time.Sleep(3 * time.Second) // settled: the delete marker is a candidate
		_, err := client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &bucket, Key: aws.String("doomed")})
		is.NoErr(err)
		rec, err := readUntil(ctx, s, waitBudget, func(r opencdc.Record) bool { return r.Operation == opencdc.OperationDelete })
		is.NoErr(err) // the delete is reported, which is what the refusal protects
		is.Equal(string(rec.Key.Bytes()), "doomed")
	})
}

// TestMinIO_StaleMultipartUploadFailsClosed: an in-progress multipart upload
// older than cdc.maxPendingUploadAge that cannot be tracked stops the source
// with s3.source.upload_past_max_age, naming the fix, instead of being
// released; aborting the upload clears the stop; cdc.allowMissedUploads
// restores skip-and-continue.
func TestMinIO_StaleMultipartUploadFailsClosed(t *testing.T) {
	ctx := context.Background()
	client, cfg := minioSourceEnv(t, "")
	bucket := cfg[config.ConfigKeyAWSBucket]
	cfg[source.ConfigKeyLookbackPeriod] = "1s"
	cfg[source.ConfigKeyMaxPendingUploadAge] = "2s"
	key := "slow-upload"
	cu, err := client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: &bucket, Key: &key})
	if err != nil {
		t.Fatal(err)
	}
	part, err := client.UploadPart(ctx, &s3.UploadPartInput{Bucket: &bucket, Key: &key, UploadId: cu.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader("slow body")})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * time.Second) // older than maxPendingUploadAge

	t.Run("stops with the code", func(t *testing.T) {
		is := is.New(t)
		s := openSource(ctx, t, cfg, nil)
		_, err := readWithTimeout(ctx, s, waitBudget)
		is.True(errors.Is(err, iterator.ErrUploadPastMaxAge))
		is.True(strings.Contains(err.Error(), source.ConfigKeyAllowMissedUploads))
		is.True(strings.Contains(err.Error(), source.ConfigKeyMaxPendingUploadAge))
	})
	t.Run("opt-in goes on", func(t *testing.T) {
		is := is.New(t)
		c := map[string]string{}
		for k, v := range cfg {
			c[k] = v
		}
		c[source.ConfigKeyAllowMissedUploads] = "true"
		s := openSource(ctx, t, c, nil)
		_, err := readWithTimeout(ctx, s, 3*time.Second)
		is.True(errors.Is(err, context.DeadlineExceeded)) // an empty snapshot and quiet CDC, no stop
	})
	t.Run("abort clears the stop", func(t *testing.T) {
		is := is.New(t)
		_, err := client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: &bucket, Key: &key, UploadId: cu.UploadId})
		is.NoErr(err)
		s := openSource(ctx, t, cfg, nil)
		_, err = readWithTimeout(ctx, s, 3*time.Second)
		is.True(errors.Is(err, context.DeadlineExceeded))
	})
	_ = part
}

// TestMinIO_VersioningSuspendedWhileRunning: versioning suspended after Open
// stops the source with s3.source.bucket_unversioned at the next poll, instead
// of going on with changed delete and overwrite events.
func TestMinIO_VersioningSuspendedWhileRunning(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := minioSourceEnv(t, "")
	bucket := cfg[config.ConfigKeyAWSBucket]
	delete(cfg, source.ConfigKeyAllowUnversionedBucket)
	enableVersioning(ctx, t, client, bucket, types.BucketVersioningStatusEnabled)
	s := openSource(ctx, t, cfg, nil)
	startCDC(ctx, t, s)
	_, err := readWithTimeout(ctx, s, 2*time.Second)
	is.True(errors.Is(err, context.DeadlineExceeded)) // running
	enableVersioning(ctx, t, client, bucket, types.BucketVersioningStatusSuspended)
	_, err = readWithTimeout(ctx, s, waitBudget)
	is.True(errors.Is(err, source.ErrBucketUnversioned))
}
