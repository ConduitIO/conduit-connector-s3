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
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/source"
	"github.com/matryer/is"
)

// Listing-mode change capture loses change events without an error (#1150,
// #1183). Open refuses it with s3.source.listing_lossy unless
// cdc.allowLossyListing is set (TestOpen_ListingLossy covers that without a
// store). The tests below run against MinIO:
//
//   - TestMinIO_ListingLossyRefusedWithoutOptIn: the refusal on a real store.
//   - TestMinIO_ListingLossy_*_ExpectedFailure: with the opt-in, each limit the
//     refusal names still happens. They are expected failures: each asserts
//     the loss and fails if it stops reproducing, so that whoever fixes a limit
//     also updates s3.source.listing_lossy, the README and this file.
//
// Limit (f), undelete and permanent delete of the latest version, has no test
// here; it is named in the refusal from #1150.

const expectedFailureFixed = "listing-mode limit %s no longer reproduces: if it is fixed, remove it from s3.source.listing_lossy (source.go), the README and this test"

// withoutOptIn returns cfg without cdc.allowLossyListing.
func withoutOptIn(cfg map[string]string) map[string]string {
	c := make(map[string]string, len(cfg))
	for k, v := range cfg {
		if k != source.ConfigKeyAllowLossyListing {
			c[k] = v
		}
	}
	return c
}

func TestMinIO_ListingLossyRefusedWithoutOptIn(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	_, cfg := minioSourceEnv(t, "")

	_, err := tryOpenSource(ctx, t, withoutOptIn(cfg), nil)
	is.True(errors.Is(err, source.ErrListingLossy))
	is.True(strings.Contains(err.Error(), "mode: notifications"))

	_, err = tryOpenSource(ctx, t, cfg, nil) // with the opt-in
	is.NoErr(err)
}

// Limit (b): an object that becomes visible in listings later than
// lookbackPeriod after its LastModified (replica lag, a slow PUT, a restore)
// is never delivered. A proxy hides the object from listings for longer than
// the lookback, as replica lag would.
func TestMinIO_ListingLossy_LateVisible_ExpectedFailure(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	var hidden atomic.Bool
	proxy := minioProxy(t, os.Getenv(envMinIOEndpoint), proxyOpts{hide: func(key string) bool {
		return key == "late" && hidden.Load()
	}})
	client, cfg := minioSourceEnv(t, proxy)
	setLookback(cfg, "1s")
	bucket := cfg[config.ConfigKeyAWSBucket]
	s := openSource(ctx, t, cfg, nil)
	startCDC(ctx, t, s)

	hidden.Store(true)
	putObject(ctx, t, client, bucket, "late")
	time.Sleep(3100 * time.Millisecond)
	putObject(ctx, t, client, bucket, "newer")
	rec, err := readWithTimeout(ctx, s, 10*time.Second)
	is.NoErr(err)
	is.Equal(string(rec.Key.Bytes()), "newer")

	time.Sleep(4 * time.Second) // visible 4s+ after its LastModified, lookback 1s
	hidden.Store(false)
	seen := drainKeys(ctx, s, 3*time.Second)
	if seen["late"] != 0 {
		t.Fatalf(expectedFailureFixed+": the late-visible object was delivered (%v)", "(b)", seen)
	}
}

// Limit (c): an identical re-put of an object within the same second is not
// seen. In an unversioned bucket the version id is always "null", and an
// identical body has the same ETag, so the listing cannot tell the second
// write from the first. Every LastModified is forced to the same second.
func TestMinIO_ListingLossy_SameSecondIdenticalReput_ExpectedFailure(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	proxy := minioProxy(t, os.Getenv(envMinIOEndpoint), proxyOpts{lastModified: fixedSecond()})
	client, cfg := minioSourceEnv(t, proxy)
	bucket := cfg[config.ConfigKeyAWSBucket]
	s := openSource(ctx, t, cfg, nil)
	startCDC(ctx, t, s)

	put := func() {
		_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("k"), Body: strings.NewReader("same")})
		is.NoErr(err)
	}
	put()
	rec, err := readWithTimeout(ctx, s, 10*time.Second)
	is.NoErr(err)
	is.Equal(string(rec.Key.Bytes()), "k")

	put() // the same body again, in the same (forced) second
	seen := drainKeys(ctx, s, 3*time.Second)
	if seen["k"] != 0 {
		t.Fatalf(expectedFailureFixed+": the identical re-put was delivered (%v)", "(c)", seen)
	}
}

// Limit (e): in a versioned bucket, versions written and superseded between
// two polls are collapsed to the latest. Three versions are written within a
// few milliseconds of each other and the polling period is 3s, so at most one
// poll can fall between them and at least one intermediate version is never
// emitted.
func TestMinIO_ListingLossy_IntermediateVersionsCollapsed_ExpectedFailure(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()
	client, cfg := minioSourceEnv(t, "")
	bucket := cfg[config.ConfigKeyAWSBucket]
	enableVersioning(ctx, t, client, bucket, types.BucketVersioningStatusEnabled)
	cfg[source.ConfigKeyPollingPeriod] = "3s"
	s := openSource(ctx, t, cfg, nil)
	startCDC(ctx, t, s)

	for _, body := range []string{"v1", "v2", "v3"} {
		_, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("k"), Body: strings.NewReader(body)})
		is.NoErr(err)
	}
	payloads := map[string]int{}
	deadline := time.Now().Add(20 * time.Second)
	for payloads["v3"] == 0 && time.Now().Before(deadline) {
		rec, err := readWithTimeout(ctx, s, 10*time.Second)
		if err != nil {
			break
		}
		payloads[string(rec.Payload.After.Bytes())]++
	}
	is.True(payloads["v3"] > 0) // the latest version is delivered
	if payloads["v1"] > 0 && payloads["v2"] > 0 {
		t.Fatalf(expectedFailureFixed+": every intermediate version was delivered (%v)", "(e)", payloads)
	}
}
