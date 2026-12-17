// Copyright © 2022 Meroxa, Inc.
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
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/conduitio/conduit-commons/opencdc"
	s3Conn "github.com/conduitio/conduit-connector-s3"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/source"
	"github.com/conduitio/conduit-connector-s3/source/position"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/matryer/is"
)

const (
	// envMinIOEndpoint carries the MinIO endpoint into the connector's own
	// aws.endpoint configuration, and nowhere else. It is deliberately NOT
	// named AWS_ENDPOINT_URL: the AWS SDK reads that variable itself, so with
	// AWS_ENDPOINT_URL set the client reaches MinIO whether or not the
	// connector's aws.endpoint plumbing works.
	envMinIOEndpoint = "MINIO_ENDPOINT"

	// envAWSEndpointURL is the SDK's own endpoint override. The MinIO test
	// refuses to run with it set, see requireNoSDKEndpointEnv.
	envAWSEndpointURL = "AWS_ENDPOINT_URL"
)

type Object struct {
	key      string
	content  string
	metadata map[string]string
}

func TestSource_SuccessfulSnapshot(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err) // failed to configure the source

	err = underTest.Open(ctx, nil)
	is.NoErr(err) // failed to open the source

	testFiles := addObjectsToBucket(ctx, t, testBucket, "", client, 5)

	// read and assert
	var lastPosition opencdc.Position
	for _, file := range testFiles {
		rec, err := readAndAssert(ctx, t, underTest, file)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		lastPosition = rec.Position
	}

	// The objects were written after Open, so they are newer than the
	// snapshot cut and arrive from change capture, with v2 CDC positions.
	pos, err := position.ParseV2(lastPosition)
	is.NoErr(err)
	is.True(pos.CDC != nil)

	_, err = underTest.Read(ctx)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))

	_ = underTest.Teardown(ctx)
}

func TestSource_SnapshotRestart(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err) // failed to parse the configuration

	// set a non nil position
	err = underTest.Open(ctx, []byte("file3_s0"))
	is.NoErr(err) // failed to open the source

	testFiles := addObjectsToBucket(ctx, t, testBucket, "", client, 10)

	// read and assert
	for _, file := range testFiles {
		// first position is not nil, then snapshot will start from beginning
		_, err := readAndAssert(ctx, t, underTest, file)
		is.NoErr(err)
	}
	_ = underTest.Teardown(ctx)
}

func TestSource_EmptyBucket(t *testing.T) {
	is := is.New(t)
	_, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = underTest.Open(context.Background(), nil)
	is.NoErr(err)

	_, err = underTest.Read(ctx)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))

	_ = underTest.Teardown(ctx)
}

func TestSource_StartCDCAfterEmptyBucket(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = underTest.Open(context.Background(), nil)
	is.NoErr(err)

	// read bucket while empty
	_, err = underTest.Read(ctx)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))

	// write files to bucket
	addObjectsToBucket(ctx, t, testBucket, "", client, 3)

	// read one record and assert position type is CDC
	obj, err := readWithTimeout(ctx, underTest, time.Second*10)
	if err != nil {
		t.Fatal(err)
	}

	pos, err := position.ParseV2(obj.Position)
	is.NoErr(err)
	is.True(pos.CDC != nil)

	_ = underTest.Teardown(ctx)
}

func TestSource_NonExistentBucket(t *testing.T) {
	is := is.New(t)
	_, cfg := prepareIntegrationTest(t)
	ctx := context.Background()

	underTest := &source.Source{}

	// set the bucket name to a unique uuid
	cfg[config.ConfigKeyAWSBucket] = uuid.NewString()

	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err) // error while configuring the source

	// bucket existence check at "Open"
	err = underTest.Open(context.Background(), nil)
	is.True(err != nil) // should return an error for non-existent buckets
}

func TestSource_CDC_ReadRecordsInsert(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = underTest.Open(context.Background(), nil)
	is.NoErr(err)

	testFiles := addObjectsToBucket(ctx, t, testBucket, "", client, 3)

	// read and assert
	for _, file := range testFiles {
		_, err := readAndAssert(ctx, t, underTest, file)
		is.NoErr(err)
	}

	// make sure the update action has a different lastModifiedDate
	// because CDC iterator detects files from after maxLastModifiedDate by initial load
	time.Sleep(time.Second)

	content := uuid.NewString()
	buf := strings.NewReader(content)
	testFileName := "test-file"
	// insert a file to the bucket
	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(testBucket),
		Key:           aws.String(testFileName),
		Body:          buf,
		ContentLength: aws.Int64(int64(buf.Len())),
	})
	is.NoErr(err)

	// the insert should have been detected (redelivery of the snapshot's
	// objects after the handoff is allowed, so skip over it)
	obj, err := readUntil(ctx, underTest, time.Second*15, func(r opencdc.Record) bool {
		return string(r.Key.Bytes()) == testFileName
	})
	is.NoErr(err)
	is.Equal(string(obj.Key.Bytes()), testFileName)

	_ = underTest.Teardown(ctx)
}

func TestSource_CDC_UpdateWithVersioning(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	underTest := &source.Source{}

	// make the bucket versioned
	_, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(testBucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	is.NoErr(err) // couldn't create a versioned bucket

	err = sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = underTest.Open(context.Background(), nil)
	is.NoErr(err)

	testFiles := addObjectsToBucket(ctx, t, testBucket, "", client, 1)

	// read and assert
	_, err = readAndAssert(ctx, t, underTest, testFiles[0])
	is.NoErr(err)

	// make sure the update action has a different lastModifiedDate
	// because CDC iterator detects files from after maxLastModifiedDate by initial load
	time.Sleep(time.Second)

	content := uuid.NewString()
	buf := strings.NewReader(content)
	testFileName := testFiles[0].key
	expectedOperation := opencdc.OperationUpdate
	// PutObject here will update an already existing object, this would just change the lastModified date
	_, err = client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(testBucket),
		Key:           aws.String(testFileName),
		Body:          buf,
		ContentLength: aws.Int64(int64(buf.Len())),
	})
	is.NoErr(err)

	obj, err := readUntil(ctx, underTest, time.Second*10, func(r opencdc.Record) bool {
		return r.Operation == expectedOperation
	})
	is.NoErr(err)

	// the update should be detected

	is.Equal(string(obj.Key.Bytes()), testFileName)
	is.Equal(string(obj.Payload.After.Bytes()), content)
	is.Equal(obj.Operation, expectedOperation)

	_ = underTest.Teardown(ctx)
}

func TestSource_CDC_DeleteWithVersioning(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = underTest.Open(context.Background(), nil)
	is.NoErr(err)

	testFiles := addObjectsToBucket(ctx, t, testBucket, "", client, 5)

	// make the bucket versioned
	_, err = client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(testBucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	is.NoErr(err) // couldn't create a versioned bucket

	// read and assert
	for _, file := range testFiles {
		_, err := readAndAssert(ctx, t, underTest, file)
		is.NoErr(err) // unexpected error
	}

	// make sure the update action has a different lastModifiedDate
	// because CDC iterator detects files from after maxLastModifiedDate by initial load
	time.Sleep(time.Second)

	testFileName := "file0001" // already exists in the bucket
	expectedOperation := opencdc.OperationDelete
	// Delete a file that exists in the bucket
	_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(testBucket),
		Key:    aws.String(testFileName),
	})
	is.NoErr(err)

	obj, err := readUntil(ctx, underTest, time.Second*10, func(r opencdc.Record) bool {
		return r.Operation == expectedOperation
	})
	is.NoErr(err)

	is.Equal(string(obj.Key.Bytes()), testFileName)
	is.Equal(obj.Operation, expectedOperation)

	err = underTest.Teardown(ctx)
	is.NoErr(err)
}

func TestSource_CDC_EmptyBucketWithDeletedObjects(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = underTest.Open(context.Background(), nil)
	is.NoErr(err)

	// make the bucket versioned
	_, err = client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(testBucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	is.NoErr(err) // couldn't create a versioned bucket

	// add one file
	addObjectsToBucket(ctx, t, testBucket, "", client, 1)

	// delete the added file
	testFileName := "file0000"
	// Delete a file that exists in the bucket
	_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(testBucket),
		Key:    aws.String(testFileName),
	})
	is.NoErr(err)

	// The delete happened after Open, so CDC must report it. (This test used
	// to assert the opposite, which encoded #1032: anything written between
	// Open and the switch to CDC was silently dropped.) The create is not
	// reported because the object's only version is hidden behind the delete
	// marker.
	rec, err := readWithTimeout(ctx, underTest, 5*time.Second)
	is.NoErr(err)
	is.Equal(rec.Operation, opencdc.OperationDelete)
	is.Equal(string(rec.Key.Bytes()), testFileName)

	err = underTest.Teardown(ctx)
	is.NoErr(err)
}

func TestSource_CDCPosition(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	addObjectsToBucket(ctx, t, testBucket, "", client, 2)

	// make the bucket versioned
	_, err = client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket:                  aws.String(testBucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	})
	is.NoErr(err) // couldn't create a versioned bucket

	testFileName := "file0001" // already exists in the bucket
	expectedOperation := opencdc.OperationDelete
	// Delete a file that exists in the bucket
	_, err = client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(testBucket),
		Key:    aws.String(testFileName),
	})
	is.NoErr(err)

	// initialize the connector to start detecting changes from the past, so all the bucket is new data
	err = underTest.Open(context.Background(), []byte("file0001_c1634049397"))
	is.NoErr(err)

	_, err = underTest.Read(ctx)
	// error is expected after resetting the connector with a new CDC position
	is.True(err != nil) // S3 connector should return a BackoffRetry error for the first Read() call after starting CDC

	obj, err := readWithTimeout(ctx, underTest, time.Second*10)
	is.NoErr(err)
	// the Read should return the first file from the bucket, since in has the oldest modified date
	is.Equal(string(obj.Key.Bytes()), "file0000")

	// next read should return the deleted file
	obj2, err := readWithTimeout(ctx, underTest, time.Second*10)
	is.NoErr(err)
	is.Equal(string(obj2.Key.Bytes()), testFileName)
	is.Equal(obj2.Operation, expectedOperation)

	err = underTest.Teardown(ctx)
	is.NoErr(err)
}

func TestSource_SnapshotWithPrefix(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	testPrefix := "conduit-test-snapshot-prefix-"
	cfg[config.ConfigKeyPrefix] = testPrefix
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = underTest.Open(context.Background(), nil)
	is.NoErr(err)

	// put two items without prefix
	_ = addObjectsToBucket(ctx, t, testBucket, "", client, 2)
	// put two items with prefix
	testFiles := addObjectsToBucket(ctx, t, testBucket, testPrefix, client, 2)

	// read and assert
	for _, file := range testFiles {
		_, err := readAndAssert(ctx, t, underTest, file)
		is.NoErr(err) // unexpected error
	}

	// should return ErrBackoffRetry and not read items without the specified prefix
	_, err = underTest.Read(ctx)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))

	err = underTest.Teardown(ctx)
	is.NoErr(err)
}

func TestSource_CDCWithPrefix(t *testing.T) {
	is := is.New(t)
	client, cfg := prepareIntegrationTest(t)

	ctx := context.Background()
	testBucket := cfg[config.ConfigKeyAWSBucket]
	testPrefix := "conduit-test-cdc-prefix-"
	cfg[config.ConfigKeyPrefix] = testPrefix
	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err)

	err = underTest.Open(context.Background(), nil)
	is.NoErr(err)

	// should return ErrBackoffRetry, switch to CDC
	_, err = underTest.Read(ctx)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))

	// put more items for CDC iterator
	_ = addObjectsToBucket(ctx, t, testBucket, "", client, 2)
	testFiles := addObjectsToBucket(ctx, t, testBucket, testPrefix, client, 1)

	// read one record
	obj, err := readWithTimeout(ctx, underTest, time.Second*10)
	is.NoErr(err)

	// compare the keys
	gotKey := string(obj.Key.Bytes())
	is.Equal(gotKey, testFiles[0].key)

	// should return ErrBackoffRetry and not read items without the specified prefix
	_, err = underTest.Read(ctx)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))

	err = underTest.Teardown(ctx)
	is.NoErr(err)
}

// TestSource_MinIO exercises the source read path against a MinIO
// S3-compatible store (test/docker-compose.yml, `make test-integration-s3`).
// It is the source-side counterpart of TestS3MinIO in the destination package:
// with aws.endpoint and aws.pathStyle configured, the source must list and
// read objects back from MinIO, which does not recognize virtual-hosted
// addressing in its default setup (no MINIO_DOMAIN): the source's HeadBucket
// comes back with a 400 Bad Request, and the destination's PutObject with a
// 404 NoSuchBucket or a 400 MalformedXML depending on the key prefix
// (ConduitIO/conduit-connector-s3#963).
//
// The endpoint arrives in MINIO_ENDPOINT rather than AWS_ENDPOINT_URL, so that
// the connector's aws.endpoint configuration is the only thing that can point
// the SDK at MinIO: the AWS SDK reads AWS_ENDPOINT_URL itself, and with it set
// this test would pass even with that configuration ignored.
//
// The test is skipped when MINIO_ENDPOINT is unset (a plain `make test` run).
// When it is set the caller asked for this test, so missing credentials or an
// unreachable endpoint fail instead of silently skipping.
func TestSource_MinIO(t *testing.T) {
	is := is.New(t)
	ctx := context.Background()

	endpoint := os.Getenv(envMinIOEndpoint)
	if endpoint == "" {
		t.Skipf("%v env var must be set", envMinIOEndpoint)
	}
	requireNoSDKEndpointEnv(t)

	awsAccessKeyID := os.Getenv("AWS_ACCESS_KEY_ID")
	awsSecretAccessKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	awsRegion := os.Getenv("AWS_REGION")
	if awsAccessKeyID == "" || awsSecretAccessKey == "" || awsRegion == "" {
		t.Fatal("AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and AWS_REGION must be set for the MinIO integration test")
	}
	// MINIO_ENDPOINT is specific to this suite, so if it is set the caller
	// asked for the test: an unreachable endpoint is a failure, not a reason
	// to skip. A silent skip here is exactly what would hide a broken setup.
	if !endpointReachable(ctx, endpoint) {
		t.Fatalf("endpoint %q not reachable: start MinIO with `docker compose -f test/docker-compose.yml up -d --wait`, or unset %s to skip this test", endpoint, envMinIOEndpoint)
	}

	cfg := map[string]string{
		config.ConfigKeyAWSAccessKeyID:     awsAccessKeyID,
		config.ConfigKeyAWSSecretAccessKey: awsSecretAccessKey,
		config.ConfigKeyAWSRegion:          awsRegion,
		config.ConfigKeyAWSEndpoint:        endpoint,
		config.ConfigKeyAWSPathStyle:       "true",
		source.ConfigKeyPollingPeriod:      "100ms",
		// The test bucket is unversioned; the refusal is covered by TestMinIO_Versioning*.
		source.ConfigKeyAllowUnversionedBucket: "true",
		source.ConfigKeyAllowLossyListing:      "true", // listing mode; the refusal is TestOpen_ListingLossy
	}

	client := newEndpointS3Client(t, cfg)
	// prefix + uuid must stay within the 63-character S3 bucket-name limit
	bucket := "conduit-s3-minio-src-" + uuid.NewString()
	createTestBucket(t, client, bucket)
	t.Cleanup(func() {
		clearTestBucket(t, client, bucket)
		deleteTestBucket(t, client, bucket)
	})
	cfg[config.ConfigKeyAWSBucket] = bucket

	underTest := &source.Source{}
	err := sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().SourceParams)
	is.NoErr(err) // failed to configure the source

	err = underTest.Open(ctx, nil)
	is.NoErr(err) // failed to open the source

	testFiles := addObjectsToBucket(ctx, t, bucket, "", client, 3)

	// Read the objects back from MinIO. They were written after Open, so
	// they are newer than the snapshot cut and arrive from change capture
	// after a poll, not from the first Read (design: ConduitIO/conduit
	// 20261015-s3-source-exact-resume.md, "Behavior change for recent
	// objects").
	want := map[string]Object{}
	for _, f := range testFiles {
		want[f.key] = f
	}
	deadline := time.Now().Add(waitBudget)
	for len(want) > 0 && time.Now().Before(deadline) {
		rec, err := readWithTimeout(ctx, underTest, 5*time.Second)
		if err != nil {
			continue
		}
		f, ok := want[string(rec.Key.Bytes())]
		if !ok {
			t.Fatalf("unexpected or repeated record %q", rec.Key.Bytes())
		}
		is.Equal(string(rec.Payload.After.Bytes()), f.content)
		for k, v := range f.metadata {
			is.Equal(rec.Metadata[k], v)
		}
		delete(want, f.key)
	}
	is.Equal(len(want), 0) // every object was delivered

	_, err = underTest.Read(ctx)
	is.True(errors.Is(err, sdk.ErrBackoffRetry))

	err = underTest.Teardown(ctx)
	is.NoErr(err)
}

// envAllowRealAWS opts in to running the integration tests against real AWS
// S3 with the AWS_* credentials of the environment. Without it they run only
// against MinIO (MINIO_ENDPOINT), so that credentials that happen to be in the
// environment never make a test touch a real account by accident.
const envAllowRealAWS = "S3_ALLOW_REAL_AWS"

func prepareIntegrationTest(t *testing.T) (*s3.Client, map[string]string) {
	cfg, err := parseIntegrationConfig()
	if err != nil {
		t.Skip(err)
	}

	var client *s3.Client
	if endpoint := os.Getenv(envMinIOEndpoint); endpoint != "" {
		requireNoSDKEndpointEnv(t)
		cfg[config.ConfigKeyAWSEndpoint] = endpoint
		cfg[config.ConfigKeyAWSPathStyle] = "true"
		client = newEndpointS3Client(t, cfg)
	} else {
		if os.Getenv(envAllowRealAWS) != "1" {
			t.Skipf("neither %s (MinIO) nor %s=1 (real AWS) is set", envMinIOEndpoint, envAllowRealAWS)
		}
		client, err = newS3Client(cfg)
		if err != nil {
			t.Fatalf("could not create S3 client: %v", err)
		}
	}

	bucket := "conduit-s3-source-test-" + uuid.NewString()
	createTestBucket(t, client, bucket)
	t.Cleanup(func() {
		clearTestBucket(t, client, bucket)
		deleteTestBucket(t, client, bucket)
	})

	cfg[config.ConfigKeyAWSBucket] = bucket

	return client, cfg
}

// endpointReachable reports whether the endpoint's host:port accepts TCP
// connections, so the MinIO integration test can tell "MinIO is not running"
// from a genuine connector failure.
func endpointReachable(ctx context.Context, endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" {
		return false
	}
	dialer := &net.Dialer{Timeout: 2 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", u.Host)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

// requireNoSDKEndpointEnv fails the test when AWS_ENDPOINT_URL is set. The AWS
// SDK reads that variable itself (aws-sdk-go-v2 config/env_config.go ->
// cfg.BaseEndpoint -> resolveBaseEndpoint), so it would redirect the client to
// MinIO independently of the connector's aws.endpoint configuration and the
// test would no longer prove that configuration works.
func requireNoSDKEndpointEnv(t *testing.T) {
	t.Helper()
	if v := os.Getenv(envAWSEndpointURL); v != "" {
		t.Fatalf("%s is set (%q): the AWS SDK reads it itself, so it would point the client at the endpoint regardless of whether the connector's %s configuration works. Unset it before running the MinIO integration tests.",
			envAWSEndpointURL, v, config.ConfigKeyAWSEndpoint)
	}
}

// newEndpointS3Client returns an S3 client pointed at a custom endpoint using
// path-style addressing, used by the MinIO integration test.
func newEndpointS3Client(t *testing.T, cfg map[string]string) *s3.Client {
	t.Helper()
	awsCredsProvider := credentials.NewStaticCredentialsProvider(
		cfg[config.ConfigKeyAWSAccessKeyID],
		cfg[config.ConfigKeyAWSSecretAccessKey],
		"",
	)

	awsConfig, err := awsconfig.LoadDefaultConfig(
		context.Background(),
		awsconfig.WithRegion(cfg[config.ConfigKeyAWSRegion]),
		awsconfig.WithCredentialsProvider(awsCredsProvider),
	)
	if err != nil {
		t.Fatalf("could not create AWS config: %v", err)
	}

	return s3.NewFromConfig(awsConfig, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(cfg[config.ConfigKeyAWSEndpoint])
		o.UsePathStyle = true
	})
}

func newS3Client(cfg map[string]string) (*s3.Client, error) {
	awsCredsProvider := credentials.NewStaticCredentialsProvider(
		cfg[config.ConfigKeyAWSAccessKeyID],
		cfg[config.ConfigKeyAWSSecretAccessKey],
		"",
	)

	awsConfig, err := awsconfig.LoadDefaultConfig(
		context.Background(),
		awsconfig.WithRegion(cfg[config.ConfigKeyAWSRegion]),
		awsconfig.WithCredentialsProvider(awsCredsProvider),
	)
	if err != nil {
		return nil, err
	}

	client := s3.NewFromConfig(awsConfig)
	return client, nil
}

func createTestBucket(t *testing.T, client *s3.Client, bucket string) {
	start := time.Now()
	defer func() {
		t.Logf("created test bucket %q in %v", bucket, time.Since(start))
	}()

	// By default, s3 buckets are created in us-east-1 if no LocationConstraint
	// is specified. As our test client is configured to use the region coming from
	// AWS_REGION env var, it might differ from the default one, so here we force
	// the bucket creation to use the same region.
	// More info at https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingBucket.html#bucket-config-options-intro

	region := os.Getenv("AWS_REGION")

	// createConfig must be a pointer so that we only set it to nonnil when
	// region is a valid location constraint. Otherwise this might fail in ci
	// with a MalformedXML error.
	var createConfig *types.CreateBucketConfiguration
	for _, value := range types.BucketLocationConstraint.Values("") {
		if region == string(value) {
			createConfig = &types.CreateBucketConfiguration{
				LocationConstraint: value,
			}
			break
		}
	}

	_, err := client.CreateBucket(context.Background(), &s3.CreateBucketInput{
		Bucket:                    &bucket,
		CreateBucketConfiguration: createConfig,
	})
	if err != nil {
		t.Fatalf("could not create bucket: %v", err)
	}
}

func deleteTestBucket(t *testing.T, client *s3.Client, bucket string) {
	start := time.Now()
	defer func() {
		t.Logf("deleted test bucket %q in %v", bucket, time.Since(start))
	}()

	_, err := client.DeleteBucket(context.Background(), &s3.DeleteBucketInput{
		Bucket: aws.String(bucket),
	})
	if err != nil {
		t.Fatalf("could not delete bucket: %v", err)
	}
}

func clearTestBucket(t *testing.T, client *s3.Client, bucket string) {
	ctx := context.Background()

	start := time.Now()
	defer func() {
		t.Logf("cleared test bucket %q in %v", bucket, time.Since(start))
	}()

	var deleteObjects []types.ObjectIdentifier

	var nextKey *string
	for {
		input := &s3.ListObjectVersionsInput{
			Bucket:    aws.String(bucket),
			KeyMarker: nextKey,
		}
		list, err := client.ListObjectVersions(ctx, input)
		if err != nil {
			t.Fatalf("could not list object versions: %v", err)
		}

		for _, d := range list.Versions {
			deleteObjects = append(deleteObjects, types.ObjectIdentifier{
				Key:       d.Key,
				VersionId: d.VersionId,
			})
		}
		for _, d := range list.DeleteMarkers {
			deleteObjects = append(deleteObjects, types.ObjectIdentifier{
				Key:       d.Key,
				VersionId: d.VersionId,
			})
		}

		if !*list.IsTruncated {
			break
		}
		nextKey = list.NextKeyMarker
	}

	// DeleteObjects accepts at most 1000 keys per request.
	for len(deleteObjects) > 0 {
		n := min(len(deleteObjects), 1000)
		_, err := client.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: aws.String(bucket),
			Delete: &types.Delete{
				Objects: deleteObjects[:n],
			},
		})
		if err != nil {
			t.Fatalf("could not delete objects: %v", err)
		}
		deleteObjects = deleteObjects[n:]
	}
}

func parseIntegrationConfig() (map[string]string, error) {
	awsAccessKeyID := os.Getenv("AWS_ACCESS_KEY_ID")

	if awsAccessKeyID == "" {
		return map[string]string{}, errors.New("AWS_ACCESS_KEY_ID env var must be set")
	}

	awsSecretAccessKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	if awsSecretAccessKey == "" {
		return map[string]string{}, errors.New("AWS_SECRET_ACCESS_KEY env var must be set")
	}

	awsRegion := os.Getenv("AWS_REGION")
	if awsRegion == "" {
		return map[string]string{}, errors.New("AWS_REGION env var must be set")
	}

	return map[string]string{
		config.ConfigKeyAWSAccessKeyID:     awsAccessKeyID,
		config.ConfigKeyAWSSecretAccessKey: awsSecretAccessKey,
		config.ConfigKeyAWSRegion:          awsRegion,
		source.ConfigKeyPollingPeriod:      "100ms",
		// Real-AWS test buckets are not necessarily versioned; the refusal is
		// covered by TestMinIO_Versioning* and TestOpen_Versioning.
		source.ConfigKeyAllowUnversionedBucket: "true",
		source.ConfigKeyAllowLossyListing:      "true", // listing mode; the refusal is TestOpen_ListingLossy
	}, nil
}

var testMetadata = map[string]string{
	"key1": "value1",
	"key2": "value2",
}

func addObjectsToBucket(ctx context.Context, t *testing.T, testBucket, prefix string, client *s3.Client, num int) []Object {
	testFiles := make([]Object, num)
	for i := 0; i < num; i++ {
		key := fmt.Sprintf("%sfile%04d", prefix, i)
		content := uuid.NewString()
		buf := strings.NewReader(content)
		testFiles[i] = Object{
			key:      key,
			content:  content,
			metadata: testMetadata,
		}
		_, err := client.PutObject(ctx, &s3.PutObjectInput{
			Bucket:        aws.String(testBucket),
			Key:           aws.String(key),
			Body:          buf,
			ContentLength: aws.Int64(int64(buf.Len())),
			Metadata:      testMetadata,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return testFiles
}

// readWithTimeout will try to read the next record until the timeout is reached.
func readWithTimeout(ctx context.Context, source *source.Source, timeout time.Duration) (opencdc.Record, error) {
	timeoutTimer := time.After(timeout)

	for {
		rec, err := source.Read(ctx)
		if !errors.Is(err, sdk.ErrBackoffRetry) {
			return rec, err
		}

		select {
		case <-time.After(time.Millisecond * 100):
			// try again
		case <-timeoutTimer:
			return opencdc.Record{}, context.DeadlineExceeded
		}
	}
}

// readUntil reads records until one satisfies want or the timeout is reached.
// The snapshot-to-CDC handoff may redeliver recent objects (at-least-once), so
// tests that look for a specific later change must not assume it is next.
func readUntil(ctx context.Context, source *source.Source, timeout time.Duration, want func(opencdc.Record) bool) (opencdc.Record, error) {
	deadline := time.Now().Add(timeout)
	for {
		left := time.Until(deadline)
		if left <= 0 {
			return opencdc.Record{}, context.DeadlineExceeded
		}
		rec, err := readWithTimeout(ctx, source, left)
		if err != nil || want(rec) {
			return rec, err
		}
	}
}

// readAndAssert will read the next record and assert that the returned record is
// the same as the wanted object.
// readAndAssert reads the next record and checks it is want. Objects written
// after Open arrive from change capture after a poll, so it waits while the
// source reports ErrBackoffRetry, up to waitBudget.
func readAndAssert(ctx context.Context, t *testing.T, source *source.Source, want Object) (opencdc.Record, error) {
	t.Helper()
	deadline := time.Now().Add(waitBudget)
	got, err := source.Read(ctx)
	for errors.Is(err, sdk.ErrBackoffRetry) && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
		got, err = source.Read(ctx)
	}
	if err != nil {
		return got, err
	}

	gotKey := string(got.Key.Bytes())
	gotPayload := string(got.Payload.After.Bytes())
	if gotKey != want.key {
		t.Fatalf("expected key: %s\n got: %s", want.key, gotKey)
	}
	if gotPayload != want.content {
		t.Fatalf("expected content: %s\n got: %s", want.content, gotPayload)
	}
	for key, val := range want.metadata {
		if got.Metadata[key] != val {
			t.Fatalf("expected metadata key %q to be %q, got %q", key, val, got.Metadata[key])
		}
	}

	return got, err
}
