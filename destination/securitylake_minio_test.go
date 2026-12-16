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
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/conduitio/conduit-commons/opencdc"
	s3Conn "github.com/conduitio/conduit-connector-s3"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/destination"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/matryer/is"
)

// TestS3MinIO_SecurityLake writes OCSF events through the destination with
// layout security-lake to MinIO: one object per class, account and event day
// under ext/<source>/<sourceVersion>/region=/accountId=/eventDay=, zstd typed
// Parquet whose rows read back with arrow-go; no probe object; a refused
// record leaves the earlier ones written.
func TestS3MinIO_SecurityLake(t *testing.T) {
	ctx := context.Background()
	endpoint := os.Getenv(EnvMinIOEndpoint)
	if endpoint == "" {
		t.Skipf("%v env var must be set", EnvMinIOEndpoint)
	}
	requireNoSDKEndpointEnv(t)
	is := is.New(t)
	env := getEnv(EnvAWSAccessKeyID, EnvAWSSecretAccessKey, EnvAWSS3Bucket, EnvAWSRegion)
	failOnEmptyEnv(t, env)
	env[EnvMinIOEndpoint] = endpoint
	bucket := env[EnvAWSS3Bucket]
	s3Client := newPathStyleS3Client(t, env)
	_, err := s3Client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
	if err != nil && !strings.Contains(err.Error(), "BucketAlreadyOwnedByYou") && !strings.Contains(err.Error(), "BucketAlreadyExists") {
		t.Fatalf("create bucket: %v", err)
	}
	source := "minio-" + uuid.NewString()[:8]
	ev := func(i int, day int, account string, class int) opencdc.Record {
		e := map[string]any{
			"class_uid": class, "category_uid": class / 1000, "activity_id": 1, "type_uid": class*100 + 1, "severity_id": 1,
			"time":     int64(1796083200000) + int64(day-1)*86400000,
			"metadata": map[string]any{"version": "1.3.0", "uid": fmt.Sprintf("e%d", i), "product": map[string]any{"name": "p", "vendor_name": "v"}},
			"unmapped": map[string]any{"i": i},
		}
		if account != "" {
			e["cloud"] = map[string]any{"provider": "AWS", "account": map[string]any{"uid": account}}
		}
		b, _ := json.Marshal(e)
		return opencdc.Record{Operation: opencdc.OperationCreate, Position: opencdc.Position(fmt.Sprintf("p%d", i)),
			Payload: opencdc.Change{After: opencdc.RawData(b)}}
	}
	cfg := map[string]string{
		config.ConfigKeyAWSAccessKeyID:       env[EnvAWSAccessKeyID],
		config.ConfigKeyAWSSecretAccessKey:   env[EnvAWSSecretAccessKey],
		config.ConfigKeyAWSRegion:            "us-west-1",
		config.ConfigKeyAWSBucket:            bucket,
		config.ConfigKeyAWSEndpoint:          endpoint,
		config.ConfigKeyAWSPathStyle:         "true",
		destination.ConfigKeyFormat:          "parquet",
		"layout":                             "security-lake",
		"securityLake.sources":               "3002:" + source + ":1.0",
		"securityLake.accountId":             "123456789012",
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
	}
	underTest := destination.NewDestination()
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().DestinationParams))
	is.NoErr(underTest.Open(ctx))
	batch := []opencdc.Record{ev(0, 15, "123456789012", 3002), ev(1, 15, "", 3002), ev(2, 14, "123456789012", 3002),
		ev(3, 15, "123456789012", 3002), ev(4, 15, "123456789012", 3001), ev(5, 15, "123456789012", 3002)}
	n, err := underTest.Write(ctx, batch)
	is.Equal(n, 4) // the 3001 record is refused (class_unrouted); the four before it are stored
	is.True(err != nil && strings.Contains(err.Error(), "securitylake.class_unrouted"))
	is.NoErr(underTest.Teardown(ctx))

	list, err := s3Client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("ext/" + source + "/")})
	is.NoErr(err)
	byDir := map[string][]string{}
	for _, o := range list.Contents {
		k := aws.ToString(o.Key)
		is.True(!strings.Contains(k, ".conduit-probe"))
		is.True(strings.HasSuffix(k, ".parquet"))
		dir := k[:strings.LastIndex(k, "/")]
		obj, err := s3Client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: o.Key})
		is.NoErr(err)
		body, err := io.ReadAll(obj.Body)
		_ = obj.Body.Close()
		is.NoErr(err)
		tbl, err := pqarrow.ReadTable(ctx, bytes.NewReader(body), parquet.NewReaderProperties(memory.DefaultAllocator),
			pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		is.NoErr(err)
		md := tbl.Column(tbl.Schema().FieldIndices("metadata")[0]).Data().Chunk(0).(*array.Struct)
		uidIdx, ok := md.DataType().(*arrow.StructType).FieldIdx("uid")
		is.True(ok)
		for r := 0; r < int(tbl.NumRows()); r++ {
			byDir[dir] = append(byDir[dir], md.Field(uidIdx).(*array.String).Value(r))
		}
		tbl.Release()
	}
	for _, v := range byDir {
		sort.Strings(v)
	}
	base := "ext/" + source + "/1.0/region=us-west-1/"
	is.Equal(byDir, map[string][]string{
		base + "accountId=123456789012/eventDay=20261215": {"e0", "e3"},
		base + "accountId=external/eventDay=20261215":     {"e1"},
		base + "accountId=123456789012/eventDay=20261214": {"e2"},
	})
}
