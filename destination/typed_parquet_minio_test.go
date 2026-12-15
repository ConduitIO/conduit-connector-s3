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
	"math/big"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-commons/schema"
	s3Conn "github.com/conduitio/conduit-connector-s3"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/destination"
	sdk "github.com/conduitio/conduit-connector-sdk"
	sdkschema "github.com/conduitio/conduit-connector-sdk/schema"
	"github.com/google/uuid"
	"github.com/matryer/is"
)

const minioTypedSchema = `{"type":"record","name":"event","fields":[
 {"name":"class_uid","type":"int"},
 {"name":"time","type":{"type":"long","logicalType":"timestamp-millis"}},
 {"name":"amount","type":["null",{"type":"bytes","logicalType":"decimal","precision":20,"scale":4}]},
 {"name":"actor","type":["null",{"type":"record","name":"actor","fields":[{"name":"name","type":"string"},{"name":"mfa","type":"boolean"}]}]},
 {"name":"tags","type":{"type":"array","items":"string"}},
 {"name":"unmapped","type":{"type":"map","values":"string"}}
]}`

// TestS3MinIO_TypedParquet writes Avro-encoded records with a registered
// payload schema through the destination (with its middleware, which decodes
// the payload) to MinIO with format.parquet.typed and zstd, then reads the
// object back with arrow-go: typed columns, ZSTD chunks and every value.
func TestS3MinIO_TypedParquet(t *testing.T) {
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

	sch, err := sdkschema.Create(ctx, schema.TypeAvro, "typed-"+uuid.NewString(), []byte(minioTypedSchema))
	is.NoErr(err)
	serde, err := sch.Serde()
	is.NoErr(err)
	at := time.UnixMilli(1734134400123).UTC()
	values := []map[string]any{
		{"class_uid": 6003, "time": at, "amount": big.NewRat(123456789, 10000),
			"actor": map[string]any{"name": "alice", "mfa": true}, "tags": []any{"a", "b"}, "unmapped": map[string]any{"x.y": `{"z":1}`}},
		{"class_uid": 3002, "time": at.Add(time.Second), "amount": nil, "actor": nil, "tags": []any{}, "unmapped": map[string]any{}},
	}
	var batch []opencdc.Record
	for i, v := range values {
		b, err := serde.Marshal(v)
		is.NoErr(err)
		r := opencdc.Record{Operation: opencdc.OperationCreate, Position: opencdc.Position([]byte{byte('a' + i)}),
			Metadata: opencdc.Metadata{}, Payload: opencdc.Change{After: opencdc.RawData(b)}}
		r.Metadata.SetPayloadSchemaSubject(sch.Subject)
		r.Metadata.SetPayloadSchemaVersion(sch.Version)
		batch = append(batch, r)
	}

	prefix := "typed-" + uuid.NewString()
	cfg := map[string]string{
		config.ConfigKeyAWSAccessKeyID:     env[EnvAWSAccessKeyID],
		config.ConfigKeyAWSSecretAccessKey: env[EnvAWSSecretAccessKey],
		config.ConfigKeyAWSRegion:          env[EnvAWSRegion],
		config.ConfigKeyAWSBucket:          bucket,
		config.ConfigKeyAWSEndpoint:        endpoint,
		config.ConfigKeyAWSPathStyle:       "true",
		config.ConfigKeyPrefix:             prefix,
		destination.ConfigKeyFormat:        "parquet",
		"compression":                      "zstd",
		"format.parquet.typed":             "true",
		"sdk.schema.extract.key.enabled":   "false",
	}
	underTest := destination.NewDestination()
	is.NoErr(sdk.Util.ParseConfig(ctx, cfg, underTest.Config(), s3Conn.Connector.NewSpecification().DestinationParams))
	is.NoErr(underTest.Open(ctx))
	n, err := underTest.Write(ctx, batch)
	is.NoErr(err)
	is.Equal(n, len(batch))
	is.NoErr(underTest.Teardown(ctx))

	list, err := s3Client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix + "/")})
	is.NoErr(err)
	is.Equal(len(list.Contents), 1)
	obj, err := s3Client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: list.Contents[0].Key})
	is.NoErr(err)
	body, err := io.ReadAll(obj.Body)
	_ = obj.Body.Close()
	is.NoErr(err)

	pr, err := file.NewParquetReader(bytes.NewReader(body))
	is.NoErr(err)
	for c := 0; c < pr.MetaData().Schema.NumColumns(); c++ {
		cc, err := pr.MetaData().RowGroup(0).ColumnChunk(c)
		is.NoErr(err)
		is.Equal(cc.Compression().String(), "ZSTD")
	}
	tbl, err := pqarrow.ReadTable(ctx, bytes.NewReader(body), parquet.NewReaderProperties(memory.DefaultAllocator),
		pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	is.NoErr(err)
	defer tbl.Release()
	is.Equal(tbl.NumRows(), int64(2))
	pt := tbl.Schema().Field(tbl.Schema().FieldIndices("payload")[0]).Type.(*arrow.StructType)
	want := map[string]string{
		"class_uid": "int32", "time": "timestamp[ms, tz=UTC]", "amount": "decimal(20, 4)",
		"actor": "struct<name: utf8, mfa: bool>", "tags": "list<element: utf8>", "unmapped": "map<utf8, utf8, items_non_nullable>", // Avro items are not nullable
	}
	for name, typ := range want {
		f, ok := pt.FieldByName(name)
		is.True(ok)
		if f.Type.String() != typ {
			t.Errorf("payload.%s is %s, want %s", name, f.Type, typ)
		}
	}
	payload := tbl.Column(tbl.Schema().FieldIndices("payload")[0]).Data().Chunk(0).(*array.Struct)
	field := func(name string) arrow.Array {
		i, _ := pt.FieldIdx(name)
		return payload.Field(i)
	}
	is.Equal(field("class_uid").(*array.Int32).Value(0), int32(6003))
	is.Equal(field("time").(*array.Timestamp).Value(0), arrow.Timestamp(1734134400123))
	is.Equal(field("amount").(*array.Decimal128).Value(0).BigInt().String(), "123456789")
	is.True(field("amount").IsNull(1))
	is.True(field("actor").IsNull(1))
	is.Equal(field("actor").(*array.Struct).Field(0).(*array.String).Value(0), "alice")
}
