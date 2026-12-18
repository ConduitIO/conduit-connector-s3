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

package destination

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/destination/format"
	"github.com/conduitio/conduit-connector-s3/destination/partitioner"
	"github.com/conduitio/conduit-connector-s3/destination/securitylake"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

const (
	// ConfigKeyFormat is the config name for destination format.
	ConfigKeyFormat = "format"

	// ConfigKeyServerSideEncryption is the config name for the server-side
	// encryption mode sent with every PutObject.
	ConfigKeyServerSideEncryption = "aws.serverSideEncryption"

	// ConfigKeySSEKMSKeyID is the config name for the KMS key used with
	// aws:kms or aws:kms:dsse server-side encryption.
	ConfigKeySSEKMSKeyID = "aws.sseKmsKeyId"

	// ConfigKeyConditionalWrites is the config name of the conditional-write
	// switch (and of the Open probe that verifies the store enforces it).
	ConfigKeyConditionalWrites = "conditionalWrites"
)

// Server-side encryption modes accepted by aws.serverSideEncryption. The empty
// value sends no encryption header.
const (
	SSENone      = ""
	SSEAES256    = "AES256"
	SSEKMS       = "aws:kms"
	SSEKMSDSSE   = "aws:kms:dsse"
	sseModesHelp = `"" (bucket default), "AES256", "aws:kms" or "aws:kms:dsse"`
)

// Config represents S3 configuration with Destination specific configurations
type Config struct {
	sdk.DefaultDestinationMiddleware
	config.Config

	// The destination format: "json" (one OpenCDC-shaped JSON object per
	// line), "parquet", or "bytearray" (the payload bytes of every record
	// followed by format.bytearray.separator; Kafka Connect's ByteArrayFormat,
	// and with format.bytearray.extension set to .json the bytes Kafka
	// Connect's JsonFormat writes for JSON values). bytearray fails a record
	// without a payload (a delete or a Kafka tombstone) or with an empty one
	// (indistinguishable from a tombstone) with the error
	// s3.destination.null_value; json fails a record that is not valid UTF-8
	// with s3.destination.invalid_utf8.
	Format format.Format `validate:"required,inclusion=parquet|json|bytearray"`
	// Written after every record by format bytearray. The escapes \n, \r,
	// \t and \\ are resolved. The separator is not escaped inside payloads,
	// so a payload that contains it cannot be split back unambiguously
	// (as with Kafka Connect's ByteArrayFormat); pick a separator the data
	// cannot contain, or use json or parquet.
	BytearraySeparator string `json:"format.bytearray.separator" default:"\\n"`
	// File extension of objects written by format bytearray, with or without
	// the leading dot.
	BytearrayExtension string `json:"format.bytearray.extension" default:".bin"`
	// Compression of the objects: none or gzip for json and bytearray (gzip
	// appends .gz to the extension), none, gzip, snappy or zstd (the column
	// codec) for parquet. Empty means the format's default: none for json and
	// bytearray, gzip for parquet.
	Compression string `json:"compression"`
	// Write Parquet with a typed payload column instead of the payload as
	// one string. The column types come from the record's payload schema
	// (the opencdc.payload.schema.* metadata, resolved in Conduit's schema
	// registry): ints, floats, decimals, dates, times, timestamps, nested
	// records, lists, maps and nullability map to the matching Parquet
	// types. operation, position, key and metadata stay as in the default
	// layout. Records with different payload schemas go to different
	// objects. A record without a payload schema
	// (s3.destination.parquet_schema_missing), with a schema that has no
	// exact Parquet type (s3.destination.parquet_schema_unsupported), with a
	// value that does not fit its column exactly
	// (s3.destination.parquet_value_mismatch) or with a raw payload
	// (s3.destination.parquet_payload_not_structured) fails; nothing is
	// coerced. Only with format parquet.
	ParquetTyped bool `json:"format.parquet.typed" default:"false"`

	// UNSAFE: drops the before image of updates and deletes. Format json and
	// parquet store a record's before image (Payload.Before); format
	// bytearray and layout security-lake cannot, and refuse a record that
	// carries one with s3.destination.before_image_unrepresentable. Set this
	// to true to write such records without their before image; Open then
	// logs one error-level line.
	AllowBeforeImageLoss bool `json:"format.allowBeforeImageLoss" default:"false"`

	// Server-side encryption to request for every object written: AES256
	// (SSE-S3), aws:kms (SSE-KMS) or aws:kms:dsse (DSSE-KMS). Leave empty to
	// send no encryption header, so the bucket's default encryption applies
	// (on AWS every bucket encrypts with SSE-S3 by default; an S3-compatible
	// store may store the object unencrypted). An explicit value overrides the
	// bucket default: setting AES256 on a bucket whose default is SSE-KMS
	// stores objects with SSE-S3 instead.
	ServerSideEncryption string `json:"aws.serverSideEncryption"`
	// The KMS key ID, key ARN, alias name or alias ARN to encrypt objects
	// with. Only valid when aws.serverSideEncryption is aws:kms or
	// aws:kms:dsse; when empty with those modes, S3 uses the bucket's default
	// KMS key, or the AWS managed key aws/s3.
	SSEKMSKeyID string `json:"aws.sseKmsKeyId"`
	// Send If-None-Match: * with every PutObject, so that the store refuses
	// to replace an existing object (error s3.destination.key_exists) instead
	// of silently overwriting one whose records were already acknowledged.
	// Object keys are unique by construction; this makes any collision fail
	// loudly (a 412 can also be the AWS SDK retrying this writer's own
	// write after a lost response: then the redelivered records are a
	// duplicate, never a loss). Tested on MinIO; AWS S3 documents support. At
	// Open the destination probes the store: it writes an object under
	// <prefix>/.conduit-probe/ twice with the header and refuses to start
	// (s3.destination.conditional_writes_ignored) unless the second write is
	// refused with 412, so a store that silently ignores the header is
	// caught. The probe object is deleted again. Set to false for a store that
	// answers with s3.destination.conditional_writes_unsupported or that
	// ignores the header. That sends plain PutObjects and turns the probe off:
	// the store then silently overwrites an existing key. Keys stay unique by
	// construction, so a redelivered batch is a new object (a duplicate, never
	// a loss); only a key collision would overwrite an acknowledged object.
	// Open logs s3.destination.conditional_writes_off.
	ConditionalWrites bool `json:"conditionalWrites" default:"true"`
	// The directory layout under the prefix (<name> is the object name,
	// <UnixNano>-<writer id>-<counter>). "none" writes every batch to
	// <prefix>/<name>.<ext>, as earlier versions do. The others reproduce
	// the directories of the Kafka Connect S3 sink's partitioners, under
	// <prefix>/<collection>/ (the collection is the opencdc.collection
	// metadata, the topic for records from builtin:kafka): "default" adds
	// partition=<kafka.partition metadata>, "field" adds <field>=<value> per
	// field in partitioner.fields, "time" adds the record time formatted with
	// partitioner.pathFormat, "hourly" and "daily" are "time" with Kafka
	// Connect's hourly and daily patterns. A batch is split into one object per
	// directory. A record that lacks the value its partitioner needs is not
	// written: it fails with the error code s3.destination.partition_value.
	Partitioner string `json:"partitioner" default:"none" validate:"inclusion=none|default|field|time|hourly|daily"`
	// Comma-separated payload fields for partitioner "field", dots for nested
	// fields (Kafka Connect: partition.field.name). The payload must be
	// structured data or a raw JSON object.
	PartitionerFields []string `json:"partitioner.fields"`
	// The directory pattern for partitioner "time", in Kafka Connect's
	// path.format syntax: yyyy or YYYY, MM, dd, HH, mm, ss, and quoted literal
	// text, for example 'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH. Text fields
	// (MMM) are not supported.
	PartitionerPathFormat string `json:"partitioner.pathFormat"`
	// The width of a time partition for partitioner "time", at least 1s
	// (Kafka Connect: partition.duration.ms). The record time is floored to a
	// multiple of it in partitioner.timezone.
	PartitionerDuration time.Duration `json:"partitioner.duration"`
	// The IANA time zone the time partitioners floor and format in.
	PartitionerTimezone string `json:"partitioner.timezone" default:"UTC"`
	// Where the time partitioners take the time from: "record" (the
	// opencdc.createdAt metadata, the Kafka record timestamp for
	// builtin:kafka), "recordField" (the payload field in
	// partitioner.timestampField: epoch milliseconds, an RFC 3339 string or a
	// time) or "wallclock" (the time of the write; a redelivered record can
	// land in a later directory).
	PartitionerTimestampExtractor string `json:"partitioner.timestampExtractor" default:"record" validate:"inclusion=record|recordField|wallclock"`
	// The payload field for timestampExtractor "recordField", dots for nested
	// fields (Kafka Connect: timestamp.field).
	PartitionerTimestampField string `json:"partitioner.timestampField"`

	// The object layout: "default" (the format's objects under prefix, with
	// partitioner) or "security-lake" (OCSF 1.3.0 events as typed Parquet in
	// Amazon Security Lake custom sources: one class per object under
	// ext/<source>/<sourceVersion>/region=<r>/accountId=<a>/eventDay=<YYYYMMDD>/).
	// security-lake needs format parquet, no prefix and no partitioner; it
	// writes no Open probe, and cuts objects at 64 MiB. Set sdk.batch.size
	// 100000 and sdk.batch.delay 5m with it (Open warns below them). A record
	// it cannot place fails with a securitylake.* code (see the README).
	Layout string `json:"layout" default:"default" validate:"inclusion=default|security-lake"`
	// Custom sources for layout security-lake: comma-separated
	// <class_uid>:<sourceName>:<sourceVersion> entries, one per OCSF class,
	// as Security Lake created them (for example
	// 3002:okta-auth:1.0). A record of another class fails with
	// securitylake.class_unrouted.
	SecurityLakeSources string `json:"securityLake.sources"`
	// The accountId partition for layout security-lake (12 digits). A record
	// whose cloud.account.uid differs fails with securitylake.account_mismatch;
	// a record with no account goes to accountId=external.
	SecurityLakeAccountID string `json:"securityLake.accountId"`
	// The region partition for layout security-lake. Empty means aws.region.
	SecurityLakeRegion string `json:"securityLake.region"`
}

// Values of layout.
const (
	LayoutDefault      = "default"
	LayoutSecurityLake = "security-lake"
)

// Recommended sdk.batch.size and sdk.batch.delay for layout security-lake: a
// window of five minutes (Security Lake asks for objects every 5 minutes to 1
// day) and 100000 records, about 64 MiB of typed OCSF at the 680 bytes per
// event measured for conduit#3807, the object cut. Open warns below them.
const (
	CodeSecurityLakeBatchUnseen  = "securitylake.batch_unseen"
	CodeSecurityLakeSmallObjects = "securitylake.small_objects"

	securityLakeBatchSize  = 100000
	securityLakeBatchDelay = 5 * time.Minute
)

// SecurityLakeConfig returns the layout's configuration.
func (c *Config) SecurityLakeConfig() (securitylake.Config, error) {
	sources, err := securitylake.ParseSources(c.SecurityLakeSources)
	if err != nil {
		return securitylake.Config{}, fmt.Errorf("securityLake.sources: %w: %w", err, config.ErrInvalidParameterValue)
	}
	region := c.SecurityLakeRegion
	if region == "" {
		region = c.AWSRegion
	}
	cfg := securitylake.Config{Sources: sources, AccountID: c.SecurityLakeAccountID, Region: region}
	if err := cfg.Validate(); err != nil {
		return cfg, fmt.Errorf("layout security-lake: %w: %w", err, config.ErrInvalidParameterValue)
	}
	return cfg, nil
}

// validateSecurityLake checks the settings layout security-lake needs or
// cannot use.
func (c *Config) validateSecurityLake() error {
	if c.Layout != LayoutSecurityLake {
		return nil
	}
	switch {
	case c.Format != format.Parquet:
		return fmt.Errorf("layout security-lake writes Parquet; set format parquet: %w", config.ErrInvalidParameterValue)
	case c.ParquetTyped:
		return fmt.Errorf("layout security-lake types the columns from the OCSF schema; remove %s: %w", format.ConfigKeyParquetTyped, config.ErrInvalidParameterValue)
	case c.Prefix != "":
		return fmt.Errorf("layout security-lake writes under ext/<source>/<sourceVersion>/; remove prefix: %w", config.ErrInvalidParameterValue)
	case c.Partitioner != "none" && c.Partitioner != "":
		return fmt.Errorf("layout security-lake partitions by region, account and event day itself; set partitioner none: %w", config.ErrInvalidParameterValue)
	}
	switch format.Compression(c.Compression) {
	case format.CompressionDefault, format.CompressionZstd, format.CompressionSnappy:
	default:
		return fmt.Errorf("layout security-lake writes zstd (the default) or snappy Parquet, not %q: %w", c.Compression, config.ErrInvalidParameterValue)
	}
	_, err := c.SecurityLakeConfig()
	return err
}

// PartitionerConfig returns the partitioner settings.
func (c *Config) PartitionerConfig() partitioner.Config {
	return partitioner.Config{
		Kind:               c.Partitioner,
		Fields:             c.PartitionerFields,
		PathFormat:         c.PartitionerPathFormat,
		Duration:           c.PartitionerDuration,
		Timezone:           c.PartitionerTimezone,
		TimestampExtractor: c.PartitionerTimestampExtractor,
		TimestampField:     c.PartitionerTimestampField,
	}
}

// Encoder builds the encoder from the format settings. Errors name the config
// path and the fix.
func (c *Config) Encoder() (format.Encoder, error) {
	e, err := format.NewEncoder(c.Format, c.BytearraySeparator, c.BytearrayExtension, format.Compression(c.Compression))
	if err != nil {
		return e, err
	}
	if c.ParquetTyped && c.Format != format.Parquet {
		return format.Encoder{}, fmt.Errorf("%s: only valid with format parquet, not %s (remove it or use format parquet): %w",
			format.ConfigKeyParquetTyped, c.Format, config.ErrInvalidParameterValue)
	}
	e.ParquetTyped = c.ParquetTyped
	e.AllowBeforeImageLoss = c.AllowBeforeImageLoss
	return e, nil
}

// Validate implements sdk.Validatable: the SDK calls it automatically after
// configuration parsing. It runs the middleware validations and the ones the
// parameter specifications cannot express, such as the aws.endpoint URL shape and
// the both-or-neither rule for the static AWS credentials.
func (c *Config) Validate(ctx context.Context) error {
	if err := c.DefaultDestinationMiddleware.Validate(ctx); err != nil {
		return err
	}
	if err := config.ValidateEndpoint(c.AWSEndpoint); err != nil {
		return err
	}
	if _, err := partitioner.New(c.PartitionerConfig()); err != nil {
		return err
	}
	if _, err := c.Encoder(); err != nil {
		return err
	}
	if err := c.validateEncryption(); err != nil {
		return err
	}
	if err := c.validateSecurityLake(); err != nil {
		return err
	}
	return c.ValidateAuth(ctx)
}

// validateEncryption checks aws.serverSideEncryption and aws.sseKmsKeyId. A
// KMS key without a KMS mode is rejected rather than ignored: the user asked
// for a specific key, and silently writing objects without it would be the
// same kind of downgrade as #1047.
func (c *Config) validateEncryption() error {
	switch c.ServerSideEncryption {
	case SSENone, SSEAES256, SSEKMS, SSEKMSDSSE:
	default:
		return fmt.Errorf("%s: unsupported value %q, must be one of %s: %w",
			ConfigKeyServerSideEncryption, c.ServerSideEncryption, sseModesHelp, config.ErrInvalidParameterValue)
	}
	if strings.TrimSpace(c.SSEKMSKeyID) != c.SSEKMSKeyID {
		// A key id with surrounding whitespace is never valid, and trimming
		// silently would hide a copy-paste error in a security setting.
		return fmt.Errorf("%s: %q has leading or trailing whitespace; remove it: %w",
			ConfigKeySSEKMSKeyID, c.SSEKMSKeyID, config.ErrInvalidParameterValue)
	}
	if c.SSEKMSKeyID != "" && c.ServerSideEncryption != SSEKMS && c.ServerSideEncryption != SSEKMSDSSE {
		return fmt.Errorf("%s is set but %s is %q: a KMS key is only used with aws:kms or aws:kms:dsse (set %s to aws:kms, or remove %s): %w",
			ConfigKeySSEKMSKeyID, ConfigKeyServerSideEncryption, c.ServerSideEncryption,
			ConfigKeyServerSideEncryption, ConfigKeySSEKMSKeyID, config.ErrInvalidParameterValue)
	}
	return nil
}
