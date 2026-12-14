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

package source

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/source/reader"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

const (
	// MaxLookbackPeriod is the largest accepted lookbackPeriod.
	MaxLookbackPeriod = 24 * time.Hour
	// WarnLookbackPeriod is the lookbackPeriod above which Open warns.
	WarnLookbackPeriod = time.Hour

	// ConfigKeyPollingPeriod is the config name for the S3 CDC polling period
	ConfigKeyPollingPeriod = "pollingPeriod"
	// ConfigKeyLookbackPeriod is the config name for the CDC lookback window
	ConfigKeyLookbackPeriod = "lookbackPeriod"

	ConfigKeyMaxEarlyObjects        = "cdc.maxEarlyObjects"
	ConfigKeyMaxSettledBytesPerPoll = "cdc.maxSettledBytesPerPoll"
	ConfigKeyMultipartHold          = "cdc.multipartHold"
	ConfigKeyMaxTrackedUploads      = "cdc.maxTrackedUploads"
	ConfigKeyMaxPendingUploadAge    = "cdc.maxPendingUploadAge"
	ConfigKeyAllowMissedUploads     = "cdc.allowMissedUploads"
	ConfigKeyAllowUnversionedBucket = "cdc.allowUnversionedBucket"

	ConfigKeyReaderFormat         = "reader.format"
	ConfigKeyReaderCompression    = "reader.compression"
	ConfigKeyReaderMaxRecordBytes = "reader.maxRecordBytes"

	ConfigKeyReaderParquetMaxRowGroupBytes = "reader.parquet.maxRowGroupBytes"

	// MinExactLookback is the smallest lookbackPeriod exact resume is claimed
	// for. Values from 1s up to it are deprecated (accepted with a warning,
	// rejected two minor releases later); 0 is accepted and lossy.
	MinExactLookback = 30 * time.Second
	// maxEarlyBound is the largest cdc.maxEarlyObjects the position format
	// holds (position.MaxEarlyEntries). It is the SDK acceptance suite's
	// maximum batch (10000) rounded up to the next power of two, so a full
	// burst plus the objects already in flight fits without being deferred
	// for lookbackPeriod.
	maxEarlyBound = 16384
	// maxTrackedBound is the largest cdc.maxTrackedUploads the position
	// format holds (position.MaxTrackedUploads).
	maxTrackedBound = 10000
)

// Config represents source configuration with S3 configurations
type Config struct {
	sdk.DefaultSourceMiddleware
	config.Config

	// polling period for the CDC mode, formatted as a time.Duration string.
	PollingPeriod time.Duration `json:"pollingPeriod" default:"1s"`

	// The late-visibility tolerance of change capture. An object is
	// "settled" once it is older than this (by the store's clock); the
	// source assumes that no object becomes visible in listings later than
	// this after its LastModified (replication lag, a slow PUT and clock skew
	// between store nodes must stay below it; multipart uploads are tracked
	// separately). New objects are delivered at once while they fit
	// cdc.maxEarlyObjects, the rest when they settle, so this is also the
	// maximum extra latency on a busy bucket. Positions resume exactly
	// whatever the value. 30s or more is supported; 1s to 29s is deprecated
	// (a warning; rejected in a later release); 0 is accepted but lossy for
	// late-visible objects; above 24h is rejected.
	LookbackPeriod time.Duration `json:"lookbackPeriod" default:"5m"`

	// The largest number of new objects delivered before they settle (the
	// early set kept in every position, about 20 bytes per object). A bucket
	// written faster than cdc.maxEarlyObjects / lookbackPeriod gets the excess
	// up to lookbackPeriod later. Memory: positions take up to records in
	// flight x (80 + key length + 20 x this) bytes. 0 delivers everything only
	// once settled. At most 16384. The default delivers a burst of the SDK
	// acceptance suite's maximum batch (10000) at once instead of deferring
	// it for lookbackPeriod.
	MaxEarlyObjects int `json:"cdc.maxEarlyObjects" default:"16384"`
	// The memory budget, in bytes, for the settled objects one poll delivers
	// (a catch-up after downtime continues on the next poll).
	MaxSettledBytesPerPoll int `json:"cdc.maxSettledBytesPerPoll" default:"67108864"`
	// Track in-progress multipart uploads, so that an upload running longer
	// than lookbackPeriod is not missed (AWS stamps the completed object with
	// the time the upload started). Needs s3:ListBucketMultipartUploads.
	// UNSAFE when false, can lose data: such an upload is silently missed. Open
	// refuses false with the error code s3.source.multipart_hold_disabled
	// unless cdc.allowMissedUploads is true too.
	MultipartHold bool `json:"cdc.multipartHold" default:"true"`
	// The largest number of long-running multipart uploads tracked in a
	// position. When more run at once, the oldest untracked one delays
	// settling until a slot frees up. At most 10000.
	MaxTrackedUploads int `json:"cdc.maxTrackedUploads" default:"256"`
	// Multipart uploads initiated longer ago than this are not tracked (an
	// abandoned upload would otherwise occupy a slot forever). One that
	// cannot be tracked and reaches this age stops the source with the error
	// code s3.source.upload_past_max_age, because its object would be missed
	// if it completed; abort it, add an AbortIncompleteMultipartUpload
	// lifecycle rule with DaysAfterInitiation at most this, raise this, or
	// set cdc.allowMissedUploads. Must be at least lookbackPeriod.
	MaxPendingUploadAge time.Duration `json:"cdc.maxPendingUploadAge" default:"24h"`
	// UNSAFE, can lose data. A multipart upload older than
	// cdc.maxPendingUploadAge that the source cannot track is refused by
	// default: the source stops with the error code
	// s3.source.upload_past_max_age, because if the upload completes its
	// object is missed. true logs it (code s3.source.stale_upload_ignored) and
	// goes on; the object of such an upload is then silently not delivered.
	AllowMissedUploads bool `json:"cdc.allowMissedUploads" default:"false"`
	// UNSAFE, loses deletes and updates. Change capture on a bucket without
	// versioning reports a delete never and an overwrite as a create, so Open
	// refuses such a bucket (and a bucket whose versioning cannot be read) with
	// the error code s3.source.bucket_unversioned. Enable versioning on the
	// bucket (needs s3:GetBucketVersioning to verify), or set this to true to
	// accept that deletes are not captured and overwrites arrive as creates.
	AllowUnversionedBucket bool `json:"cdc.allowUnversionedBucket" default:"false"`

	// How an object is split into records. object (the default) emits the
	// whole object as one record, as before. jsonl emits one record per
	// line holding a JSON value. cloudtrail emits one record per element of
	// a CloudTrail log file's Records array. parquet emits one record per
	// row, as a JSON object (the value mapping is in the README). An object
	// that does not decode to its end stops the source with the error code
	// s3.reader.<format>_failed, naming the record index and the byte offset;
	// none of its records are emitted.
	ReaderFormat string `json:"reader.format" default:"object" validate:"inclusion=object|jsonl|cloudtrail|parquet"`
	// Decompression applied to an object before reader.format: none (the
	// default) or gzip. gzip works with object, jsonl and cloudtrail, not
	// with parquet (refused with s3.source.config_invalid). A corrupt or
	// truncated gzip stream stops the source with the error code
	// s3.reader.gzip_failed.
	ReaderCompression string `json:"reader.compression" default:"none" validate:"inclusion=none|gzip"`
	// The largest record a reader emits, in bytes (with reader.format object
	// and gzip, the largest decompressed object). A larger record stops the
	// source with s3.reader.<format>_failed. It also bounds the decompressed
	// input a reader buffers. 0 is the default.
	ReaderMaxRecordBytes int `json:"reader.maxRecordBytes" default:"67108864"`
	// The memory bound of the parquet reader, in bytes. A row group or
	// column chunk that declares more than this uncompressed, or a page
	// whose header declares more, fails the object with
	// s3.reader.parquet_failed before anything is allocated for it, and
	// decoding one row group may allocate at most twice this. The default,
	// 256 MiB, is the largest row group Amazon Security Lake accepts. 0 is
	// the default.
	ReaderParquetMaxRowGroupBytes int64 `json:"reader.parquet.maxRowGroupBytes" default:"268435456"`
}

// ErrConfigInvalid is the stable error code of a source configuration that
// passes the parameter specification but cannot be used.
var ErrConfigInvalid = errors.New("s3.source.config_invalid")

// ReaderConfig returns the reader settings. Unset values (a Config built in
// code rather than parsed with the specification's defaults) are the
// defaults.
func (c *Config) ReaderConfig() reader.Config {
	rc := reader.Config{Format: c.ReaderFormat, Compression: c.ReaderCompression, MaxRecordBytes: c.ReaderMaxRecordBytes, MaxRowGroupBytes: c.ReaderParquetMaxRowGroupBytes}
	if rc.Format == "" {
		rc.Format = reader.FormatObject
	}
	if rc.Compression == "" {
		rc.Compression = reader.CompressionNone
	}
	if rc.MaxRecordBytes == 0 {
		rc.MaxRecordBytes = reader.DefaultMaxRecordBytes
	}
	if rc.MaxRowGroupBytes == 0 {
		rc.MaxRowGroupBytes = reader.DefaultMaxRowGroupBytes
	}
	return rc
}

// Validate implements sdk.Validatable: the SDK calls it automatically after
// configuration parsing. It runs the middleware validations and the ones the
// parameter specifications cannot express, such as the aws.endpoint URL shape and
// the both-or-neither rule for the static AWS credentials.
func (c *Config) Validate(ctx context.Context) error {
	if err := c.DefaultSourceMiddleware.Validate(ctx); err != nil {
		return err
	}
	if c.LookbackPeriod < 0 {
		return fmt.Errorf("%s: must not be negative, got %v", ConfigKeyLookbackPeriod, c.LookbackPeriod)
	}
	if c.LookbackPeriod > MaxLookbackPeriod {
		return fmt.Errorf("%s: %v is above the maximum of %v; use a smaller value", ConfigKeyLookbackPeriod, c.LookbackPeriod, MaxLookbackPeriod)
	}
	if c.MaxEarlyObjects < 0 || c.MaxEarlyObjects > maxEarlyBound {
		return fmt.Errorf("%s: %d is outside 0 to %d", ConfigKeyMaxEarlyObjects, c.MaxEarlyObjects, maxEarlyBound)
	}
	if c.MaxTrackedUploads < 0 || c.MaxTrackedUploads > maxTrackedBound {
		return fmt.Errorf("%s: %d is outside 0 to %d", ConfigKeyMaxTrackedUploads, c.MaxTrackedUploads, maxTrackedBound)
	}
	if c.MaxSettledBytesPerPoll < 1 {
		return fmt.Errorf("%s: must be positive, got %d", ConfigKeyMaxSettledBytesPerPoll, c.MaxSettledBytesPerPoll)
	}
	if c.MaxPendingUploadAge < c.LookbackPeriod {
		return fmt.Errorf("%s: %v is below %s (%v); an upload younger than the lookback must always be tracked, so raise %s",
			ConfigKeyMaxPendingUploadAge, c.MaxPendingUploadAge, ConfigKeyLookbackPeriod, c.LookbackPeriod, ConfigKeyMaxPendingUploadAge)
	}
	if err := c.ReaderConfig().Validate(); err != nil {
		return fmt.Errorf("%w: %s, %s, %s, %s: %w", ErrConfigInvalid, ConfigKeyReaderFormat, ConfigKeyReaderCompression,
			ConfigKeyReaderMaxRecordBytes, ConfigKeyReaderParquetMaxRowGroupBytes, err)
	}
	if err := config.ValidateEndpoint(c.AWSEndpoint); err != nil {
		return err
	}
	return c.ValidateAuth(ctx)
}
