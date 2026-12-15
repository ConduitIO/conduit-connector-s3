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

// Package securitylake lays out OCSF events for Amazon Security Lake custom
// sources (the s3 destination's layout: security-lake; design: ConduitIO/conduit
// docs/design-documents/20261214-security-data-connectors.md, section 2b;
// premises verified on a real Security Lake in ConduitIO/conduit#3807).
//
// Records arrive as plain OCSF events (structured, or a JSON object as raw
// bytes) with no record schema. For each record the layout:
//
//   - takes metadata.version and class_uid, and refuses a version or class
//     with no built-in schema (CodeSchemaMissing), a version above 1.3
//     (CodeVersionUnsupported) and a class with no configured custom source
//     (CodeClassUnrouted). Security Lake itself accepts any class and version
//     under a source and merges them into its table (#3807, SL5 and SL6), so
//     these refusals are the only guard;
//   - takes the event time (`time`, epoch milliseconds) for the partition's
//     UTC eventDay, and refuses a record without one (CodeTimeMissing; never
//     ingest time);
//   - takes cloud.account.uid, refuses one that differs from the configured
//     account (CodeAccountMismatch), and partitions a record without one
//     under accountId=external;
//   - JSON-encodes the values the OCSF Avro schema (ocsf.AvroSchema) types as
//     strings: unmapped and other generic objects (each value of the map),
//     json_t values, and objects below ocsf.AvroObjectDepth; and checks the
//     result against the class's typed Parquet columns (CodeSchemaMismatch).
//     Nothing is coerced, except that an integral float64 within 2^53 (how
//     numbers of structured data cross the plugin boundary) becomes the
//     integer an int or long column holds.
//
// Objects go to ext/<source>/<sourceVersion>/region=<r>/accountId=<a>/eventDay=<YYYYMMDD>/,
// the location Security Lake gives a custom source and under which its
// provider role may write (#3807, SL1). Errors name the rule and the column
// path, never a value.
package securitylake
