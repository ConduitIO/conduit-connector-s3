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

// Package reader splits the body of one S3 object into records.
//
// The source reads an object into memory and, when a reader format is
// configured (reader.format, reader.compression), hands the bytes to a
// Decoder that returns the records in the object's order:
//
//   - jsonl: one record per line holding a JSON value; whitespace-only lines
//     are not records.
//
//   - cloudtrail: one record per element of the top-level "Records" array of
//     a CloudTrail log file.
//
//   - object with gzip: the decompressed object as one record.
//
//   - parquet: one record per row, a JSON object in schema order, read with
//     apache/arrow-go through pqarrow (see parquetDecoder for the checks and
//     the README for the value mapping).
//
// gzip wraps jsonl, cloudtrail and object, not parquet.
//
// Invariants:
//
//   - A decoder returns either the next complete record or an *Error; it never
//     returns part of a record, and it never skips input it cannot decode
//     (invariant 6). Every *Error wraps one stable code
//     (s3.reader.<format>_failed) and names the record index and the byte
//     offset where decoding stopped.
//   - Decoding is deterministic: the same bytes give the same records in the
//     same order. The source relies on this to resume inside an object by
//     record index (invariant 2).
//   - A record is at most Config.MaxRecordBytes long, and a decoder buffers at
//     most about that much decompressed input beyond the record it returns, so
//     a small compressed object cannot make the source allocate without bound.
//
// Error reasons never quote record bytes: they reach logs, the pipeline status
// and the API.
package reader
