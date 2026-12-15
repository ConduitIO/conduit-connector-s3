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

// Package typedparquet writes records as Parquet with typed columns taken
// from the record's payload schema, for the s3 destination's
// format.parquet.typed setting.
//
// An object has the columns of the default Parquet layout, operation,
// position, key and metadata, and a payload column whose type is the
// record's Avro payload schema mapped to Arrow and Parquet:
//
//	boolean               bool
//	int / long            int32 / int64
//	float / double        float32 / float64
//	string, enum, uuid    utf8
//	bytes / fixed(n)      binary / fixed_size_binary(n)
//	decimal(p, s)         decimal128(p, s), decimal256 above p 38
//	date                  date32
//	time-millis/-micros   time32[ms] / time64[us]
//	timestamp-*           timestamp[ms|us|ns, UTC]
//	local-timestamp-*     timestamp[ms|us|ns] without a time zone
//	record                struct
//	array / map           list / map<utf8, ...>
//	["null", T]           nullable T
//
// Invariant 6: nothing is coerced. A schema that cannot be mapped exactly (a
// union of two non-null types, a recursive record, the duration logical type)
// is refused with CodeSchemaUnsupported, and a value that does not fit its
// column exactly (wrong type, out of range, a decimal with more digits than
// the column, a timestamp finer than the column's unit, a field the schema
// does not have, a missing non-null field) with CodeValueMismatch. Errors name
// the column path and the rule, never the value.
package typedparquet
