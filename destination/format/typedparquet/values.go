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

package typedparquet

import (
	"encoding/json"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/conduitio/conduit-commons/opencdc"
)

// normalize checks that v fits column n exactly and returns it in the shape
// appendValue writes. It never rounds, truncates or converts between kinds.
//
//nolint:gocyclo // one case per Avro or Arrow type
func normalize(n *node, v any, path string) (any, error) {
	v = unwrapUnion(n, v)
	if v == nil {
		// guard: typed-parquet-null tests=TestCheck_RefusesMismatch pkgs=./destination/format/typedparquet
		if n.nullable {
			return nil, nil
		}
		return nil, refuse(CodeValueMismatch, path, "null in a column that is not nullable")
	}
	switch n.kind {
	case kBool:
		b, ok := v.(bool)
		if !ok {
			return nil, mismatch(path, v, "boolean")
		}
		return b, nil
	case kInt32:
		i, ok := asInt(v)
		if !ok {
			return nil, mismatch(path, v, "int")
		}
		// guard: typed-parquet-int32-range tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
		if i < math.MinInt32 || i > math.MaxInt32 {
			return nil, refuse(CodeValueMismatch, path, "integer outside the int32 range")
		}
		return int32(i), nil
	case kInt64:
		i, ok := asInt(v)
		if !ok {
			return nil, mismatch(path, v, "long")
		}
		return i, nil
	case kFloat32:
		switch f := v.(type) {
		case float32:
			return f, nil
		case json.Number:
			x, ok := exactFloat64(f)
			// guard: typed-parquet-json-number-exact-float32 tests=TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
			if !ok || float64(float32(x)) != x {
				return nil, refuse(CodeValueMismatch, path, "the number is not exactly representable as float32")
			}
			return float32(x), nil
		case float64:
			// guard: typed-parquet-float32-exact tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
			if float64(float32(f)) != f && !math.IsNaN(f) {
				return nil, refuse(CodeValueMismatch, path, "float64 value not exactly representable as float32")
			}
			return float32(f), nil
		}
		return nil, mismatch(path, v, "float")
	case kFloat64:
		switch f := v.(type) {
		case float64:
			return f, nil
		case float32:
			return float64(f), nil
		case json.Number:
			x, ok := exactFloat64(f)
			// Invariant 6: a decimal literal that float64 cannot hold
			// exactly (9007199254740993, 0.1) would be rounded.
			// guard: typed-parquet-json-number-exact tests=TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
			if !ok {
				return nil, refuse(CodeValueMismatch, path, "the number is not exactly representable as float64")
			}
			return x, nil
		}
		if i, ok := asInt(v); ok {
			// guard: typed-parquet-float64-exact tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
			if i > 1<<53 || i < -(1<<53) {
				return nil, refuse(CodeValueMismatch, path, "integer not exactly representable as float64")
			}
			return float64(i), nil
		}
		return nil, mismatch(path, v, "double")
	case kString:
		s, ok := v.(string)
		if !ok {
			return nil, mismatch(path, v, "string")
		}
		return s, nil
	case kEnum:
		s, ok := v.(string)
		if !ok {
			return nil, mismatch(path, v, "enum")
		}
		// guard: typed-parquet-enum-symbol tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
		if !n.symbols[s] {
			return nil, refuse(CodeValueMismatch, path, "not a symbol of the enum")
		}
		return s, nil
	case kBinary:
		b, ok := v.([]byte)
		if !ok {
			return nil, mismatch(path, v, "bytes")
		}
		return b, nil
	case kFixed:
		b, ok := fixedBytes(v)
		if !ok {
			return nil, mismatch(path, v, "fixed")
		}
		// guard: typed-parquet-fixed-size tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
		if len(b) != n.size {
			return nil, refuse(CodeValueMismatch, path, "%d bytes in a fixed(%d) column", len(b), n.size)
		}
		return b, nil
	case kDecimal:
		return normalizeDecimal(n, v, path)
	case kDate:
		t, ok := v.(time.Time)
		if !ok {
			return nil, mismatch(path, v, "date")
		}
		u := t.UTC()
		// guard: typed-parquet-date-whole-day tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
		if u.Hour() != 0 || u.Minute() != 0 || u.Second() != 0 || u.Nanosecond() != 0 {
			return nil, refuse(CodeValueMismatch, path, "a date with a time of day")
		}
		days := u.Unix() / 86400
		if days < math.MinInt32 || days > math.MaxInt32 {
			return nil, refuse(CodeValueMismatch, path, "date outside the date32 range")
		}
		return int32(days), nil
	case kTimeMillis, kTimeMicros:
		d, ok := v.(time.Duration)
		if !ok {
			return nil, mismatch(path, v, "time")
		}
		// guard: typed-parquet-time-of-day tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
		if d < 0 || d >= 24*time.Hour {
			return nil, refuse(CodeValueMismatch, path, "time of day outside [0, 24h)")
		}
		if n.kind == kTimeMillis {
			// guard: typed-parquet-time-millis tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
			if d%time.Millisecond != 0 {
				return nil, refuse(CodeValueMismatch, path, "time finer than the column's milliseconds")
			}
			return int32(d / time.Millisecond), nil
		}
		// guard: typed-parquet-time-micros tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
		if d%time.Microsecond != 0 {
			return nil, refuse(CodeValueMismatch, path, "time finer than the column's microseconds")
		}
		return int64(d / time.Microsecond), nil
	case kTimestamp:
		t, ok := v.(time.Time)
		if !ok {
			return nil, mismatch(path, v, "timestamp")
		}
		return timestampValue(n.unit, t, path)
	case kStruct:
		return normalizeStruct(n, v, path)
	case kList:
		rv := reflect.ValueOf(v)
		if rv.Kind() != reflect.Slice || rv.Type().Elem().Kind() == reflect.Uint8 {
			return nil, mismatch(path, v, "array")
		}
		out := make([]any, rv.Len())
		for i := range out {
			x, err := normalize(n.elem, rv.Index(i).Interface(), path+"["+strconv.Itoa(i)+"]")
			if err != nil {
				return nil, err
			}
			out[i] = x
		}
		return out, nil
	case kMap:
		rv := reflect.ValueOf(v)
		if rv.Kind() != reflect.Map || rv.Type().Key().Kind() != reflect.String {
			return nil, mismatch(path, v, "map")
		}
		out := make(map[string]any, rv.Len())
		it := rv.MapRange()
		for it.Next() {
			k := it.Key().String()
			x, err := normalize(n.elem, it.Value().Interface(), path+"{}")
			if err != nil {
				return nil, err
			}
			out[k] = x
		}
		return out, nil
	}
	return nil, refuse(CodeValueMismatch, path, "unknown column kind")
}

// unwrapUnion removes the Avro JSON union wrapper {"TypeName": value} that the
// Avro codec leaves on a named type (record, enum, fixed) inside a nullable
// union in an array; conduit-commons v0.14.0 unwraps it elsewhere
// (ConduitIO/conduit-commons#377). For a record whose own field has the
// type's name, the map is the record itself. Remove once #377 is fixed.
func unwrapUnion(n *node, v any) any {
	if !n.nullable || n.names == nil {
		return v
	}
	m, ok := v.(map[string]any)
	if !ok || len(m) != 1 {
		return v
	}
	for k, inner := range m {
		if n.names[k] && (n.kind != kStruct || n.byName[k] == nil) {
			return inner
		}
	}
	return v
}

func normalizeStruct(n *node, v any, path string) (any, error) {
	var m map[string]any
	switch x := v.(type) {
	case map[string]any:
		m = x
	case opencdc.StructuredData:
		m = x
	default:
		return nil, mismatch(path, v, "record")
	}
	for k := range m {
		// guard: typed-parquet-extra-field tests=TestCheck_RefusesMismatch pkgs=./destination/format/typedparquet
		if _, ok := n.byName[k]; !ok {
			// Invariant 6: a field the schema does not have would be dropped.
			return nil, refuse(CodeValueMismatch, joinPath(path, k), "the payload has a field the schema does not have")
		}
	}
	out := make(map[string]any, len(n.fields))
	for _, f := range n.fields {
		v, present := m[f.name]
		// guard: typed-parquet-missing-field tests=TestCheck_RefusesMismatch pkgs=./destination/format/typedparquet
		if !present && !f.node.nullable {
			return nil, refuse(CodeValueMismatch, joinPath(path, f.name), "a field that is not nullable is missing")
		}
		x, err := normalize(f.node, v, joinPath(path, f.name))
		if err != nil {
			return nil, err
		}
		out[f.name] = x
	}
	return out, nil
}

// timestampValue returns t in the column's unit, refusing a time finer than
// the unit or outside the range of an int64 count of it.
func timestampValue(u arrow.TimeUnit, t time.Time, path string) (any, error) {
	sec, nsec := t.Unix(), int64(t.Nanosecond())
	var per, div int64
	switch u {
	case arrow.Millisecond:
		per, div = 1_000, 1_000_000
	case arrow.Microsecond:
		per, div = 1_000_000, 1_000
	case arrow.Nanosecond:
		per, div = 1_000_000_000, 1
	default:
		return nil, refuse(CodeValueMismatch, path, "timestamp unit %s is not supported", u)
	}
	// guard: typed-parquet-timestamp-unit tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
	if nsec%div != 0 {
		return nil, refuse(CodeValueMismatch, path, "timestamp finer than the column's unit %s", u)
	}
	// One second of margin at each end keeps sec*per + nsec/div from
	// overflowing; nsec is in [0, 1e9).
	// guard: typed-parquet-timestamp-range tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
	if sec >= math.MaxInt64/per-1 || sec <= math.MinInt64/per+1 {
		return nil, refuse(CodeValueMismatch, path, "timestamp outside the range of the column's unit %s", u)
	}
	return arrow.Timestamp(sec*per + nsec/div), nil
}

// exactFloat64 returns the float64 of a JSON number literal when it holds
// the literal's value exactly. strconv.ParseFloat rounds to the nearest
// float64 without an error, so the result is compared with the literal as an
// exact rational.
func exactFloat64(n json.Number) (float64, bool) {
	r, ok := new(big.Rat).SetString(string(n))
	if !ok {
		return 0, false
	}
	x, err := strconv.ParseFloat(string(n), 64)
	if err != nil || math.IsInf(x, 0) || math.IsNaN(x) {
		return 0, false
	}
	if new(big.Rat).SetFloat64(x).Cmp(r) != 0 {
		return 0, false
	}
	return x, true
}

func mismatch(path string, v any, want string) *Error {
	return refuse(CodeValueMismatch, path, "a %s value in a %s column", reflect.TypeOf(v), want)
}

// asInt accepts any Go integer, and a json.Number that is an exact integer.
func asInt(v any) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		if x > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case json.Number:
		i, err := strconv.ParseInt(string(x), 10, 64)
		return i, err == nil
	}
	return 0, false
}

func fixedBytes(v any) ([]byte, bool) {
	if b, ok := v.([]byte); ok {
		return b, true
	}
	rv := reflect.ValueOf(v)
	if rv.Kind() == reflect.Array && rv.Type().Elem().Kind() == reflect.Uint8 {
		out := make([]byte, rv.Len())
		reflect.Copy(reflect.ValueOf(out), rv)
		return out, true
	}
	return nil, false
}

// normalizeDecimal returns the unscaled integer of v at the column's scale,
// refusing a value with more fraction digits than the scale or more digits
// than the precision.
func normalizeDecimal(n *node, v any, path string) (any, error) {
	var r *big.Rat
	switch x := v.(type) {
	case *big.Rat:
		r = x
	case big.Rat:
		r = &x
	case json.Number:
		var ok bool
		if r, ok = new(big.Rat).SetString(string(x)); !ok {
			return nil, refuse(CodeValueMismatch, path, "not a decimal number")
		}
	default:
		if i, ok := asInt(v); ok {
			r = new(big.Rat).SetInt64(i)
		} else {
			return nil, mismatch(path, v, "decimal")
		}
	}
	scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n.scale)), nil)))
	// guard: typed-parquet-decimal-scale tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
	if !scaled.IsInt() {
		return nil, refuse(CodeValueMismatch, path, "more fraction digits than the column's scale %d", n.scale)
	}
	unscaled := new(big.Int).Set(scaled.Num())
	limit := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n.precision)), nil)
	// guard: typed-parquet-decimal-precision tests=TestCheck_RefusesMismatch|TestCheck_RefusesMismatchAllKinds pkgs=./destination/format/typedparquet
	if new(big.Int).Abs(unscaled).Cmp(limit) >= 0 {
		return nil, refuse(CodeValueMismatch, path, "more digits than the column's precision %d", n.precision)
	}
	return unscaled, nil
}
