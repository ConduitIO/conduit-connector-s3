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

package securitylake

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

// jsonValue draws any JSON value: null, booleans, exact numbers (integers of
// any size, decimals with trailing zeros, exponents), strings with markup and
// non-ASCII text, arrays and objects, nested up to depth levels.
func jsonValue(depth int) *rapid.Generator[any] {
	return rapid.Custom(func(t *rapid.T) any {
		kinds := 5
		if depth > 0 {
			kinds = 7
		}
		switch rapid.IntRange(0, kinds-1).Draw(t, "kind") {
		case 0:
			return nil
		case 1:
			return rapid.Bool().Draw(t, "bool")
		case 2:
			return json.Number(rapid.SampledFrom([]string{"0", "-1", "12345678901234567890", "1.50", "-0.000",
				"1e300", "3.14159", strconv.FormatInt(rapid.Int64().Draw(t, "int"), 10)}).Draw(t, "number"))
		case 3, 4:
			return rapid.StringOf(rapid.SampledFrom([]rune("aé漢 <>&\"\\/\n\t 😀."))).Draw(t, "string")
		case 5:
			n := rapid.IntRange(0, 3).Draw(t, "len")
			out := make([]any, n)
			for i := range out {
				out[i] = jsonValue(depth-1).Draw(t, "item")
			}
			return out
		default:
			n := rapid.IntRange(0, 3).Draw(t, "len")
			out := map[string]any{}
			for i := 0; i < n; i++ {
				out[rapid.StringOf(rapid.SampledFrom([]rune("ab.é_ "))).Draw(t, "key")] = jsonValue(depth-1).Draw(t, "value")
			}
			return out
		}
	})
}

// unmappedEvent builds a raw OCSF event around an unmapped map, as a pack
// would hand it over.
func unmappedEvent(rt *rapid.T, unmapped map[string]any) opencdc.Record {
	ev := authEvent()
	ev["unmapped"] = unmapped
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(ev); err != nil {
		rt.Fatal(err)
	}
	r := rec(nil)
	r.Payload.After = rawData(body.Bytes())
	return r
}

func unmappedGen() *rapid.Generator[map[string]any] {
	return rapid.MapOfN(rapid.StringOf(rapid.SampledFrom([]rune("abc.xyz_é-"))), jsonValue(3), 0, 8)
}

// checkUnmapped compares a stored unmapped map with its source: every value is
// the canonical JSON of the source value and decodes back to it.
func checkUnmapped(rt *rapid.T, got map[string]string, unmapped map[string]any) {
	if len(got) != len(unmapped) {
		rt.Fatalf("%d unmapped fields stored, %d in the source", len(got), len(unmapped))
	}
	for k, v := range unmapped {
		want, err := marshal(v)
		if err != nil {
			rt.Fatal(err)
		}
		if got[k] != want {
			rt.Fatalf("unmapped[%q] = %s, want %s", k, got[k], want)
		}
		dec := json.NewDecoder(bytes.NewReader([]byte(got[k])))
		dec.UseNumber()
		var back any
		if err := dec.Decode(&back); err != nil {
			rt.Fatalf("unmapped[%q] does not decode: %v", k, err)
		}
		if !reflect.DeepEqual(normalizeEmpty(back), normalizeEmpty(v)) {
			rt.Fatalf("unmapped[%q] decodes to %#v, source %#v", k, back, v)
		}
	}
}

// Property (design 2b): decoding unmapped returns every source field the pack
// did not place, exactly: the stored string is the canonical JSON of the
// source value, and decodes back to it. This checks the row the layout hands
// to the Parquet writer; TestProperty_UnmappedParquetRoundTrip checks the
// object itself.
func TestProperty_UnmappedRoundTrip(t *testing.T) {
	l := testLayout(t)
	rapid.Check(t, func(rt *rapid.T) {
		unmapped := unmappedGen().Draw(rt, "unmapped")
		routed, err := l.Route(unmappedEvent(rt, unmapped))
		if err != nil {
			rt.Fatalf("route: %v", err)
		}
		got := map[string]string{}
		for k, v := range routed.Row["unmapped"].(map[string]any) {
			got[k] = v.(string)
		}
		checkUnmapped(rt, got, unmapped)
	})
}

// The same property through the Parquet object, read back with arrow-go.
// Encoding a typed OCSF object is the costly part (about 0.4 s, several times
// that under the race detector), so each check writes one object of up to 30
// events and only the first parquetChecks checks run it.
func TestProperty_UnmappedParquetRoundTrip(t *testing.T) {
	const parquetChecks = 12
	l := testLayout(t)
	var n atomic.Int32
	rapid.Check(t, func(rt *rapid.T) {
		if n.Add(1) > parquetChecks {
			return
		}
		maps := rapid.SliceOfN(unmappedGen(), 1, 30).Draw(rt, "events")
		rows := make([]map[string]any, len(maps))
		for i, m := range maps {
			routed, err := l.Route(unmappedEvent(rt, m))
			if err != nil {
				rt.Fatalf("route: %v", err)
			}
			rows[i] = routed.Row
		}
		objs, err := l.Encode(3002, rows, "zstd")
		if err != nil {
			rt.Fatalf("encode: %v", err)
		}
		tbl := readTable(t, objs[0])
		um := column(t, tbl, "unmapped").(*array.Map)
		for i, m := range maps {
			checkUnmapped(rt, mapRow(um, i), m)
		}
	})
}

// normalizeEmpty maps nil slices and maps to empty ones, which JSON does not
// tell apart.
func normalizeEmpty(v any) any {
	switch x := v.(type) {
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalizeEmpty(e)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = normalizeEmpty(e)
		}
		return out
	}
	return v
}

// Invariant 6: a structured value with invalid UTF-8 would be changed by the
// JSON encoding (to U+FFFD); it is refused instead.
func TestRoute_InvalidUTF8InUnmappedRefused(t *testing.T) {
	l := testLayout(t)
	ev := authEvent()
	ev["unmapped"] = map[string]any{"k": "bad \xff byte"}
	_, err := l.Route(rec(ev))
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeSchemaMismatch {
		t.Fatalf("err %v, want %s", err, CodeSchemaMismatch)
	}
}
