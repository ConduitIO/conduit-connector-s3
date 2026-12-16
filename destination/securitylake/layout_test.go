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
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
)

const testAccount = "123456789012"

// t0 is 2026-12-15T12:00:00Z in epoch milliseconds.
const t0 = int64(1797336000000)

func testLayout(t *testing.T) *Layout {
	t.Helper()
	l, err := New(Config{Sources: map[int]Source{3002: {Name: "okta-auth", Version: "1.0"}, 6003: {Name: "api", Version: "2"}},
		AccountID: testAccount, Region: "us-west-1"})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

// authEvent is a minimal OCSF 1.3.0 Authentication (3002) event.
func authEvent() map[string]any {
	return map[string]any{
		"class_uid": 3002, "category_uid": 3, "activity_id": 1, "type_uid": 300201, "severity_id": 1, "status_id": 1,
		"time":     t0,
		"metadata": map[string]any{"version": "1.3.0", "product": map[string]any{"name": "p", "vendor_name": "v"}},
		"cloud":    map[string]any{"provider": "AWS", "region": "us-west-1", "account": map[string]any{"uid": testAccount}},
		"message":  "login",
		"unmapped": map[string]any{"vendor.a": map[string]any{"b": []any{1, "x", true}}, "vendor.n": 42},
	}
}

func rec(ev map[string]any) opencdc.Record {
	return opencdc.Record{Position: opencdc.Position("p"), Operation: opencdc.OperationCreate,
		Payload: opencdc.Change{After: opencdc.StructuredData(ev)}}
}

func rawData(b []byte) opencdc.RawData { return opencdc.RawData(b) }

func raw(t *testing.T, ev map[string]any) opencdc.Record {
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	return opencdc.Record{Position: opencdc.Position("p"), Operation: opencdc.OperationCreate, Payload: opencdc.Change{After: opencdc.RawData(b)}}
}

func TestParseSources(t *testing.T) {
	is := is.New(t)
	s, err := ParseSources(" 3002:okta-auth:1.0 , 6003:api:2")
	is.NoErr(err)
	is.Equal(s[3002], Source{Name: "okta-auth", Version: "1.0"})
	for _, bad := range []string{"", "3002:a", "x:a:1", "0:a:1", "3002:a b:1", "3002:a:1,3002:b:1", "3002:a:1,6003:a:1"} {
		if _, err := ParseSources(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestConfig_Validate(t *testing.T) {
	src := map[int]Source{3002: {Name: "a", Version: "1"}}
	for name, c := range map[string]Config{
		"short account":  {Sources: src, AccountID: "123", Region: "us-west-1"},
		"bad region":     {Sources: src, AccountID: testAccount, Region: "nowhere"},
		"unknown class":  {Sources: map[int]Source{9999: {Name: "a", Version: "1"}}, AccountID: testAccount, Region: "us-west-1"},
		"external is no": {Sources: src, AccountID: "external", Region: "us-west-1"},
	} {
		if err := c.Validate(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestRoute_Dir(t *testing.T) {
	is := is.New(t)
	l := testLayout(t)
	r, err := l.Route(rec(authEvent()))
	is.NoErr(err)
	is.Equal(r.Dir, "ext/okta-auth/1.0/region=us-west-1/accountId=123456789012/eventDay=20261215")
	is.Equal(r.Class, 3002)

	ev := authEvent()
	delete(ev, "cloud")
	r, err = l.Route(raw(t, ev))
	is.NoErr(err)
	is.Equal(r.Dir, "ext/okta-auth/1.0/region=us-west-1/accountId=external/eventDay=20261215")
	// the record's own UTC day, at the boundary
	ev = authEvent()
	ev["time"] = int64(1797292799999) // 2026-12-14T23:59:59.999Z
	r, err = l.Route(rec(ev))
	is.NoErr(err)
	is.True(strings.HasSuffix(r.Dir, "eventDay=20261214"))
}

// Every refusal has its code; Security Lake itself would accept the record
// (#3807, SL5 and SL6), so these are the only guard.
func TestRoute_Refusals(t *testing.T) {
	l := testLayout(t)
	set := func(f func(ev map[string]any)) opencdc.Record {
		ev := authEvent()
		f(ev)
		return rec(ev)
	}
	md := func(ev map[string]any) map[string]any { return ev["metadata"].(map[string]any) }
	for name, tc := range map[string]struct {
		r    opencdc.Record
		code string
	}{
		"no version":      {set(func(ev map[string]any) { delete(md(ev), "version") }), CodeSchemaMissing},
		"version 1.4.0":   {set(func(ev map[string]any) { md(ev)["version"] = "1.4.0" }), CodeVersionUnsupported},
		"version 1.10.0":  {set(func(ev map[string]any) { md(ev)["version"] = "1.10.0" }), CodeVersionUnsupported},
		"version 2.0.0":   {set(func(ev map[string]any) { md(ev)["version"] = "2.0.0" }), CodeVersionUnsupported},
		"version 1.1.0":   {set(func(ev map[string]any) { md(ev)["version"] = "1.1.0" }), CodeSchemaMissing},
		"no class":        {set(func(ev map[string]any) { delete(ev, "class_uid") }), CodeSchemaMissing},
		"unknown class":   {set(func(ev map[string]any) { ev["class_uid"] = 9999 }), CodeSchemaMissing},
		"unrouted class":  {set(func(ev map[string]any) { ev["class_uid"] = 3001 }), CodeClassUnrouted},
		"no time":         {set(func(ev map[string]any) { delete(ev, "time") }), CodeTimeMissing},
		"time as text":    {set(func(ev map[string]any) { ev["time"] = "2026-12-15T12:00:00Z" }), CodeTimeMissing},
		"time fractional": {set(func(ev map[string]any) { ev["time"] = 1.5 }), CodeTimeMissing},
		"other account": {set(func(ev map[string]any) {
			ev["cloud"].(map[string]any)["account"] = map[string]any{"uid": "999999999999"}
		}), CodeAccountMismatch},
		"account not text":  {set(func(ev map[string]any) { ev["cloud"].(map[string]any)["account"] = map[string]any{"uid": 123456789012} }), CodeAccountMismatch},
		"unknown attribute": {set(func(ev map[string]any) { ev["not_ocsf"] = "x" }), CodeSchemaMismatch},
		"wrong type":        {set(func(ev map[string]any) { ev["severity_id"] = "high" }), CodeSchemaMismatch},
		"int as fraction":   {set(func(ev map[string]any) { ev["severity_id"] = 1.5 }), CodeSchemaMismatch},
		"int beyond 2^53":   {set(func(ev map[string]any) { ev["duration"] = float64(1 << 60) }), CodeSchemaMismatch},
		"raw not JSON":      {opencdc.Record{Payload: opencdc.Change{After: opencdc.RawData("not json")}}, CodeSchemaMismatch},
		"raw not object":    {opencdc.Record{Payload: opencdc.Change{After: opencdc.RawData("[1]")}}, CodeSchemaMismatch},
		"no payload":        {opencdc.Record{Operation: opencdc.OperationDelete}, CodeSchemaMismatch},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := l.Route(tc.r)
			var e *Error
			if !errors.As(err, &e) || e.Code != tc.code {
				t.Fatalf("err %v, want code %s", err, tc.code)
			}
		})
	}
}

// Numbers of structured data cross the plugin boundary as float64; an exact
// integral float64 is the integer, anything else is refused (above).
func TestRoute_StructuredFloats(t *testing.T) {
	is := is.New(t)
	l := testLayout(t)
	ev := authEvent()
	for _, k := range []string{"class_uid", "category_uid", "activity_id", "type_uid", "severity_id", "status_id"} {
		v, _ := intOf(ev[k])
		ev[k] = float64(v)
	}
	ev["time"] = float64(t0)
	r, err := l.Route(rec(ev))
	is.NoErr(err)
	is.Equal(r.Row["class_uid"], int32(3002))
	is.Equal(r.Row["time"], t0)
}

// The record handed to Route is not changed (the SDK may still hold it).
func TestRoute_DoesNotModifyRecord(t *testing.T) {
	is := is.New(t)
	l := testLayout(t)
	ev := authEvent()
	before, _ := json.Marshal(ev)
	_, err := l.Route(rec(ev))
	is.NoErr(err)
	after, _ := json.Marshal(ev)
	is.Equal(string(before), string(after))
}

// encodeSplit cuts at the byte limit: a group larger than the limit is split
// until every object fits, and a row that alone exceeds it is refused with
// CodeRecordTooLarge and its index (offset included), never written larger.
func TestEncodeSplit(t *testing.T) {
	is := is.New(t)
	l := testLayout(t)
	cc, err := l.class(3002)
	is.NoErr(err)
	var rows []map[string]any
	for i := 0; i < 8; i++ {
		r, err := l.Route(rec(authEvent()))
		is.NoErr(err)
		rows = append(rows, r.Row)
	}
	one, err := encodeSplit(cc, rows[:1], "zstd", 1<<30, 0)
	is.NoErr(err)
	two, err := encodeSplit(cc, rows[:2], "zstd", 1<<30, 0)
	is.NoErr(err)
	// a limit of two rows: eight rows split into objects within it, and
	// every row is in exactly one of them
	limit := len(two[0])
	objs, err := encodeSplit(cc, rows, "zstd", limit, 0)
	is.NoErr(err)
	is.True(len(objs) >= 2)
	total := int64(0)
	for _, o := range objs {
		is.True(len(o) <= limit)
		total += readTable(t, o).NumRows()
	}
	is.Equal(total, int64(len(rows)))
	// a limit below one row: the row is refused, with its index
	_, err = encodeSplit(cc, rows, "zstd", len(one[0])-1, 5)
	var e *Error
	is.True(errors.As(err, &e))
	is.Equal(e.Code, CodeRecordTooLarge)
	is.Equal(e.Row, 5)
}

// An empty cloud.account.uid is no account: accountId=external (design 2b).
func TestRoute_EmptyAccountIsExternal(t *testing.T) {
	is := is.New(t)
	l := testLayout(t)
	ev := authEvent()
	ev["cloud"].(map[string]any)["account"] = map[string]any{"uid": ""}
	r, err := l.Route(rec(ev))
	is.NoErr(err)
	is.True(strings.Contains(r.Dir, "/accountId=external/"))
}
