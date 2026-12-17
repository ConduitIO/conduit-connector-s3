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
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
)

// TestEncode_BeforeImage is the typed half of the #1030 regression test: an
// update's old row is stored in a before column typed like the payload, a
// record without one has a null before, and an object in which no record
// has a before image has no before column at all (unchanged layout).
func TestEncode_BeforeImage(t *testing.T) {
	s := mustCompile(t)

	upd := sampleRecord(map[string]any{"name": "new"})
	upd.Operation = opencdc.OperationUpdate
	upd.Payload.Before = sampleRecord(map[string]any{"name": "old"}).Payload.After
	plain := sampleRecord(nil)

	b, err := s.Encode([]opencdc.Record{plain, upd}, CodecNone)
	if err != nil {
		t.Fatal(err)
	}
	sch, rows, _ := readBack(t, b)
	if _, ok := sch.FieldsByName(ColBefore); !ok {
		t.Fatalf("no %s column in an object with a before image:\n%s", ColBefore, sch)
	}
	if rows[0][ColBefore] != nil {
		t.Errorf("record without a before image: before = %v, want null", rows[0][ColBefore])
	}
	before, ok := rows[1][ColBefore].(map[string]any)
	if !ok || before["name"] != "old" {
		t.Fatalf("update: before = %#v, want the old row (name=old)", rows[1][ColBefore])
	}

	b, err = s.Encode([]opencdc.Record{plain}, CodecNone)
	if err != nil {
		t.Fatal(err)
	}
	if sch, _, _ := readBack(t, b); sch.HasField(ColBefore) {
		t.Fatalf("an object without before images has a %s column", ColBefore)
	}

	raw := upd
	raw.Payload.Before = opencdc.RawData(`{"name":"old"}`)
	wantCode(t, s.Check(raw), CodePayloadNotStructured, ColBefore)
}
