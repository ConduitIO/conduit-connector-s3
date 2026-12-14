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

package position

import (
	"bytes"
	"errors"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

// genV2 draws a valid v2 position: a snapshot or a change capture state.
func genV2(t *rapid.T) opencdc.Position {
	key := rapid.StringN(0, 64, MaxKeyBytes)
	at := func(label string) time.Time {
		return time.UnixMilli(rapid.Int64Range(0, maxUnixMilli/2).Draw(t, label)).UTC()
	}
	var tracked []TrackedUpload
	for i, n := 0, rapid.IntRange(0, 3).Draw(t, "tracked"); i < n; i++ {
		tracked = append(tracked, TrackedUpload{KeyHash: KeyHash(key.Draw(t, "tracked key")), Initiated: at("initiated")})
	}
	if rapid.Bool().Draw(t, "snapshot") {
		p, err := SnapshotV2{Cut: at("cut"), LastKey: key.Draw(t, "last key"), Tracked: dedupTracked(tracked)}.ToRecordPosition()
		if err != nil {
			t.Fatalf("encode snapshot: %v", err)
		}
		return p
	}
	s := Tuple{Time: at("S")}
	if rapid.Bool().Draw(t, "inf") {
		s.Inf = true
	} else {
		s.Key, s.VersionID = key.Draw(t, "S key"), key.Draw(t, "S version")
	}
	c := CDCV2{S: s, Tracked: dedupTracked(tracked)}
	for i, n := 0, rapid.IntRange(0, 4).Draw(t, "early"); i < n; i++ {
		m := s.Time.Add(time.Duration(i+1) * time.Millisecond)
		c.Early = append(c.Early, EarlyEntry{Modified: m, Hash: VersionHash(key.Draw(t, "early key"), "v", "e", m)})
	}
	p, err := c.ToRecordPosition()
	if err != nil {
		t.Fatalf("encode cdc: %v", err)
	}
	return p
}

func dedupTracked(in []TrackedUpload) []TrackedUpload {
	seen := map[TrackedUpload]bool{}
	var out []TrackedUpload
	for _, u := range in {
		if !seen[u] {
			seen[u] = true
			out = append(out, u)
		}
	}
	return out
}

func genCursor(t *rapid.T) ObjectCursor {
	str := rapid.StringN(0, 64, MaxKeyBytes)
	return ObjectCursor{
		Key:       str.Draw(t, "key"),
		VersionID: str.Draw(t, "version"),
		ETag:      str.Draw(t, "etag"),
		Modified:  time.UnixMilli(rapid.Int64Range(0, maxUnixMilli).Draw(t, "modified")).UTC(),
		Op:        rapid.SampledFrom([]byte{OpSnapshot, OpCreate, OpUpdate}).Draw(t, "op"),
		Reader:    rapid.StringN(0, 16, MaxReaderName).Draw(t, "reader"),
		Index:     rapid.Uint64().Draw(t, "index"),
		Object:    genV2(t),
	}
}

// Property: every cursor round-trips exactly, and Parse hands the inner
// iterator the object's own position.
func TestCursor_PropertyRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		c := genCursor(t)
		p, err := c.ToRecordPosition()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if !IsCursor(p) || !IsV2(p) {
			t.Fatalf("a cursor is not recognized")
		}
		got, err := ParseCursor(p)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if !reflect.DeepEqual(got, c) {
			t.Fatalf("round trip changed the cursor:\n got %+v\nwant %+v", got, c)
		}
		parsed, err := Parse(p)
		if err != nil || parsed.Cursor == nil || parsed.V2 == nil || parsed.V1 != nil {
			t.Fatalf("Parse: %+v %v", parsed, err)
		}
		inner, err := ParseV2(c.Object)
		if err != nil || !reflect.DeepEqual(*parsed.V2, inner) {
			t.Fatalf("Parse returned another object position: %v", err)
		}
	})
}

// Property: a cursor with any one byte changed, or cut short, is rejected
// with the position code, never accepted or panicking.
func TestCursor_PropertyCorruptionRejected(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p, err := genCursor(t).ToRecordPosition()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		bad := append(opencdc.Position(nil), p...)
		if rapid.Bool().Draw(t, "truncate") {
			bad = bad[:rapid.IntRange(0, len(bad)-1).Draw(t, "cut")]
		} else {
			i := rapid.IntRange(0, len(bad)-1).Draw(t, "at")
			bad[i] ^= byte(rapid.IntRange(1, 255).Draw(t, "xor"))
		}
		if _, err := ParseCursor(bad); !errors.Is(err, ErrInvalid) {
			t.Fatalf("corrupt cursor accepted or without code: %v", err)
		}
		if _, err := Parse(bad); err != nil && !errors.Is(err, ErrInvalid) {
			t.Fatalf("Parse error without code: %v", err)
		}
	})
}

// Old formats still parse after v3 exists, and are not cursors.
func TestCursor_OldPositionsStillParse(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	for i := 0; i < 1000; i++ {
		p := randomV2(r)
		got, err := Parse(p)
		if err != nil || got.V2 == nil || got.Cursor != nil {
			t.Fatalf("v2 position: %+v %v", got, err)
		}
	}
	for _, p := range []string{"some/key_s1792000000", "k_c1792000000"} {
		got, err := Parse(opencdc.Position(p))
		if err != nil || got.V1 == nil || got.Cursor != nil {
			t.Fatalf("v1 position %q: %+v %v", p, got, err)
		}
	}
}

// Rollback: a connector without v3 parses it with ParseV2 (fails with the
// code, so Open stops) and v0.9.x with its own parser (fails, no panic).
func TestCursor_OlderParsersRefuse(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p, err := genCursor(t).ToRecordPosition()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if _, err := ParseV2(p); !errors.Is(err, ErrInvalid) {
			t.Fatalf("a v2-only connector would accept a cursor: %v", err)
		}
		func() {
			defer func() {
				if v := recover(); v != nil {
					t.Fatalf("v0.9.5 parser panicked: %v", v)
				}
			}()
			if _, err := parseV095(p); err == nil {
				t.Fatalf("v0.9.5 parser accepted a cursor")
			}
		}()
	})
}

func TestCursor_EncodeRejectsInvalid(t *testing.T) {
	good, _ := SnapshotV2{Cut: t0, LastKey: "k"}.ToRecordPosition()
	long := string(bytes.Repeat([]byte("k"), MaxKeyBytes+1))
	for name, c := range map[string]ObjectCursor{
		"bad op":           {Op: 'x', Object: good},
		"long key":         {Op: OpCreate, Key: long, Object: good},
		"long reader":      {Op: OpCreate, Reader: string(bytes.Repeat([]byte("r"), MaxReaderName+1)), Object: good},
		"no object":        {Op: OpCreate},
		"v1 object":        {Op: OpCreate, Object: opencdc.Position("k_s1")},
		"cursor in cursor": {Op: OpCreate, Object: func() opencdc.Position { p, _ := ObjectCursor{Op: OpCreate, Object: good}.ToRecordPosition(); return p }()},
	} {
		if _, err := c.ToRecordPosition(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: want ErrInvalid, got %v", name, err)
		}
	}
}

func FuzzParseCursor(f *testing.F) {
	good, _ := SnapshotV2{Cut: t0, LastKey: "k"}.ToRecordPosition()
	p, _ := ObjectCursor{Key: "k", VersionID: "v", ETag: `"e"`, Modified: t0, Op: OpCreate, Reader: "jsonl+gzip", Index: 7, Object: good}.ToRecordPosition()
	f.Add([]byte(p))
	f.Add([]byte{0x00, 0x03, 'o'})
	f.Fuzz(func(t *testing.T, b []byte) {
		c, err := ParseCursor(b)
		if err != nil {
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("error without code: %v", err)
			}
			return
		}
		again, err := c.ToRecordPosition()
		if err != nil {
			t.Fatalf("a parsed cursor does not re-encode: %v", err)
		}
		c2, err := ParseCursor(again)
		if err != nil || !reflect.DeepEqual(c, c2) {
			t.Fatalf("round trip changed the cursor: %v", err)
		}
	})
}
