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
	"bufio"
	"encoding/hex"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"pgregory.net/rapid"
)

func genNotification(t *rapid.T) NotificationV4 {
	at := func(label string) time.Time {
		return time.UnixMilli(rapid.Int64Range(1, maxUnixMilli).Draw(t, label)).UTC()
	}
	if rapid.Bool().Draw(t, "snapshot phase") {
		s := &SnapshotV2{Cut: at("cut"), LastKey: rapid.StringN(0, 64, MaxKeyBytes).Draw(t, "last key")}
		for i, n := 0, rapid.IntRange(0, 3).Draw(t, "tracked"); i < n; i++ {
			s.Tracked = append(s.Tracked, TrackedUpload{KeyHash: KeyHash(rapid.String().Draw(t, "upload")), Initiated: at("initiated")})
		}
		s.Tracked = dedupTracked(s.Tracked)
		return NotificationV4{Snapshot: s}
	}
	n := NotificationV4{W: at("W")}
	if rapid.Bool().Draw(t, "received") {
		n.LastReceive = at("last receive")
	}
	switch rapid.IntRange(0, 2).Draw(t, "origin") {
	case 0:
		n.Origin = OriginNone
	case 1:
		n.Origin = OriginReconcile
	default:
		n.Origin = OriginMessage
		n.Run = rapid.Uint64Min(1).Draw(t, "run")
		n.MessageID = rapid.StringN(1, 40, MaxMessageIDBytes).Draw(t, "message id")
		n.ObjectIndex = rapid.Uint64().Draw(t, "object index")
	}
	seen := map[Hash]bool{}
	for i, cnt := 0, rapid.IntRange(0, 20).Draw(t, "delivered"); i < cnt; i++ {
		h := DeliveredHash(rapid.String().Draw(t, "key"), rapid.String().Draw(t, "version"))
		if seen[h] {
			continue
		}
		seen[h] = true
		n.Delivered = append(n.Delivered, Delivered{Modified: at("modified"), Hash: h})
	}
	return n
}

// Property: every notification state round-trips exactly, and Parse
// dispatches it.
func TestNotification_PropertyRoundTrip(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := genNotification(t)
		p, err := n.ToRecordPosition()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if !IsNotification(p) || IsCursor(p) {
			t.Fatalf("not recognized as v4")
		}
		got, err := ParseNotification(p)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		if !reflect.DeepEqual(got, n) {
			t.Fatalf("round trip changed the state:\n got %+v\nwant %+v", got, n)
		}
		parsed, err := Parse(p)
		if err != nil || parsed.Notification == nil || parsed.V1 != nil || parsed.V2 != nil || parsed.Cursor != nil {
			t.Fatalf("Parse: %+v %v", parsed, err)
		}
	})
}

// Property: any one byte changed, or the position cut short, is rejected
// with the position code; never accepted, never a panic.
func TestNotification_PropertyCorruptionRejected(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p, err := genNotification(t).ToRecordPosition()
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
		if _, err := ParseNotification(bad); !errors.Is(err, ErrInvalid) {
			t.Fatalf("corrupt position accepted or without code: %v", err)
		}
		if _, err := Parse(bad); err != nil && !errors.Is(err, ErrInvalid) {
			t.Fatalf("Parse error without code: %v", err)
		}
	})
}

// Rollback: a connector without v4 reads a v4 position, and a v3 cursor
// that embeds one, with ParseV2 (inside ParseCursor too), and must refuse
// them with the position code. v0.9.x must fail without a panic.
func TestNotification_OlderParsersRefuse(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p, err := genNotification(t).ToRecordPosition()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		if _, err := ParseV2(p); !errors.Is(err, ErrInvalid) {
			t.Fatalf("a v2-only connector would accept v4: %v", err)
		}
		cur, err := ObjectCursor{Key: "k", Modified: time.UnixMilli(1).UTC(), Op: OpCreate, Reader: "jsonl+none", Object: p}.ToRecordPosition()
		if err != nil {
			t.Fatalf("a cursor must embed v4: %v", err)
		}
		c, err := ParseCursor(cur)
		if err != nil {
			t.Fatalf("parse cursor: %v", err)
		}
		if _, err := ParseV2(c.Object); !errors.Is(err, ErrInvalid) {
			t.Fatalf("a connector at b66c67c checks the cursor's object with ParseV2 and would accept v4: %v", err)
		}
		parsed, err := Parse(cur)
		if err != nil || parsed.Notification == nil || parsed.Cursor == nil {
			t.Fatalf("Parse of a cursor over v4: %+v %v", parsed, err)
		}
		func() {
			defer func() {
				if v := recover(); v != nil {
					t.Fatalf("v0.9.5 parser panicked: %v", v)
				}
			}()
			if _, err := parseV095(p); err == nil {
				t.Fatalf("v0.9.5 parser accepted v4")
			}
		}()
	})
}

func TestNotification_EncodeRejectsInvalid(t *testing.T) {
	t0 := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	h := DeliveredHash("k", "v")
	for name, n := range map[string]NotificationV4{
		"message origin without id":    {W: t0, Origin: OriginMessage, Run: 1},
		"message origin without run":   {W: t0, Origin: OriginMessage, MessageID: "m"},
		"reconcile origin with a run":  {W: t0, Origin: OriginReconcile, Run: 1},
		"reconcile origin with an id":  {W: t0, Origin: OriginReconcile, MessageID: "m"},
		"unknown origin":               {W: t0, Origin: 'x'},
		"long message id":              {W: t0, Origin: OriginMessage, Run: 1, MessageID: strings.Repeat("m", MaxMessageIDBytes+1)},
		"duplicate delivered":          {W: t0, Delivered: []Delivered{{Modified: t0, Hash: h}, {Modified: t0, Hash: h}}},
		"W out of range":               {W: time.UnixMilli(-1)},
		"snapshot with watching state": {Snapshot: &SnapshotV2{Cut: t0}, W: t0},
		"too many delivered":           {W: t0, Delivered: make([]Delivered, MaxDeliveredEntries+1)},
	} {
		if _, err := n.ToRecordPosition(); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: want ErrInvalid, got %v", name, err)
		}
	}
}

// The size of the delivered set at the default reconcile.maxTracked
// (16384), with entries spread over a day around W: what every position
// carries at the limit. Compare the CDC early set at its default and limit,
// also 16384 entries.
func TestNotification_SizeAtDefaultLimit(t *testing.T) {
	w := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	n := NotificationV4{W: w, LastReceive: w, Origin: OriginMessage, Run: 0x9e3779b97f4a7c15, MessageID: "0b5b9f9a-3c2e-4d1b-9f0e-2a7c1d9e8f10", ObjectIndex: 3}
	e := CDCV2{S: Tuple{Time: w, Inf: true}}
	for i := 0; i < 16384; i++ {
		m := w.Add(time.Duration(i-8192) * 5273 * time.Millisecond) // about +-12h around W
		n.Delivered = append(n.Delivered, Delivered{Modified: m, Hash: DeliveredHash("k", string(rune(i)))})
		e.Early = append(e.Early, EarlyEntry{Modified: w.Add(time.Duration(i+1) * 5273 * time.Millisecond), Hash: VersionHash("k", string(rune(i)), "e", w)})
	}
	pn, err := n.ToRecordPosition()
	if err != nil {
		t.Fatal(err)
	}
	pe, err := e.ToRecordPosition()
	if err != nil {
		t.Fatal(err)
	}
	perN := float64(len(pn)) / 16384
	perE := float64(len(pe)) / 16384
	t.Logf("delivered set: %d bytes at 16384 entries (%.1f bytes/entry); CDC early set: %d bytes (%.1f bytes/entry)", len(pn), perN, len(pe), perE)
	if perN > 21 {
		t.Fatalf("a delivered entry costs %.1f bytes, more than the documented about 20", perN)
	}
}

func TestNotification_Prune(t *testing.T) {
	w := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	n := NotificationV4{W: w, Delivered: []Delivered{
		{Modified: w.Add(-10 * time.Minute), Hash: DeliveredHash("old", "")},
		{Modified: w.Add(-5 * time.Minute), Hash: DeliveredHash("edge", "")},
		{Modified: w.Add(time.Minute), Hash: DeliveredHash("new", "")},
	}}
	got := n.Prune(5 * time.Minute)
	if len(got) != 2 || got[0].Hash != DeliveredHash("edge", "") {
		t.Fatalf("prune kept %v", got)
	}
}

// recorded reads the positions encoded at b66c67c, before v4 existed.
func recorded(t *testing.T) map[string]opencdc.Position {
	t.Helper()
	f, err := os.Open("testdata/positions-b66c67c.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out := map[string]opencdc.Position{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		name, h, _ := strings.Cut(line, " ")
		b, err := hex.DecodeString(h)
		if err != nil {
			t.Fatal(err)
		}
		out[name] = b
	}
	return out
}

// Upgrade: positions written before v4 still parse exactly as before, and
// notification mode starts from each as the design says.
func TestUpgrade_RecordedPositions(t *testing.T) {
	pos := recorded(t)
	t0 := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	for name, check := range map[string]func(Parsed) bool{
		"v1-snapshot": func(p Parsed) bool { return p.V1 != nil && p.V1.Type == TypeSnapshot },
		"v1-cdc":      func(p Parsed) bool { return p.V1 != nil && p.V1.Type == TypeCDC },
		"v2-snapshot": func(p Parsed) bool { return p.V2 != nil && p.V2.Snapshot != nil && p.V2.Snapshot.Cut.Equal(t0) },
		"v2-cdc":      func(p Parsed) bool { return p.V2 != nil && p.V2.CDC != nil && p.V2.CDC.S.Time.Equal(t0) },
		"v3-cursor":   func(p Parsed) bool { return p.Cursor != nil && p.V2 != nil && p.V2.CDC != nil && p.Cursor.Index == 3 },
	} {
		p, ok := pos[name]
		if !ok {
			t.Fatalf("no recorded %s", name)
		}
		parsed, err := Parse(p)
		if err != nil || !check(parsed) || parsed.Notification != nil {
			t.Errorf("%s: %+v %v", name, parsed, err)
		}
	}
}

func TestStartNotifications(t *testing.T) {
	pos := recorded(t)
	t0 := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	parse := func(name string) Parsed {
		p, err := Parse(pos[name])
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return p
	}
	t.Run("no position starts with a snapshot", func(t *testing.T) {
		n, err := StartNotifications(Parsed{})
		if err != nil || n.Snapshot == nil || !n.Snapshot.Cut.IsZero() {
			t.Fatalf("%+v %v", n, err)
		}
	})
	t.Run("a v0.9.x snapshot starts over with a snapshot", func(t *testing.T) {
		n, err := StartNotifications(parse("v1-snapshot"))
		if err != nil || n.Snapshot == nil {
			t.Fatalf("%+v %v", n, err)
		}
	})
	t.Run("a v0.9.x change capture position is refused", func(t *testing.T) {
		_, err := StartNotifications(parse("v1-cdc"))
		if !errors.Is(err, ErrModeSwitchUnsupported) {
			t.Fatalf("%v", err)
		}
	})
	t.Run("a listing snapshot in progress is refused", func(t *testing.T) {
		_, err := StartNotifications(parse("v2-snapshot"))
		if !errors.Is(err, ErrModeSwitchMidSnapshot) {
			t.Fatalf("%v", err)
		}
	})
	t.Run("listing change capture: W at S, held below a tracked upload", func(t *testing.T) {
		// The recorded CDC position has S at t0 and an upload initiated an
		// hour before: its completed object is stamped t0 - 1h, below S and
		// not delivered, so W must not pass it.
		n, err := StartNotifications(parse("v2-cdc"))
		if err != nil || n.Snapshot != nil {
			t.Fatalf("%+v %v", n, err)
		}
		if want := t0.Add(-time.Hour); !n.W.Equal(want) {
			t.Fatalf("W = %v, want %v", n.W, want)
		}
	})
	t.Run("the object position of a cursor", func(t *testing.T) {
		n, err := StartNotifications(parse("v3-cursor"))
		if err != nil || !n.W.Equal(t0.Add(-time.Hour)) {
			t.Fatalf("%+v %v", n, err)
		}
	})
	t.Run("a v4 position continues as is", func(t *testing.T) {
		want := NotificationV4{W: t0, Origin: OriginReconcile}
		p, err := want.ToRecordPosition()
		if err != nil {
			t.Fatal(err)
		}
		got, err := StartNotifications(Parsed{Notification: &want})
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%+v %v", got, err)
		}
		if _, err := Parse(p); err != nil {
			t.Fatal(err)
		}
	})
}

func FuzzParseNotification(f *testing.F) {
	t0 := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	for _, n := range []NotificationV4{
		{Snapshot: &SnapshotV2{Cut: t0, LastKey: "k", Tracked: []TrackedUpload{{KeyHash: KeyHash("u"), Initiated: t0}}}},
		{W: t0, LastReceive: t0, Origin: OriginMessage, Run: 7, MessageID: "m", ObjectIndex: 2, Delivered: []Delivered{{Modified: t0.Add(-time.Minute), Hash: DeliveredHash("a", "v")}}},
		{W: t0, Origin: OriginReconcile},
	} {
		p, err := n.ToRecordPosition()
		if err != nil {
			f.Fatal(err)
		}
		f.Add([]byte(p))
	}
	f.Add([]byte{0x00, 0x04, 'n'})
	f.Fuzz(func(t *testing.T, b []byte) {
		n, err := ParseNotification(b)
		if err != nil {
			if !errors.Is(err, ErrInvalid) {
				t.Fatalf("error without code: %v", err)
			}
			return
		}
		p, err := n.ToRecordPosition()
		if err != nil {
			t.Fatalf("a parsed state does not re-encode: %v", err)
		}
		again, err := ParseNotification(p)
		if err != nil || !reflect.DeepEqual(again, n) {
			t.Fatalf("round trip changed the state: %v", err)
		}
	})
}
