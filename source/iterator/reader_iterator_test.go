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

package iterator

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/source/position"
	"github.com/conduitio/conduit-connector-s3/source/reader"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"pgregory.net/rapid"
)

func jsonlCfg() reader.Config {
	return reader.Config{Format: reader.FormatJSONL, Compression: reader.CompressionNone, MaxRecordBytes: 1 << 20}
}

// putBody stores an object whose GetObject returns body (honouring If-Match
// like the store does).
func putBody(st *snapStore, key string, modified time.Time, etag, body string) {
	st.put(key, modified, etag)
	st.mu.Lock()
	defer st.mu.Unlock()
	st.getOverride[key] = func(o snapObject) *http.Response {
		resp := objectWith(key, o)
		resp.Body = io.NopCloser(strings.NewReader(body))
		resp.Header.Set("Content-Length", strconv.Itoa(len(body)))
		return resp
	}
}

func lines(key string, n int) string {
	var b strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "{\"k\":%q,\"i\":%d}\n", key, i)
	}
	return b.String()
}

func gzipped(s string) string {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write([]byte(s))
	_ = w.Close()
	return buf.String()
}

// openReader opens the reader iterator from rp as the source does.
func openReader(t *testing.T, st *snapStore, rc reader.Config, rp opencdc.Position) *ReaderIterator {
	t.Helper()
	cursor, inner, err := SplitPosition(rp)
	if err != nil {
		t.Fatalf("split position: %v", err)
	}
	cfg := CombinedConfig{Bucket: "b", PollingPeriod: time.Hour, Lookback: 5 * time.Minute, MultipartHold: true, MaxTrackedUploads: 8, MaxPendingUploadAge: 24 * time.Hour, MaxEarlyObjects: 16, MaxSettledBytesPerPoll: 1 << 20}
	c, err := NewCombinedIterator(context.Background(), cfg, st.client(), inner)
	if err != nil {
		t.Fatalf("combined iterator: %v", err)
	}
	r := NewReaderIterator(rc, "b", st.client(), c, cursor, nil)
	t.Cleanup(r.Stop)
	return r
}

// readAll reads until the snapshot ends (or n records, if n >= 0).
func readAll(t *testing.T, r *ReaderIterator, n int) ([]opencdc.Record, error) {
	t.Helper()
	ctx := context.Background()
	var out []opencdc.Record
	for n < 0 || len(out) < n {
		if !r.HasNext(ctx) {
			return out, nil
		}
		rec, err := r.Next(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		out = append(out, rec)
	}
	return out, nil
}

func payloads(recs []opencdc.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r.Key.Bytes()) + "=" + string(r.Payload.After.Bytes())
	}
	return out
}

func snapWith(objects map[string]string) *snapStore {
	st := newSnapStore(tNow)
	i := 0
	for k, body := range objects {
		i++
		putBody(st, k, tNow.Add(-time.Hour), fmt.Sprintf(`"etag-%d"`, i), body)
	}
	return st
}

func TestReader_SplitsObjects(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 3), "b": lines("b", 1), "c": lines("c", 2)})
	got, err := readAll(t, openReader(t, st, jsonlCfg(), nil), -1)
	is.NoErr(err)
	is.Equal(len(got), 6)
	is.Equal(string(got[0].Key.Bytes()), "a#0")
	is.Equal(string(got[0].Payload.After.Bytes()), `{"k":"a","i":0}`)
	is.Equal(got[0].Metadata[MetadataS3Key], "a")
	is.Equal(got[0].Metadata[MetadataReaderIndex], "0")
	is.Equal(got[0].Metadata[MetadataReaderRecords], "3")
	is.Equal(got[0].Metadata["s3.header.contentType"], "text/plain")
	is.Equal(got[0].Operation, opencdc.OperationSnapshot)

	// Every record but an object's last carries a cursor whose object
	// position is what the last record carries.
	for _, idx := range [][]int{{0, 1, 2}, {3}, {4, 5}} {
		last := got[idx[len(idx)-1]]
		is.True(!position.IsCursor(last.Position))
		for _, i := range idx[:len(idx)-1] {
			c, err := position.ParseCursor(got[i].Position)
			is.NoErr(err)
			is.Equal(c.Index, uint64(i-idx[0]))
			is.Equal([]byte(c.Object), []byte(last.Position))
			is.Equal(c.Reader, "jsonl+none")
			is.Equal(c.Op, position.OpSnapshot)
		}
	}
}

// Exact resume inside objects: resuming from any record's position delivers
// exactly the records after it (the snapshot is exact, so no duplicates).
func TestReader_PositionsResumeInsideObject(t *testing.T) {
	is := is.New(t)
	objects := map[string]string{"a": lines("a", 3), "b": lines("b", 1), "c": gzipped(lines("c", 4))}
	rc := jsonlCfg()
	rc.Compression = reader.CompressionGzip
	objects["a"], objects["b"] = gzipped(objects["a"]), gzipped(objects["b"])
	st := snapWith(objects)
	all, err := readAll(t, openReader(t, st, rc, nil), -1)
	is.NoErr(err)
	is.Equal(len(all), 8)
	for i := range all {
		rest, err := readAll(t, openReader(t, st, rc, all[i].Position), -1)
		is.NoErr(err)
		is.Equal(payloads(rest), payloads(all[i+1:]))
	}
}

// Property: a source killed at random points, with a random prefix of each
// run acked, ends up having delivered every record of every object exactly
// once, in order (the snapshot is exact; reader positions must keep it so).
func TestReader_PropertyResume(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		n := rapid.IntRange(1, 5).Draw(rt, "objects")
		gz := rapid.Bool().Draw(rt, "gzip")
		objects := map[string]string{}
		var want []string
		for i := 0; i < n; i++ {
			k := fmt.Sprintf("obj-%d", i)
			cnt := rapid.IntRange(0, 6).Draw(rt, "lines")
			body := lines(k, cnt)
			for j := 0; j < cnt; j++ {
				want = append(want, fmt.Sprintf("%s#%d={\"k\":%q,\"i\":%d}", k, j, k, j))
			}
			if gz {
				body = gzipped(body)
			}
			objects[k] = body
		}
		rc := jsonlCfg()
		if gz {
			rc.Compression = reader.CompressionGzip
		}
		st := snapWith(objects)
		var acked []opencdc.Record
		var pos opencdc.Position
		for round := 0; round < 20; round++ {
			r := openReader(t, st, rc, pos)
			run, err := readAll(t, r, rapid.IntRange(0, 4).Draw(rt, "run"))
			if err != nil {
				rt.Fatalf("read: %v", err)
			}
			j := rapid.IntRange(0, len(run)).Draw(rt, "acked")
			acked = append(acked, run[:j]...)
			if j > 0 {
				pos = run[j-1].Position
			}
			r.Stop()
		}
		rest, err := readAll(t, openReader(t, st, rc, pos), -1)
		if err != nil {
			rt.Fatalf("final read: %v", err)
		}
		acked = append(acked, rest...)
		got := payloads(acked)
		if strings.Join(got, "\n") != strings.Join(want, "\n") {
			rt.Fatalf("delivered\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})
}

// An object that does not decode to its end stops the source before any of
// its records is emitted, with the reader's code, record index and offset.
func TestReader_PartialFailureEmitsNothing(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 2), "b": "{\"ok\":1}\n{\"bad\":\n{\"ok\":3}\n", "c": lines("c", 1)})
	r := openReader(t, st, jsonlCfg(), nil)
	got, err := readAll(t, r, -1)
	is.Equal(payloads(got), []string{`a#0={"k":"a","i":0}`, `a#1={"k":"a","i":1}`})
	is.True(errors.Is(err, reader.ErrJSONLFailed))
	var re *reader.Error
	is.True(errors.As(err, &re))
	is.Equal(re.Index, 1)
	is.Equal(re.Offset, int64(9))
	is.True(!strings.Contains(err.Error(), `"b"`)) // the key is named by hash only
	_, err2 := r.Next(context.Background())        // sticky
	is.True(errors.Is(err2, reader.ErrJSONLFailed))
}

func cursorFor(t *testing.T, st *snapStore, rc reader.Config, key string, index int) opencdc.Position {
	t.Helper()
	all, err := readAll(t, openReader(t, st, rc, nil), -1)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		if r.Metadata[MetadataS3Key] == key && r.Metadata[MetadataReaderIndex] == strconv.Itoa(index) {
			return r.Position
		}
	}
	t.Fatalf("no record %d of %s", index, key)
	return nil
}

func TestReader_CursorOutOfRange(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 3)})
	c, err := position.ParseCursor(cursorFor(t, st, jsonlCfg(), "a", 0))
	is.NoErr(err)
	c.Index = 2 // the object's last record never carries a cursor
	p, err := c.ToRecordPosition()
	is.NoErr(err)
	_, err = readAll(t, openReader(t, st, jsonlCfg(), p), -1)
	is.True(errors.Is(err, ErrCursorOutOfRange))
}

func TestReader_ResumeObjectGoneStops(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 3), "b": lines("b", 1)})
	p := cursorFor(t, st, jsonlCfg(), "a", 1)
	t.Run("deleted", func(t *testing.T) {
		st.mu.Lock()
		o := st.objects["a"]
		delete(st.objects, "a")
		st.mu.Unlock()
		defer func() { st.mu.Lock(); st.objects["a"] = o; st.mu.Unlock() }()
		got, err := readAll(t, openReader(t, st, jsonlCfg(), p), -1)
		is.Equal(len(got), 0) // not b's records: a's rest is not skipped
		is.True(errors.Is(err, ErrObjectChanged))
	})
	t.Run("overwritten (unversioned)", func(t *testing.T) {
		st.mu.Lock()
		o := st.objects["a"]
		st.objects["a"] = snapObject{modified: o.modified.Add(time.Minute), etag: `"other"`}
		st.mu.Unlock()
		defer func() { st.mu.Lock(); st.objects["a"] = o; st.mu.Unlock() }()
		// the fake honours If-Match only without an override; check it here
		st.mu.Lock()
		f := st.getOverride["a"]
		st.getOverride["a"] = func(snapObject) *http.Response {
			return xmlResp(412, `<?xml version="1.0"?><Error><Code>PreconditionFailed</Code><Message>no</Message></Error>`)
		}
		st.mu.Unlock()
		defer func() { st.mu.Lock(); st.getOverride["a"] = f; st.mu.Unlock() }()
		got, err := readAll(t, openReader(t, st, jsonlCfg(), p), -1)
		is.Equal(len(got), 0)
		is.True(errors.Is(err, ErrObjectChanged))
	})
	t.Run("restored", func(t *testing.T) {
		got, err := readAll(t, openReader(t, st, jsonlCfg(), p), -1)
		is.NoErr(err)
		is.Equal(payloads(got), []string{`a#2={"k":"a","i":2}`, `b#0={"k":"b","i":0}`})
	})
}

func TestReader_ChangedReaderRedeliversWholeObject(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 3), "b": lines("b", 1)})
	p := cursorFor(t, st, jsonlCfg(), "a", 1)

	t.Run("to another splitting reader", func(t *testing.T) {
		c, _ := position.ParseCursor(p)
		c.Reader = "cloudtrail+none"
		p2, err := c.ToRecordPosition()
		is.NoErr(err)
		got, err := readAll(t, openReader(t, st, jsonlCfg(), p2), -1)
		is.NoErr(err)
		is.Equal(len(got), 4) // all of a again, then b
		is.Equal(got[0].Metadata[MetadataReaderIndex], "0")
	})
	t.Run("to the default", func(t *testing.T) {
		obj := reader.Config{Format: reader.FormatObject, Compression: reader.CompressionNone, MaxRecordBytes: 1 << 20}
		got, err := readAll(t, openReader(t, st, obj, p), -1)
		is.NoErr(err)
		is.Equal(len(got), 2)
		is.Equal(string(got[0].Key.Bytes()), "a")
		is.Equal(string(got[0].Payload.After.Bytes()), lines("a", 3))
		c, _ := position.ParseCursor(p)
		is.Equal([]byte(got[0].Position), []byte(c.Object))
	})
}

// The default reader leaves records exactly as the iterator made them.
func TestReader_PassThroughUnchanged(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 3), "b": lines("b", 1)})
	obj := reader.Config{Format: reader.FormatObject, Compression: reader.CompressionNone, MaxRecordBytes: 1 << 20}
	got, err := readAll(t, openReader(t, st, obj, nil), -1)
	is.NoErr(err)

	c, err := NewCombinedIterator(context.Background(), CombinedConfig{Bucket: "b", PollingPeriod: time.Hour, Lookback: 5 * time.Minute, MultipartHold: true, MaxTrackedUploads: 8, MaxPendingUploadAge: 24 * time.Hour, MaxEarlyObjects: 16, MaxSettledBytesPerPoll: 1 << 20}, st.client(), nil)
	is.NoErr(err)
	defer c.Stop()
	var want []opencdc.Record
	for c.HasNext(context.Background()) {
		r, err := c.Next(context.Background())
		if errors.Is(err, sdk.ErrBackoffRetry) {
			break
		}
		is.NoErr(err)
		want = append(want, r)
	}
	is.Equal(len(got), len(want))
	for i := range got {
		is.Equal([]byte(got[i].Position), []byte(want[i].Position))
		is.Equal(got[i].Key, want[i].Key)
		is.Equal(got[i].Payload, want[i].Payload)
		delete(got[i].Metadata, opencdc.MetadataReadAt)
		delete(want[i].Metadata, opencdc.MetadataReadAt)
		is.Equal(got[i].Metadata, want[i].Metadata)
	}
}

// The inner iterator alone never resumes from a cursor: it would skip the
// rest of the object.
func TestCombined_RefusesObjectCursor(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 3)})
	p := cursorFor(t, st, jsonlCfg(), "a", 0)
	_, err := NewCombinedIterator(context.Background(), CombinedConfig{Bucket: "b", PollingPeriod: time.Hour, Lookback: 5 * time.Minute, MultipartHold: true, MaxTrackedUploads: 8, MaxPendingUploadAge: 24 * time.Hour}, st.client(), p)
	is.True(errors.Is(err, position.ErrInvalid))
}

// Upgrade: positions written before readers existed resume with a reader
// turned on. A v2 position from the default reader continues after its
// object; a v1 snapshot position restarts the snapshot, as it always did.
func TestReader_UpgradeFromOldPositions(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 2), "b": lines("b", 2), "c": lines("c", 1)})
	obj := reader.Config{Format: reader.FormatObject, Compression: reader.CompressionNone, MaxRecordBytes: 1 << 20}
	before, err := readAll(t, openReader(t, st, obj, nil), -1)
	is.NoErr(err)
	is.Equal(len(before), 3)
	is.True(position.IsV2(before[0].Position) && !position.IsCursor(before[0].Position))

	got, err := readAll(t, openReader(t, st, jsonlCfg(), before[0].Position), -1)
	is.NoErr(err)
	is.Equal(payloads(got), []string{`b#0={"k":"b","i":0}`, `b#1={"k":"b","i":1}`, `c#0={"k":"c","i":0}`})

	got, err = readAll(t, openReader(t, st, jsonlCfg(), opencdc.Position("a_s1792000000")), -1)
	is.NoErr(err)
	is.Equal(len(got), 5)
}

func TestReader_EmptyObjectsAreSkipped(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": "", "b": "\n\n", "c": lines("c", 1), "d": ""})
	got, err := readAll(t, openReader(t, st, jsonlCfg(), nil), -1)
	is.NoErr(err)
	is.Equal(payloads(got), []string{`c#0={"k":"c","i":0}`})
}

// stepSource drives change capture one poll at a time, as an objectSource.
type stepSource struct {
	it  *CDCIterator
	buf []Object
	err error
}

func (s *stepSource) HasNext(ctx context.Context) bool {
	if len(s.buf) == 0 && s.err == nil {
		s.err = s.it.stepObjects(ctx, func(o Object) error { s.buf = append(s.buf, o); return nil })
	}
	return len(s.buf) > 0 || s.err != nil
}

func (s *stepSource) NextObject(context.Context) (Object, error) {
	if s.err != nil {
		return Object{}, s.err
	}
	if len(s.buf) == 0 {
		return Object{}, sdk.ErrBackoffRetry
	}
	o := s.buf[0]
	s.buf = s.buf[1:]
	return o, nil
}

func (s *stepSource) Stop() {}

// Change capture: split records carry create cursors, resume reads the exact
// version by id, and after the object the inner iterator does not deliver it
// again.
func TestReader_ChangeCaptureResume(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(tNow, true)
	cfg := CDCConfig{Bucket: "b", Now: m.clock, MaxEarlyObjects: 16, MaxSettledBytesPerPoll: 1 << 20, MaxTrackedUploads: 8, MaxPendingUploadAge: 24 * time.Hour, Lookback: lb, MultipartHold: true}
	open := func(rp opencdc.Position) *ReaderIterator {
		cursor, inner, err := SplitPosition(rp)
		is.NoErr(err)
		state := startState(m)
		if inner != nil {
			p, err := position.ParseV2(inner)
			is.NoErr(err)
			state = *p.CDC
		}
		return NewReaderIterator(jsonlCfg(), "b", m.client(), &stepSource{it: newCDCIterator(cfg, m.client(), state, nil)}, cursor, nil)
	}
	start := startState(m)
	startPos, err := start.ToRecordPosition()
	is.NoErr(err)
	m.mu.Lock()
	v := m.addVersion("x", m.now, m.now, false, "")
	v.body = lines("x", 3)
	m.mu.Unlock()
	m.advance(time.Second)

	r := open(startPos)
	got, err := readAll(t, r, -1)
	is.NoErr(err)
	is.Equal(len(got), 3)
	is.Equal(got[0].Operation, opencdc.OperationCreate)
	c, err := position.ParseCursor(got[0].Position)
	is.NoErr(err)
	is.Equal(c.Op, position.OpCreate)
	is.Equal(c.VersionID, v.id)

	// overwrite x: the cursor still reads the version it names
	m.mu.Lock()
	v2 := m.addVersion("x", m.now, m.now, false, "")
	v2.body = lines("y", 1)
	m.mu.Unlock()
	r2 := open(got[0].Position)
	rest, err := readAll(t, r2, 2)
	is.NoErr(err)
	is.Equal(payloads(rest), payloads(got[1:]))
	m.advance(time.Second)
	next, err := readAll(t, r2, -1)
	is.NoErr(err)
	is.Equal(len(next), 1) // the new version, not the old one again
	is.Equal(next[0].Operation, opencdc.OperationUpdate)
	is.Equal(string(next[0].Payload.After.Bytes()), `{"k":"y","i":0}`)
}

func TestReader_MetadataConflictStops(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 2)})
	st.mu.Lock()
	f := st.getOverride["a"]
	st.getOverride["a"] = func(o snapObject) *http.Response {
		resp := f(o)
		resp.Header.Set("X-Amz-Meta-S3.reader.index", "mine")
		return resp
	}
	st.mu.Unlock()
	got, err := readAll(t, openReader(t, st, jsonlCfg(), nil), -1)
	is.Equal(len(got), 0)
	is.True(errors.Is(err, ErrMetadataConflict))
}

// Listing mode never resumes from a notification-mode position, alone or as
// the object position of a reader cursor: its watermark is not a settled cut.
func TestCombined_RefusesNotificationPosition(t *testing.T) {
	is := is.New(t)
	st := snapWith(map[string]string{"a": lines("a", 1)})
	cfg := CombinedConfig{Bucket: "b", PollingPeriod: time.Hour, Lookback: 5 * time.Minute, MultipartHold: true, MaxTrackedUploads: 8, MaxPendingUploadAge: 24 * time.Hour}
	for _, n := range []position.NotificationV4{
		{W: tNow, Origin: position.OriginReconcile},
		{Snapshot: &position.SnapshotV2{Cut: tNow, LastKey: "a"}},
	} {
		p, err := n.ToRecordPosition()
		is.NoErr(err)
		_, err = NewCombinedIterator(context.Background(), cfg, st.client(), p)
		is.True(errors.Is(err, position.ErrModeSwitchUnsupported))

		cur, err := position.ObjectCursor{Key: "a", Modified: tNow, Op: position.OpCreate, Reader: "jsonl+none", Object: p}.ToRecordPosition()
		is.NoErr(err)
		_, inner, err := SplitPosition(cur)
		is.NoErr(err)
		_, err = NewCombinedIterator(context.Background(), cfg, st.client(), inner)
		is.True(errors.Is(err, position.ErrModeSwitchUnsupported))
	}
}
