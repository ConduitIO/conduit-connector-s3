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

//go:build chaos

package chaos

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// TestSecurityLake_SIGKILL_MidWindow streams OCSF events from a file into the
// s3 destination with layout security-lake and a 3-second window
// (sdk.batch.delay), and kills Conduit inside a window: after an object
// appears, before the next window can flush. Records held in the window are
// in no object at the kill. The invariant 1 check (see check) shows none of
// them was acked: every record before the position a restart resumes from is
// in an object written before the kill. Invariant 3: after a final run every
// event is in the lake layout at least once.
func TestSecurityLake_SIGKILL_MidWindow(t *testing.T) {
	const (
		lines  = 16000
		window = 3 * time.Second
	)
	seed := int64(20261215)
	if s := os.Getenv(envSeed); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("bad %s: %v", envSeed, err)
		}
		seed = v
	}
	rng := rand.New(rand.NewSource(seed))
	t.Logf("kill schedule seed %d (%s to replay)", seed, envSeed)

	h := newHarness(t)
	h.prefix = "ext" // the layout writes under ext/<source>/<sourceVersion>/
	h.parse = parseLakeObject
	// The input grows while the test runs (the file source tails it), so
	// records reach the destination at a steady rate and fill several
	// windows. A destination rate limit would not do this: it paces a batch
	// inside one Write, whose records are then acked only at its end.
	input := filepath.Join(h.dir, "input.jsonl")
	if err := os.WriteFile(input, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	written := make(chan error, 1)
	go func() { written <- appendLakeInput(input, lines, 150, stop) }()
	t.Cleanup(func() { close(stop) })
	h.writePipeline(input, map[string]string{
		"prefix":                 "",
		"format":                 "parquet",
		"layout":                 "security-lake",
		"securityLake.sources":   "3002:chaos-auth:1.0",
		"securityLake.accountId": "123456789012",
		"sdk.batch.size":         "100000",
		"sdk.batch.delay":        window.String(),
	})

	midWindow := 0
	for i := 0; i < 6; i++ {
		p := h.start()
		if !h.waitObjects(p, 0, 60*time.Second) {
			t.Errorf("cycle %d: run wrote nothing within 60s (log %s)", i, p.log)
			h.kill(p)
			continue
		}
		// Let three more windows flush, so the position of the first ones is
		// persisted (Conduit flushes positions about once a second) and the
		// restart resumes past it: an early ack would then show. The next
		// window is filling; kill inside it, well before it can flush.
		stalled := false
		for w := 0; w < 3 && !stalled; w++ {
			stalled = !h.waitObjects(p, h.objectsOf(p), 30*time.Second)
		}
		if stalled {
			t.Errorf("cycle %d: run stopped writing (log %s)", i, p.log)
			h.kill(p)
			continue
		}
		have := h.objectsOf(p)
		time.Sleep(time.Duration(1200+rng.Intn(int(window/time.Millisecond)-2000)) * time.Millisecond)
		before := h.objectsOf(p)
		h.kill(p)
		if before == have {
			midWindow++
		}
		t.Logf("cycle %d: SIGKILL %v after start, inside a window: %v", i, time.Since(p.started).Round(time.Millisecond), before == have)
	}
	if midWindow == 0 {
		t.Errorf("no kill landed inside a window")
	}

	if err := <-written; err != nil {
		t.Fatalf("writing the input: %v", err)
	}
	final := h.start()
	deadline := time.Now().Add(4 * time.Minute)
	for coverage(h.scan(), lines) != lines && time.Now().Before(deadline) {
		select {
		case err := <-final.done:
			t.Fatalf("final run exited on its own: %v (log %s)", err, final.log)
		default:
		}
		time.Sleep(200 * time.Millisecond)
	}
	h.stopGracefully(final)
	h.check(lines)
	// The invariant 1 check bites only if a restart resumed past acked
	// records; a store that lost the positions would make it vacuous.
	if !h.resumedPastStart() {
		t.Errorf("no restart resumed past line 1: positions were not persisted, so the early-ack check checked nothing")
	}
	// Every object is under the layout's path.
	for key := range h.scan() {
		if !strings.HasPrefix(key, "ext/chaos-auth/1.0/region=us-east-1/accountId=123456789012/eventDay=") {
			t.Errorf("object %s is outside the custom source's partitions", key)
		}
	}
}

// lakeLine is OCSF 1.3.0 Authentication event i, with metadata.uid
// "line-<i>".
func lakeLine(i int) string {
	return fmt.Sprintf(`{"class_uid":3002,"category_uid":3,"activity_id":1,"type_uid":300201,"severity_id":1,"time":%d,`+
		`"metadata":{"version":"1.3.0","uid":"line-%06d","product":{"name":"chaos","vendor_name":"conduit"}},`+
		`"cloud":{"provider":"AWS","account":{"uid":"123456789012"}},"unmapped":{"i":%d}}`+"\n",
		int64(1797336000000)+int64(i), i, i)
}

// appendLakeInput appends n events to path at perSecond, in whole lines.
func appendLakeInput(path string, n, perSecond int, stop <-chan struct{}) error {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	per := perSecond / 10
	for i := 1; i <= n; {
		select {
		case <-stop:
			return nil
		case <-tick.C:
		}
		var b strings.Builder
		for k := 0; k < per && i <= n; k++ {
			b.WriteString(lakeLine(i))
			i++
		}
		if _, err := f.WriteString(b.String()); err != nil {
			return err
		}
	}
	return nil
}

// parseLakeObject reads the line numbers of a lake object from its
// metadata.uid column.
func parseLakeObject(t *testing.T, key string, body []byte) []int {
	tbl, err := pqarrow.ReadTable(context.Background(), bytes.NewReader(body), parquet.NewReaderProperties(memory.DefaultAllocator),
		pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatalf("object %s: not Parquet: %v", key, err)
	}
	defer tbl.Release()
	idx := tbl.Schema().FieldIndices("metadata")
	if len(idx) != 1 {
		t.Fatalf("object %s: no metadata column", key)
	}
	var out []int
	for _, ch := range tbl.Column(idx[0]).Data().Chunks() {
		md := ch.(*array.Struct)
		ui, ok := md.DataType().(*arrow.StructType).FieldIdx("uid")
		if !ok {
			t.Fatalf("object %s: no metadata.uid", key)
		}
		uids := md.Field(ui).(*array.String)
		for r := 0; r < uids.Len(); r++ {
			n, err := strconv.Atoi(strings.TrimPrefix(uids.Value(r), "line-"))
			if err != nil {
				t.Fatalf("object %s: unexpected uid %q", key, uids.Value(r))
			}
			out = append(out, n)
		}
	}
	return out
}
