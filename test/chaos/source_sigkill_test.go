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
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// TestSource_SIGKILL_MidObject kills Conduit repeatedly while the S3 source
// splits large gzip JSON-lines objects into records (reader.format jsonl)
// and the built-in file destination appends them to a file, and checks the
// invariants on that file:
//
//   - Invariant 3: after a final run every line of every object is in the
//     file at least once.
//   - Invariants 1 and 2: the first line a restarted run writes is never past
//     the last line stored before the kill (no skip, inside an object too),
//     and the resume point never goes back.
//
// The objects hold many more lines than Conduit persists between two
// position flushes, so most kills land inside an object; the test fails if
// none resumed inside one.
func TestSource_SIGKILL_MidObject(t *testing.T) { //nolint:gocyclo // one scenario read top to bottom
	const (
		objects  = 6
		perObj   = 12000
		lines    = objects * perObj
		lookback = 2 * time.Second
	)
	seed := int64(20261214)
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
	ctx := context.Background()
	if _, err := h.client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(h.bucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatalf("enable versioning: %v", err)
	}
	// Lines are numbered in delivery order: the snapshot reads keys in
	// order, and a reader reads lines in order.
	for o := 0; o < objects; o++ {
		var raw bytes.Buffer
		for i := 1; i <= perObj; i++ {
			fmt.Fprintf(&raw, "{\"n\":%d}\n", o*perObj+i)
		}
		var gz bytes.Buffer
		w := gzip.NewWriter(&gz)
		_, _ = w.Write(raw.Bytes())
		_ = w.Close()
		key := fmt.Sprintf("in/obj-%02d.json.gz", o)
		if _, err := h.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(h.bucket), Key: aws.String(key), Body: bytes.NewReader(gz.Bytes())}); err != nil {
			t.Fatalf("put %s: %v", key, err)
		}
	}
	time.Sleep(lookback + 2*time.Second) // settled: the snapshot delivers them

	out := filepath.Join(h.dir, "out.jsonl")
	h.writeSourcePipeline(out, lookback)

	var resumes []int // the first line of each restarted run
	storedBefore := []int{}
	readOut := func() []int { return readFileLines(t, out) }
	for i := 0; i < 7; i++ {
		if distinct(readOut()) == lines {
			break // everything is through; more kills test nothing
		}
		before := len(readOut())
		p := h.start()
		// wait until this run wrote something, then let it stream a while
		deadline := time.Now().Add(60 * time.Second)
		for len(readOut()) == before && time.Now().Before(deadline) {
			select {
			case err := <-p.done:
				t.Fatalf("conduit exited on its own: %v (log %s)", err, p.log)
			default:
			}
			time.Sleep(20 * time.Millisecond)
		}
		time.Sleep(time.Duration(800+rng.Intn(1700)) * time.Millisecond)
		h.kill(p)
		got := readOut()
		if i > 0 && len(got) > before {
			resumes = append(resumes, got[before])
		}
		storedBefore = append(storedBefore, len(got))
		t.Logf("cycle %d: SIGKILL %v after start, %d lines in the file", i, time.Since(p.started).Round(time.Millisecond), len(got))
	}

	final := h.start()
	deadline := time.Now().Add(4 * time.Minute)
	for time.Now().Before(deadline) {
		if seen := distinct(readOut()); seen == lines {
			break
		}
		select {
		case err := <-final.done:
			t.Fatalf("final run exited on its own: %v (log %s)", err, final.log)
		default:
		}
		time.Sleep(200 * time.Millisecond)
	}
	got := readOut()
	if len(got) > storedBefore[len(storedBefore)-1] {
		resumes = append(resumes, got[storedBefore[len(storedBefore)-1]])
	}
	h.stopGracefully(final)

	// Invariant 3.
	if seen := distinct(got); seen != lines {
		t.Errorf("invariant 3: %d of %d lines are in the file after the final run", seen, lines)
	}
	// Invariants 1 and 2, per restart: the first line written after a kill
	// is at most one past the largest line stored before it, and never goes
	// back past an earlier resume point.
	inside, prev := 0, 0
	for r, first := range resumes {
		maxBefore := 0
		for _, n := range got[:storedBefore[r]] {
			maxBefore = max(maxBefore, n)
		}
		if first > maxBefore+1 {
			t.Errorf("restart %d resumed at line %d but only lines up to %d were stored: lines skipped", r+1, first, maxBefore)
		}
		if first < prev {
			t.Errorf("invariant 2: restart %d resumed at line %d, before the previous resume at %d", r+1, first, prev)
		}
		if (first-1)%perObj != 0 {
			inside++
		}
		t.Logf("restart %d: resumed at line %d (stored up to %d)", r+1, first, maxBefore)
		prev = first
	}
	t.Logf("summary: %d lines, %d written (%d duplicates), %d of %d restarts resumed inside an object", lines, len(got), len(got)-distinct(got), inside, len(resumes))
	if inside == 0 {
		t.Errorf("no restart resumed inside an object: the test did not exercise the reader's resume")
	}
}

func (h *harness) writeSourcePipeline(out string, lookback time.Duration) {
	cfg := fmt.Sprintf(`version: "2.2"
pipelines:
  - id: chaos-source
    status: running
    connectors:
      - id: src
        type: source
        plugin: standalone:s3
        settings:
          aws.accessKeyId: %q
          aws.secretAccessKey: %q
          aws.region: "us-east-1"
          aws.bucket: %q
          aws.endpoint: %q
          aws.pathStyle: "true"
          prefix: "in/"
          lookbackPeriod: %q
          pollingPeriod: "500ms"
          cdc.allowLossyListing: "true"
          reader.format: "jsonl"
          reader.compression: "gzip"
      - id: dst
        type: destination
        plugin: builtin:file
        settings:
          path: %q
          sdk.rate.perSecond: "1500"
`, minioUser, minioSecret, h.bucket, h.endpoint, lookback.String(), out)
	if err := os.WriteFile(filepath.Join(h.dir, "pipelines", "chaos.yaml"), []byte(cfg), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

// readFileLines returns the line numbers in the file destination's output,
// in file order. A torn last line (the kill landed inside a write) is not
// counted.
func readFileLines(t *testing.T, path string) []int {
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var out []int
	sc := bufio.NewScanner(bytes.NewReader(b))
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var rec struct {
			Payload struct{ After []byte }
		}
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			if !bytes.HasSuffix(b, []byte("\n")) {
				break // torn last line
			}
			t.Fatalf("bad line in the output: %v", err)
		}
		var l struct{ N int }
		if err := json.Unmarshal(rec.Payload.After, &l); err != nil || l.N == 0 {
			t.Fatalf("unexpected payload %q", rec.Payload.After)
		}
		out = append(out, l.N)
	}
	return out
}

func distinct(ls []int) int {
	seen := map[int]bool{}
	for _, l := range ls {
		seen[l] = true
	}
	return len(seen)
}
