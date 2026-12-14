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

package source_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/source/iterator"
	"github.com/conduitio/conduit-connector-s3/source/position"
	"github.com/conduitio/conduit-connector-s3/source/reader"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// TestMinIO_ReaderKillMidObject reads gzip JSON-lines objects with the jsonl
// reader in a versioned bucket, through the snapshot and change capture with
// objects written while it runs, and kills the source at random points with
// a random prefix of each run acked, so that most kills land inside an
// object. After every kill it resumes from the last acked position. Every
// line of every object must be delivered, and no acked line may come twice:
// a resume inside an object continues after the last acked line, never from
// the start of the object and never past a line that was not acked.
//
// It runs twice: gzip JSON lines, and Parquet files of several row groups
// (so a resume lands inside a row group as well as between them).
func TestMinIO_ReaderKillMidObject(t *testing.T) {
	t.Run("jsonl+gzip", func(t *testing.T) {
		readerKillMidObject(t, map[string]string{"reader.format": reader.FormatJSONL, "reader.compression": reader.CompressionGzip}, gzipLines)
	})
	t.Run("parquet", func(t *testing.T) {
		readerKillMidObject(t, map[string]string{"reader.format": reader.FormatParquet}, parquetRows)
	})
}

// gzipLines encodes ids as gzip JSON lines.
func gzipLines(_ *testing.T, ids []string) []byte {
	var b strings.Builder
	for i, id := range ids {
		fmt.Fprintf(&b, "{\"id\":%q,\"pad\":%q}\n", id, strings.Repeat("x", i%13))
	}
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write([]byte(b.String()))
	_ = w.Close()
	return buf.Bytes()
}

// parquetRows writes ids as a Parquet file with arrow-go, three rows per row
// group.
func parquetRows(t *testing.T, ids []string) []byte {
	sc := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.BinaryTypes.String}, {Name: "n", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewRecordBuilder(memory.NewGoAllocator(), sc)
	defer b.Release()
	for i, id := range ids {
		b.Field(0).(*array.StringBuilder).Append(id)
		b.Field(1).(*array.Int64Builder).Append(int64(i))
	}
	rec := b.NewRecordBatch()
	defer rec.Release()
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &buf, parquet.NewWriterProperties(parquet.WithMaxRowGroupLength(3)), pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func readerKillMidObject(t *testing.T, settings map[string]string, encode func(*testing.T, []string) []byte) { //nolint:gocyclo // one scenario read top to bottom
	ctx := context.Background()
	client, cfg := minioSourceEnv(t, "")
	setLookback(cfg, "3s")
	for k, v := range settings {
		cfg[k] = v
	}
	bucket := cfg["aws.bucket"]
	if _, err := client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: &bucket,
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatal(err)
	}
	r := rand.New(rand.NewSource(7))
	var mu sync.Mutex
	want := map[string]bool{} // every line written
	put := func(key string, n int) {
		var ids []string
		for i := 0; i < n; i++ {
			ids = append(ids, fmt.Sprintf("%s/%d", key, i))
		}
		body := encode(t, ids)
		if _, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &key, Body: bytes.NewReader(body)}); err != nil {
			t.Errorf("put %s: %v", key, err)
			return
		}
		mu.Lock()
		for _, id := range ids {
			want[id] = true
		}
		mu.Unlock()
	}
	for i := 0; i < 8; i++ {
		put(fmt.Sprintf("snap-%02d.json.gz", i), 5+r.Intn(40))
	}
	time.Sleep(5 * time.Second) // settled: the snapshot delivers them

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		wr := rand.New(rand.NewSource(8))
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			case <-time.After(time.Duration(200+wr.Intn(600)) * time.Millisecond):
			}
			put(fmt.Sprintf("cdc-%03d.json.gz", i), 1+wr.Intn(30))
		}
	}()

	var acked []opencdc.Record
	var pos opencdc.Position
	kills, insideObject := 0, 0
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); kills++ {
		s := openSource(ctx, t, cfg, pos)
		n := 1 + r.Intn(25)
		var run []opencdc.Record
		for len(run) < n {
			rec, err := readWithTimeout(ctx, s, time.Duration(200+r.Intn(1500))*time.Millisecond)
			if err != nil {
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("read: %v", err)
				}
				break
			}
			run = append(run, rec)
		}
		j := 0
		if len(run) > 0 {
			j = r.Intn(len(run) + 1)
		}
		acked = append(acked, run[:j]...)
		if j > 0 {
			pos = run[j-1].Position
			if position.IsCursor(pos) {
				insideObject++
			}
		}
		_ = s.Teardown(ctx)
	}
	close(stop)
	wg.Wait()

	s := openSource(ctx, t, cfg, pos)
	for {
		rec, err := readWithTimeout(ctx, s, 3*3*time.Second+3*time.Second)
		if err != nil {
			if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, sdk.ErrBackoffRetry) {
				t.Fatalf("read: %v", err)
			}
			break
		}
		acked = append(acked, rec)
	}
	_ = s.Teardown(ctx)
	t.Logf("%d kills, %d resumed inside an object, %d acked records, %d lines written", kills, insideObject, len(acked), len(want))
	if insideObject == 0 {
		t.Fatalf("no kill landed inside an object; the test did not test resume inside one")
	}

	seen := map[string]int{}
	for _, rec := range acked {
		body := string(rec.Payload.After.Bytes())
		i := strings.Index(body, `"id":"`)
		if i < 0 {
			t.Fatalf("record is not one of the written lines: %.80s", body)
		}
		id := body[i+6:]
		id = id[:strings.IndexByte(id, '"')]
		seen[id]++
		if !strings.HasSuffix(string(rec.Key.Bytes()), "#"+rec.Metadata[iterator.MetadataReaderIndex]) {
			t.Errorf("record key %q does not name its index", rec.Key.Bytes())
		}
	}
	for id, n := range seen {
		if n > 1 {
			t.Errorf("line %s acked %d times", id, n)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	missing := 0
	for id := range want {
		if seen[id] == 0 {
			missing++
			if missing <= 10 {
				t.Errorf("line %s was never delivered", id)
			}
		}
	}
	if missing > 0 {
		t.Errorf("%d of %d lines were never delivered", missing, len(want))
	}
}

// TestMinIO_ReaderTurnedOffInsideObject: a pipeline stopped inside an object
// and restarted with the default reader gets that whole object again as one
// record (duplicates, never a skip), then the objects after it.
func TestMinIO_ReaderTurnedOffInsideObject(t *testing.T) {
	ctx := context.Background()
	client, cfg := minioSourceEnv(t, "")
	setLookback(cfg, "2s")
	bucket := cfg["aws.bucket"]
	for _, k := range []string{"a", "b"} {
		body := fmt.Sprintf("{\"k\":%q,\"i\":0}\n{\"k\":%q,\"i\":1}\n{\"k\":%q,\"i\":2}\n", k, k, k)
		if _, err := client.PutObject(ctx, &s3.PutObjectInput{Bucket: &bucket, Key: &k, Body: strings.NewReader(body)}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(4 * time.Second)

	split := map[string]string{}
	for k, v := range cfg {
		split[k] = v
	}
	split["reader.format"] = reader.FormatJSONL
	s := openSource(ctx, t, split, nil)
	rec, err := readWithTimeout(ctx, s, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Teardown(ctx)
	if !position.IsCursor(rec.Position) {
		t.Fatalf("the first record of a three-line object carries no cursor")
	}

	s = openSource(ctx, t, cfg, rec.Position) // reader.format back to object
	defer func() { _ = s.Teardown(ctx) }()
	var got []string
	for len(got) < 2 {
		r, err := readWithTimeout(ctx, s, 10*time.Second)
		if err != nil {
			t.Fatalf("read: %v (got %v)", err, got)
		}
		got = append(got, string(r.Key.Bytes()))
	}
	if got[0] != "a" || got[1] != "b" {
		t.Fatalf("got %v, want the whole object a again, then b", got)
	}
}
