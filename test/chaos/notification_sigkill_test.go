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
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsConfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
)

// envSQS is the endpoint of the SQS-compatible queue (ElasticMQ in
// test/docker-compose.yml).
const envSQS = "SQS_ENDPOINT"

// testVisibility replaces every visibility timeout the source asks SQS for,
// so a message held by a killed run is received again within seconds rather
// than after the source's 5 minutes. The source then also sees its own
// in-flight messages come back while it holds them (the re-receive path).
const testVisibility = 10

// TestNotification_SIGKILL_MidPassAndInFlight (design 1b, E19) kills Conduit
// repeatedly while notification mode delivers two kinds of objects:
// notified ones (an S3 event in the queue) and lost ones (no event; only a
// reconciliation pass finds them). The destination is rate-limited, so kills
// land while a pass's records are partly written and while messages are in
// flight. It checks:
//
//   - Invariant 1: at every kill, each notified object not yet completely in
//     the output still has its message in the queue (no delete before every
//     record is durable).
//   - Invariant 2 and 3: after a final run every line of every object is in
//     the output at least once, so a watermark committed before the kill never
//     passed an object that was not delivered, and a pass repeated after a
//     kill delivered what it had not.
//   - Every message is deleted in the end, including the one naming an object
//     with no records.
//
// It fails if no kill landed mid-pass or with a message in flight.
func TestNotification_SIGKILL_MidPassAndInFlight(t *testing.T) { //nolint:gocyclo // one scenario read top to bottom
	const (
		waves   = 5
		perWave = 5 // two notified, three lost
		perObj  = 2000
	)
	sqsEndpoint := os.Getenv(envSQS)
	if sqsEndpoint == "" {
		t.Fatalf("%s must be set (see `make test-chaos`)", envSQS)
	}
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
	ctx := context.Background()
	if _, err := h.client.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{Bucket: aws.String(h.bucket),
		VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled}}); err != nil {
		t.Fatalf("enable versioning: %v", err)
	}
	cfg, err := awsConfig.LoadDefaultConfig(ctx, awsConfig.WithRegion("us-east-1"),
		awsConfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(minioUser, minioSecret, "")))
	if err != nil {
		t.Fatal(err)
	}
	q := sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(sqsEndpoint) })
	var qo *sqs.CreateQueueOutput
	for start := time.Now(); ; time.Sleep(500 * time.Millisecond) { // the queue may still be starting
		if qo, err = q.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String(h.bucket)}); err == nil || time.Since(start) > 30*time.Second {
			break
		}
	}
	if err != nil {
		t.Fatalf("create queue: %v", err)
	}
	queueURL := aws.ToString(qo.QueueUrl)
	t.Cleanup(func() {
		_, _ = q.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: aws.String(queueURL)})
	})
	endpoint := startRouter(t, h.endpoint, sqsEndpoint)

	out := filepath.Join(h.dir, "out.jsonl")
	h.writeNotificationPipeline(out, endpoint, queueURL)

	type object struct {
		key      string
		first    int  // first line number
		lines    int  // 0 for the empty object
		notified bool // a message names it
	}
	var objs []object
	next := 1
	put := func(o object) object {
		var b bytes.Buffer
		for i := 0; i < o.lines; i++ {
			fmt.Fprintf(&b, "{\"n\":%d}\n", o.first+i)
		}
		po, err := h.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(h.bucket), Key: aws.String(o.key), Body: bytes.NewReader(b.Bytes())})
		if err != nil {
			t.Fatalf("put %s: %v", o.key, err)
		}
		if o.notified {
			body := fmt.Sprintf(`{"Records":[{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","eventTime":%q,"s3":{"bucket":{"name":%q},"object":{"key":%q,"eTag":%q,"versionId":%q,"sequencer":"00"}}}]}`,
				time.Now().UTC().Format(time.RFC3339Nano), h.bucket, url.QueryEscape(o.key), strings.Trim(aws.ToString(po.ETag), `"`), aws.ToString(po.VersionId))
			if _, err := q.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(queueURL), MessageBody: aws.String(body)}); err != nil {
				t.Fatalf("send: %v", err)
			}
		}
		return o
	}
	wave := func(w int) {
		for i := 0; i < perWave; i++ {
			o := object{key: fmt.Sprintf("in/w%d-o%d.jsonl", w, i), first: next, lines: perObj, notified: i < 2}
			next += perObj
			objs = append(objs, put(o))
		}
		if w == 0 {
			objs = append(objs, put(object{key: "in/w0-empty.jsonl", notified: true}))
		}
	}
	inFlight := func() int { // messages still in the queue, visible or not
		a, err := q.GetQueueAttributes(ctx, &sqs.GetQueueAttributesInput{QueueUrl: aws.String(queueURL),
			AttributeNames: []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameApproximateNumberOfMessages, sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible}})
		if err != nil {
			t.Fatalf("queue attributes: %v", err)
		}
		n := 0
		for _, k := range []sqstypes.QueueAttributeName{sqstypes.QueueAttributeNameApproximateNumberOfMessages, sqstypes.QueueAttributeNameApproximateNumberOfMessagesNotVisible} {
			v, _ := strconv.Atoi(a.Attributes[string(k)])
			n += v
		}
		return n
	}
	// per object: how many of its lines are in the output
	coverageOf := func(got []int) map[int]int {
		seen := map[int]bool{}
		cov := map[int]int{}
		for _, n := range got {
			if seen[n] {
				continue
			}
			seen[n] = true
			for i, o := range objs {
				if n >= o.first && n < o.first+o.lines {
					cov[i]++
					break
				}
			}
		}
		return cov
	}
	readOut := func() []int { return readFileLines(t, out) }

	midPass, midMessage := 0, 0
	// Even cycles aim the kill at a reconciliation pass, odd ones at a random
	// point (messages in flight).
	for w := 0; w < waves; w++ {
		p := h.start()
		time.Sleep(5 * time.Second) // the (empty) snapshot ends and the source watches
		before := len(readOut())
		wave(w)
		deadline := time.Now().Add(90 * time.Second)
		for len(readOut()) == before && time.Now().Before(deadline) {
			select {
			case err := <-p.done:
				t.Fatalf("conduit exited on its own: %v (log %s)", err, p.log)
			default:
			}
			time.Sleep(20 * time.Millisecond)
		}
		if len(readOut()) == before {
			t.Fatalf("cycle %d: nothing written within 90s (log %s)", w, p.log)
		}
		if w%2 == 0 {
			// Aim inside the pass: wait until one of this wave's lost objects
			// is complete and the next is partly written. Conduit persists
			// positions about once a second, so the persisted position is
			// then inside the pass, with a lost object not started yet: a
			// watermark committed too early would skip that object.
			waveStart := len(objs) - perWave
			for until := time.Now().Add(60 * time.Second); time.Now().Before(until); time.Sleep(10 * time.Millisecond) {
				cov, done, partial := coverageOf(readOut()), false, false
				for i := waveStart; i < len(objs); i++ {
					if objs[i].notified || objs[i].lines == 0 {
						continue
					}
					done = done || cov[i] == objs[i].lines
					partial = partial || (cov[i] > 0 && cov[i] < objs[i].lines)
				}
				if done && partial {
					break
				}
			}
			time.Sleep(time.Duration(rng.Intn(200)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(500+rng.Intn(2500)) * time.Millisecond)
		}
		h.kill(p)

		cov := coverageOf(readOut())
		incompleteNotified, partialLost, partialNotified := 0, 0, 0
		for i, o := range objs {
			if !o.notified || o.lines == 0 {
				if o.lines > 0 && cov[i] > 0 && cov[i] < o.lines {
					partialLost++
				}
				continue
			}
			if cov[i] < o.lines {
				incompleteNotified++
				if cov[i] > 0 {
					partialNotified++
				}
			}
		}
		left := inFlight()
		// Invariant 1: a notified object not completely written keeps its
		// message (one message per notified object).
		if left < incompleteNotified {
			t.Errorf("invariant 1: after kill %d, %d notified objects are incomplete but only %d messages are left in the queue", w, incompleteNotified, left)
		}
		if partialLost > 0 {
			midPass++
		}
		if partialNotified > 0 || left > 0 {
			midMessage++
		}
		t.Logf("cycle %d: SIGKILL %v after start; %d lines; %d lost objects partly written, %d notified objects partly written, %d messages in the queue",
			w, time.Since(p.started).Round(time.Millisecond), len(readOut()), partialLost, partialNotified, left)
	}

	final := h.start()
	total := 0
	for _, o := range objs {
		total += o.lines
	}
	deadline := time.Now().Add(5 * time.Minute)
	for time.Now().Before(deadline) {
		if distinct(readOut()) == total && inFlight() == 0 {
			break
		}
		select {
		case err := <-final.done:
			t.Fatalf("final run exited on its own: %v (log %s)", err, final.log)
		default:
		}
		time.Sleep(500 * time.Millisecond)
	}
	got := readOut()
	h.stopGracefully(final)

	if seen := distinct(got); seen != total {
		cov := coverageOf(got)
		for i, o := range objs {
			if cov[i] != o.lines {
				t.Errorf("object %s (notified %v): %d of %d lines in the output", o.key, o.notified, cov[i], o.lines)
			}
		}
		t.Errorf("invariant 3: %d of %d lines are in the output after the final run", seen, total)
	}
	if left := inFlight(); left != 0 {
		t.Errorf("%d messages are still in the queue after the final run (the empty object's message among them?)", left)
	}
	t.Logf("summary: %d lines, %d written (%d duplicates); %d kills mid-pass, %d with messages in flight", total, len(got), len(got)-distinct(got), midPass, midMessage)
	if midPass == 0 {
		t.Errorf("no kill landed while a reconciliation pass's records were partly written")
	}
	if midMessage == 0 {
		t.Errorf("no kill landed with a message in flight")
	}
}

// writeNotificationPipeline writes the pipeline. reconcile.margin is 0:
// MinIO lists what it stores at once, so no margin is needed for
// correctness, and with none a watermark committed before the pass's records
// are acked loses the pass's unacked objects for good (a margin would list
// them again and hide that bug).
func (h *harness) writeNotificationPipeline(out, endpoint, queueURL string) {
	cfg := fmt.Sprintf(`version: "2.2"
pipelines:
  - id: chaos-notifications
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
          lookbackPeriod: "30s"
          pollingPeriod: "500ms"
          reader.format: "jsonl"
          mode: "notifications"
          notifications.queueURL: %q
          notifications.envelope: "direct"
          notifications.routeCheck: "skip"
          reconcile.producer: "other"
          reconcile.interval: "3s"
          reconcile.margin: "0s"
          reconcile.settle: "2s"
      - id: dst
        type: destination
        plugin: builtin:file
        settings:
          path: %q
          sdk.rate.perSecond: "1500"
`, minioUser, minioSecret, h.bucket, endpoint, queueURL, out)
	if err := os.WriteFile(filepath.Join(h.dir, "pipelines", "chaos.yaml"), []byte(cfg), 0o600); err != nil {
		h.t.Fatal(err)
	}
}

// startRouter serves one endpoint for both stores, as AWS's single
// aws.endpoint does for the source: SQS requests (JSON protocol, an
// X-Amz-Target of AmazonSQS.*) go to the queue, everything else to MinIO.
// The Host header is kept, so MinIO's signature check still passes. SQS
// visibility timeouts are cut to testVisibility (see there), and a missing
// MessageRetentionPeriod is reported as SQS's default.
func startRouter(t *testing.T, s3Endpoint, sqsEndpoint string) string {
	t.Helper()
	s3u, err := url.Parse(s3Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	squ, err := url.Parse(sqsEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	s3p, sqp := httputil.NewSingleHostReverseProxy(s3u), httputil.NewSingleHostReverseProxy(squ)
	// ElasticMQ does not report MessageRetentionPeriod, which the source
	// requires (it checks downtime against it); report SQS's default.
	sqp.ModifyResponse = func(resp *http.Response) error {
		if resp.Request.Header.Get("X-Amz-Target") != "AmazonSQS.GetQueueAttributes" || resp.StatusCode != http.StatusOK {
			return nil
		}
		b, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return err
		}
		var m map[string]map[string]string
		if json.Unmarshal(b, &m) == nil && m["Attributes"] != nil {
			if _, ok := m["Attributes"]["MessageRetentionPeriod"]; !ok {
				m["Attributes"]["MessageRetentionPeriod"] = "345600"
				b, _ = json.Marshal(m)
			}
		}
		resp.Body = io.NopCloser(bytes.NewReader(b))
		resp.ContentLength = int64(len(b))
		resp.Header.Set("Content-Length", strconv.Itoa(len(b)))
		return nil
	}
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("X-Amz-Target"), "AmazonSQS.") {
			s3p.ServeHTTP(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var m map[string]any
		if json.Unmarshal(body, &m) == nil {
			if v, ok := m["VisibilityTimeout"].(float64); ok && v > testVisibility {
				m["VisibilityTimeout"] = testVisibility
				body, _ = json.Marshal(m)
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		r.Header.Set("Content-Length", strconv.Itoa(len(body)))
		sqp.ServeHTTP(w, r)
	})}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return "http://" + ln.Addr().String()
}
