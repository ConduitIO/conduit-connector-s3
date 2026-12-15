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
	"sync"
	"sync/atomic"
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

// envConduitBinV2 is a Conduit release that runs pipelines on the arch-v2
// engine (--preview.pipeline-arch-v2), for the arch-v2 run.
const envConduitBinV2 = "CONDUIT_BIN_ARCHV2"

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
//   - Invariant 1: at every kill, each message naming a notified object not
//     yet completely in the output is still in the queue (no delete before
//     every record is durable). Each wave's notified objects share one
//     message.
//   - Invariant 2 and 3: after a final run every line of every object is in
//     the output at least once, so a watermark committed before the kill never
//     passed an object that was not delivered, and a pass repeated after a
//     kill delivered what it had not.
//   - Every message is deleted in the end, including the one naming an object
//     with no records.
//
// The router between Conduit and the queue also checks invariant 1 directly:
// when the source deletes a message, every object it names must already be
// completely in the output.
//
// It fails if no kill landed mid-pass or with a message in flight.
//
// Runs:
//
//   - classic engine, reconcile.margin 0: no margin hides a watermark
//     committed too early (a mutant that commits W when the pass is queued
//     fails this run);
//   - classic engine, the shipped default margin (5m);
//   - arch-v2 engine (CONDUIT_BIN_ARCHV2 with --preview.pipeline-arch-v2),
//     default margin.
func TestNotification_SIGKILL_MidPassAndInFlight(t *testing.T) {
	v2 := os.Getenv(envConduitBinV2)
	if v2 == "" {
		t.Fatalf("%s must be set (see `make test-chaos`)", envConduitBinV2)
	}
	for _, r := range []notifRun{
		{name: "classic/margin=0s", margin: "0s"},
		{name: "classic/margin=5m", margin: "5m"},
		{name: "arch-v2/margin=5m", margin: "5m", bin: v2, args: []string{"--preview.pipeline-arch-v2"}, allowDirs: true},
	} {
		t.Run(r.name, func(t *testing.T) { runNotificationChaos(t, r) })
	}
}

type notifRun struct {
	name, margin string
	bin          string // empty: CONDUIT_BIN
	args         []string
	// allowDirs passes the test directory as --connectors.file.allowed-dirs
	// (newer releases refuse a file destination path outside it).
	allowDirs bool
}

func runNotificationChaos(t *testing.T, r notifRun) { //nolint:gocyclo // one scenario read top to bottom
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
	if r.bin != "" {
		h.bin = r.bin
	}
	h.extraArgs = append([]string(nil), r.args...)
	if r.allowDirs {
		resolved, err := filepath.EvalSymlinks(h.dir)
		if err != nil {
			t.Fatal(err)
		}
		h.extraArgs = append(h.extraArgs, "--connectors.file.allowed-dirs", h.dir, "--connectors.file.allowed-dirs", resolved)
	}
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
	out := filepath.Join(h.dir, "out.jsonl")
	type object struct {
		key      string
		first    int  // first line number
		lines    int  // 0 for the empty object
		notified bool // a message names it
		wave     int  // the wave, and so the message, it belongs to
	}
	var (
		mu   sync.Mutex // objs is read by the router's delete check
		objs []object
	)
	readOut := func() []int { return readFileLines(t, out) }
	// per object: how many of its lines are in the output
	coverageOf := func(got []int) map[int]int {
		mu.Lock()
		defer mu.Unlock()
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
	// Invariant 1, checked at the delete itself: every object the deleted
	// message names is completely in the output.
	var (
		deletes    atomic.Int64
		violations []string
	)
	onDelete := func(body string) {
		deletes.Add(1)
		keys, err := messageKeys(body)
		if err != nil {
			mu.Lock()
			violations = append(violations, fmt.Sprintf("a deleted message the test cannot parse: %v", err))
			mu.Unlock()
			return
		}
		cov := coverageOf(readOut())
		mu.Lock()
		defer mu.Unlock()
		for _, k := range keys {
			found := false
			for i, o := range objs {
				if o.key != k {
					continue
				}
				found = true
				if cov[i] < o.lines {
					violations = append(violations, fmt.Sprintf("invariant 1: the message for %s was deleted with %d of its %d lines in the output", k, cov[i], o.lines))
				}
			}
			if !found {
				violations = append(violations, fmt.Sprintf("a deleted message names %s, which the test did not write", k))
			}
		}
	}
	endpoint := startRouter(t, h.endpoint, sqsEndpoint, onDelete)
	h.writeNotificationPipeline(out, endpoint, queueURL, r.margin)

	next := 1
	// put writes the object and returns its event record if it is notified.
	put := func(o object) string {
		mu.Lock()
		objs = append(objs, o) // before the message, so the delete check knows it
		mu.Unlock()
		var b bytes.Buffer
		for i := 0; i < o.lines; i++ {
			fmt.Fprintf(&b, "{\"n\":%d}\n", o.first+i)
		}
		po, err := h.client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(h.bucket), Key: aws.String(o.key), Body: bytes.NewReader(b.Bytes())})
		if err != nil {
			t.Fatalf("put %s: %v", o.key, err)
		}
		if !o.notified {
			return ""
		}
		return fmt.Sprintf(`{"eventSource":"aws:s3","eventName":"ObjectCreated:Put","eventTime":%q,"s3":{"bucket":{"name":%q},"object":{"key":%q,"eTag":%q,"versionId":%q,"sequencer":"00"}}}`,
			time.Now().UTC().Format(time.RFC3339Nano), h.bucket, url.QueryEscape(o.key), strings.Trim(aws.ToString(po.ETag), `"`), aws.ToString(po.VersionId))
	}
	// One message per wave names both notified objects (and, in wave 0, an
	// empty object last), so a delete before the final ack of a message with
	// several objects is visible to the delete check.
	wave := func(w int) {
		var recs []string
		for i := 0; i < perWave; i++ {
			o := object{key: fmt.Sprintf("in/w%d-o%d.jsonl", w, i), first: next, lines: perObj, notified: i < 2, wave: w}
			next += perObj
			if r := put(o); r != "" {
				recs = append(recs, r)
			}
		}
		if w == 0 {
			recs = append(recs, put(object{key: "in/w0-empty.jsonl", notified: true, wave: w}))
		}
		body := `{"Records":[` + strings.Join(recs, ",") + `]}`
		if _, err := q.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: aws.String(queueURL), MessageBody: aws.String(body)}); err != nil {
			t.Fatalf("send: %v", err)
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
		incompleteMsgs, partialLost, partialNotified := map[int]bool{}, 0, 0
		for i, o := range objs {
			if !o.notified || o.lines == 0 {
				if o.lines > 0 && cov[i] > 0 && cov[i] < o.lines {
					partialLost++
				}
				continue
			}
			if cov[i] < o.lines {
				incompleteMsgs[o.wave] = true
				if cov[i] > 0 {
					partialNotified++
				}
			}
		}
		left := inFlight()
		// Invariant 1: a message with a notified object not completely
		// written stays in the queue (one message per wave).
		if left < len(incompleteMsgs) {
			t.Errorf("invariant 1: after kill %d, %d messages name incomplete objects but only %d are left in the queue", w, len(incompleteMsgs), left)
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
	mu.Lock()
	for _, v := range violations {
		t.Error(v)
	}
	mu.Unlock()
	if deletes.Load() == 0 {
		t.Errorf("the router saw no DeleteMessage: the delete check checked nothing")
	}
	if left := inFlight(); left != 0 {
		t.Errorf("%d messages are still in the queue after the final run (the empty object's message among them?)", left)
	}
	t.Logf("summary: %d lines, %d written (%d duplicates); %d kills mid-pass, %d with messages in flight; %d deletes checked",
		total, len(got), len(got)-distinct(got), midPass, midMessage, deletes.Load())
	if midPass == 0 {
		t.Errorf("no kill landed while a reconciliation pass's records were partly written")
	}
	if midMessage == 0 {
		t.Errorf("no kill landed with a message in flight")
	}
}

// writeNotificationPipeline writes the pipeline. With reconcile.margin 0
// (MinIO lists what it stores at once, so no margin is needed for
// correctness), a watermark committed before the pass's records are acked
// loses the pass's unacked objects for good; a margin lists them again and
// hides that bug, which is why the margin-0 run exists.
func (h *harness) writeNotificationPipeline(out, endpoint, queueURL, margin string) {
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
          reconcile.margin: %q
          reconcile.settle: "2s"
      - id: dst
        type: destination
        plugin: builtin:file
        settings:
          path: %q
          sdk.rate.perSecond: "1500"
`, minioUser, minioSecret, h.bucket, endpoint, queueURL, margin, out)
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
// messageKeys returns the object keys a direct S3 event body names.
func messageKeys(body string) ([]string, error) {
	var m struct {
		Records []struct {
			S3 struct {
				Object struct {
					Key string `json:"key"`
				} `json:"object"`
			} `json:"s3"`
		}
	}
	if err := json.Unmarshal([]byte(body), &m); err != nil {
		return nil, err
	}
	var out []string
	for _, r := range m.Records {
		k, err := url.QueryUnescape(r.S3.Object.Key)
		if err != nil {
			return nil, err
		}
		out = append(out, k)
	}
	return out, nil
}

func startRouter(t *testing.T, s3Endpoint, sqsEndpoint string, onDelete func(body string)) string {
	t.Helper()
	s3u, err := url.Parse(s3Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	squ, err := url.Parse(sqsEndpoint)
	if err != nil {
		t.Fatal(err)
	}
	rt := &router{s3: httputil.NewSingleHostReverseProxy(s3u), sqs: httputil.NewSingleHostReverseProxy(squ),
		bodies: map[string]string{}, onDelete: onDelete}
	rt.sqs.ModifyResponse = rt.modifyResponse
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{ReadHeaderTimeout: 10 * time.Second, Handler: rt}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return "http://" + ln.Addr().String()
}

type router struct {
	s3, sqs  *httputil.ReverseProxy
	onDelete func(body string)
	mu       sync.Mutex
	bodies   map[string]string // receipt handle -> message body
}

func (rt *router) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	target := r.Header.Get("X-Amz-Target")
	if !strings.HasPrefix(target, "AmazonSQS.") {
		rt.s3.ServeHTTP(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	var m map[string]any
	if json.Unmarshal(body, &m) == nil {
		if target == "AmazonSQS.DeleteMessage" {
			rt.checkDelete(m)
		}
		if v, ok := m["VisibilityTimeout"].(float64); ok && v > testVisibility {
			m["VisibilityTimeout"] = testVisibility
			body, _ = json.Marshal(m)
		}
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	r.ContentLength = int64(len(body))
	r.Header.Set("Content-Length", strconv.Itoa(len(body)))
	rt.sqs.ServeHTTP(w, r)
}

// checkDelete runs before the delete reaches the queue: the source has
// decided to delete, so the message's objects must be durable by now.
func (rt *router) checkDelete(req map[string]any) {
	h, _ := req["ReceiptHandle"].(string)
	rt.mu.Lock()
	b, ok := rt.bodies[h]
	rt.mu.Unlock()
	if !ok {
		b = "unknown receipt handle " + h
	}
	rt.onDelete(b)
}

// modifyResponse remembers every received message's body by receipt handle
// (for checkDelete), and reports SQS's default MessageRetentionPeriod, which
// ElasticMQ does not report and the source requires.
func (rt *router) modifyResponse(resp *http.Response) error {
	target := resp.Request.Header.Get("X-Amz-Target")
	if (target != "AmazonSQS.GetQueueAttributes" && target != "AmazonSQS.ReceiveMessage") || resp.StatusCode != http.StatusOK {
		return nil
	}
	b, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		return err
	}
	if target == "AmazonSQS.ReceiveMessage" {
		var m struct {
			Messages []struct{ ReceiptHandle, Body string }
		}
		if json.Unmarshal(b, &m) == nil {
			rt.mu.Lock()
			for _, msg := range m.Messages {
				rt.bodies[msg.ReceiptHandle] = msg.Body
			}
			rt.mu.Unlock()
		}
	} else {
		var m map[string]map[string]string
		if json.Unmarshal(b, &m) == nil && m["Attributes"] != nil {
			if _, ok := m["Attributes"]["MessageRetentionPeriod"]; !ok {
				m["Attributes"]["MessageRetentionPeriod"] = "345600"
				b, _ = json.Marshal(m)
			}
		}
	}
	resp.Body = io.NopCloser(bytes.NewReader(b))
	resp.ContentLength = int64(len(b))
	resp.Header.Set("Content-Length", strconv.Itoa(len(b)))
	return nil
}
