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

package writer

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// probeStore is a fake S3 endpoint for the Open probe. It enforces
// If-None-Match: * unless ignore is set, and fails the requests named by
// failPut (the nth conditional PutObject, 1-based) and failDelete.
type probeStore struct {
	mu         sync.Mutex
	keys       map[string]int
	puts       int
	deletes    int
	ignore     bool
	failPut    map[int]int // PutObject number -> HTTP status
	failDelete bool
}

func (s *probeStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	s.mu.Lock()
	defer s.mu.Unlock()
	xmlErr := func(status int, code string) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `<?xml version="1.0"?><Error><Code>`+code+`</Code><Message>m</Message></Error>`)
	}
	switch r.Method {
	case http.MethodPut:
		s.puts++
		if st, ok := s.failPut[s.puts]; ok {
			code := map[int]string{403: "AccessDenied", 412: "PreconditionFailed", 501: "NotImplemented"}[st]
			xmlErr(st, code)
			return
		}
		if s.keys == nil {
			s.keys = map[string]int{}
		}
		if !s.ignore && r.Header.Get("If-None-Match") == "*" && s.keys[r.URL.Path] > 0 {
			xmlErr(http.StatusPreconditionFailed, "PreconditionFailed")
			return
		}
		s.keys[r.URL.Path]++
		w.Header().Set("ETag", `"e"`)
		w.WriteHeader(http.StatusOK)
	case http.MethodDelete:
		s.deletes++
		if s.failDelete {
			xmlErr(http.StatusForbidden, "AccessDenied")
			return
		}
		delete(s.keys, r.URL.Path)
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusOK)
	}
}

func probeWriter(t *testing.T, s *probeStore, conditional bool) (*S3, string) {
	t.Helper()
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	w := newTestWriter(t, srv.URL)
	w.ConditionalWrites = conditional
	return w, srv.URL
}

func TestProbeConditionalWrites_EnforcingStorePasses(t *testing.T) {
	s := &probeStore{}
	w, url := probeWriter(t, s, true)
	key, cleanupErr, err := w.ProbeConditionalWrites(context.Background(), url)
	if err != nil || cleanupErr != nil {
		t.Fatalf("err=%v cleanupErr=%v", err, cleanupErr)
	}
	if !strings.HasPrefix(key, "p/"+ProbePrefix+"/") {
		t.Fatalf("probe key %q is not under the reserved prefix", key)
	}
	if s.puts != 2 || s.deletes != 1 || len(s.keys) != 0 {
		t.Fatalf("puts=%d deletes=%d left=%v: want 2 puts, 1 delete, nothing left", s.puts, s.deletes, s.keys)
	}
}

// Invariant 1 and 3: a store that ignores If-None-Match: * must be refused at
// Open, and the probe object must not be left behind.
func TestProbeConditionalWrites_IgnoredIsRefused(t *testing.T) {
	s := &probeStore{ignore: true}
	w, url := probeWriter(t, s, true)
	_, _, err := w.ProbeConditionalWrites(context.Background(), url)
	if !errors.Is(err, ErrConditionalWritesIgnored) {
		t.Fatalf("err=%v, want %v", err, ErrConditionalWritesIgnored)
	}
	if !strings.Contains(err.Error(), url) || !strings.Contains(err.Error(), "\"b\"") {
		t.Fatalf("the error must name the bucket and endpoint: %v", err)
	}
	if s.deletes != 1 || len(s.keys) != 0 {
		t.Fatalf("deletes=%d left=%v: the probe object must be deleted", s.deletes, s.keys)
	}
}

func TestProbeConditionalWrites_UnclassifiableOutcomeIsRefused(t *testing.T) {
	for name, tc := range map[string]struct {
		fail map[int]int
		want error
	}{
		"first put denied":  {map[int]int{1: 403}, ErrConditionalProbeFailed},
		"second put denied": {map[int]int{2: 403}, ErrConditionalProbeFailed},
		"second put 501":    {map[int]int{2: 501}, ErrConditionalWritesUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			s := &probeStore{failPut: tc.fail}
			w, url := probeWriter(t, s, true)
			_, _, err := w.ProbeConditionalWrites(context.Background(), url)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err=%v, want %v", err, tc.want)
			}
		})
	}
}

// A 412 on the first write of a unique key proves the store enforces the
// condition (the SDK retried a write whose response was lost).
func TestProbeConditionalWrites_FirstWrite412Passes(t *testing.T) {
	s := &probeStore{failPut: map[int]int{1: 412}}
	w, url := probeWriter(t, s, true)
	if _, _, err := w.ProbeConditionalWrites(context.Background(), url); err != nil {
		t.Fatal(err)
	}
}

// A write-only policy that denies DeleteObject must not stop Open: the probe
// object stays, and the caller learns its key to log.
func TestProbeConditionalWrites_DeleteDeniedIsNotAnError(t *testing.T) {
	s := &probeStore{failDelete: true}
	w, url := probeWriter(t, s, true)
	key, cleanupErr, err := w.ProbeConditionalWrites(context.Background(), url)
	if err != nil {
		t.Fatalf("a denied delete must not fail the probe: %v", err)
	}
	if cleanupErr == nil || key == "" {
		t.Fatalf("cleanupErr=%v key=%q: want both set", cleanupErr, key)
	}
}

func TestProbeConditionalWrites_OffSendsNothing(t *testing.T) {
	s := &probeStore{ignore: true}
	w, url := probeWriter(t, s, false)
	if _, _, err := w.ProbeConditionalWrites(context.Background(), url); err != nil {
		t.Fatal(err)
	}
	if s.puts != 0 || s.deletes != 0 {
		t.Fatalf("puts=%d deletes=%d: conditionalWrites=false must not probe", s.puts, s.deletes)
	}
}
