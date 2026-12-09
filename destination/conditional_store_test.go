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

package destination_test

import (
	"io"
	"net/http"
	"sync"
)

// conditionalPuts makes a fake S3 endpoint behave like a store that enforces
// If-None-Match: *, which Open probes for: a second conditional PutObject of a
// key answers 412. Fakes that accepted every PutObject would be refused by the
// probe, as a store that ignores the header is.
type conditionalPuts struct {
	mu   sync.Mutex
	keys map[string]struct{}
}

// refuse answers 412 and returns true when r is a conditional PutObject of a
// key that was written before; otherwise it records the key and returns false.
func (c *conditionalPuts) refuse(w http.ResponseWriter, r *http.Request) bool {
	if r.Method != http.MethodPut || r.Header.Get("If-None-Match") != "*" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.keys == nil {
		c.keys = map[string]struct{}{}
	}
	if _, ok := c.keys[r.URL.Path]; ok {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = io.WriteString(w, `<?xml version="1.0"?><Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>`)
		return true
	}
	c.keys[r.URL.Path] = struct{}{}
	return false
}
