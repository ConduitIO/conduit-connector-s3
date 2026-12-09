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
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/matryer/is"
)

// Invariant 6: an Open probe object of the destination that could not be
// deleted must never be emitted as a record.
func TestSnapshot_LeakedProbeObjectIsNotEmitted(t *testing.T) {
	is := is.New(t)
	st := newSnapStore(tNow)
	st.put("a", tNow.Add(-time.Hour), `"e1"`)
	st.put(".conduit-probe/"+uuid.NewString(), tNow.Add(-time.Hour), `"e2"`)
	st.put("pfx/.conduit-probe/"+uuid.NewString(), tNow.Add(-time.Hour), `"e3"`)
	// Not the probe shape: user data under a directory with the same name,
	// including an object the destination writes there. Emitted.
	st.put("pfx/.conduit-probe/1700-abcd-1.json", tNow.Add(-time.Hour), `"e5"`)
	st.put("pfx/.conduit-probe/notes.txt", tNow.Add(-time.Hour), `"e6"`)
	st.put("z", tNow.Add(-time.Hour), `"e4"`)
	cfg := snapCfg()
	cfg.Now = func() time.Time { return tNow }
	keys, _ := drainSnap(t, NewSnapshotIterator(cfg, st.client(), nil, nil))
	is.Equal(keys, []string{"a", "pfx/.conduit-probe/1700-abcd-1.json", "pfx/.conduit-probe/notes.txt", "z"})
}

// A deleted probe object leaves a delete marker on a versioned bucket; neither
// the probe's version nor its marker may become a record.
func TestCDC_LeakedProbeObjectIsNotEmitted(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(tNow, false)
	d := newDriver(t, m, CDCConfig{}, startState(m))
	m.put("a", 0)
	m.put("pfx/.conduit-probe/"+uuid.NewString(), 0)
	deleted := "pfx/.conduit-probe/" + uuid.NewString()
	m.put(deleted, 0)
	m.del(deleted)
	m.put("pfx/.conduit-probe/1700-abcd-1.json", 0) // user data, not the probe shape
	m.advance(time.Second)
	got := d.poll()
	m.advance(lb + time.Second)
	got = append(got, d.poll()...)
	is.Equal(keysOf(got), []string{"a", "pfx/.conduit-probe/1700-abcd-1.json"})
}
