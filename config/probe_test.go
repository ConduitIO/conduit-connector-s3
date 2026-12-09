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

package config

import (
	"testing"

	"github.com/google/uuid"
)

func TestIsProbeKey_ExactShapeOnly(t *testing.T) {
	id := uuid.NewString()
	for key, want := range map[string]bool{
		".conduit-probe/" + id:                      true,
		"p/.conduit-probe/" + id:                    true,
		"a/b/.conduit-probe/" + id:                  true,
		".conduit-probe/x":                          false, // not a UUID
		"p/.conduit-probe/1700-abcd-1.json":         false, // an object the destination writes
		"p/.conduit-probe/" + id + "/more":          false, // further segment
		"p/.conduit-probe/" + id + ".json":          false,
		"p/.conduit-probe/sub/" + id:                false,
		"p/other/" + id:                             false,
		id:                                          false,
		"p/.conduit-probe-x/" + id:                  false,
		"p/.conduit-probe/" + uuid.NewString()[:35]: false,
		"p/.conduit-probe/00000000-0000-1000-8000-000000000000":      false, // not v4
		"p/.conduit-probe/" + "ABCDEF01-2345-4678-89AB-CDEF01234567": false, // not lowercase
	} {
		if got := IsProbeKey(key); got != want {
			t.Errorf("IsProbeKey(%q)=%v, want %v", key, got, want)
		}
	}
}
