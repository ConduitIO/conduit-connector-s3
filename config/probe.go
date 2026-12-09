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
	"strings"

	"github.com/google/uuid"
)

// ProbeDir is the directory, under the destination's key prefix, where the
// destination's Open probe writes its temporary conditional-write objects.
const ProbeDir = ".conduit-probe"

// IsProbeKey reports whether key has exactly the shape of a destination probe
// object: <anything>/.conduit-probe/<uuid-v4>, with the UUID as the last path
// segment and nothing after it. Only that shape is reserved. A key under a
// .conduit-probe directory with any other name is user data and is not matched
// (a collection, prefix or path-format literal may legitimately be named
// .conduit-probe).
//
// The destination never writes a key of this shape: its object names are
// <UnixNano>-<writer id>-<counter>.<ext>, which is not a UUID. So the source
// skipping this shape cannot skip a record the destination wrote, and the
// destination needs no escaping of collections, prefixes or path formats.
func IsProbeKey(key string) bool {
	dir, name, ok := cutLast(key)
	if !ok || !isUUIDv4(name) {
		return false
	}
	if _, last, hasParent := cutLast(dir); hasParent {
		return last == ProbeDir
	}
	return dir == ProbeDir
}

func cutLast(s string) (head, tail string, ok bool) {
	i := strings.LastIndexByte(s, '/')
	if i < 0 {
		return s, "", false
	}
	return s[:i], s[i+1:], true
}

func isUUIDv4(s string) bool {
	if len(s) != 36 || s != strings.ToLower(s) {
		return false
	}
	u, err := uuid.Parse(s)
	return err == nil && u.Version() == 4
}
