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

import "strings"

// ProbeDir is the directory, under the destination's key prefix, where the
// destination's Open probe writes its temporary conditional-write objects. It
// is reserved: the source never emits a record for an object under it, so a
// probe object that could not be deleted is never read as data (invariant 6).
const ProbeDir = ".conduit-probe"

// IsProbeKey reports whether key is under a reserved probe directory, at the
// bucket root or below any prefix.
func IsProbeKey(key string) bool {
	return strings.HasPrefix(key, ProbeDir+"/") || strings.Contains(key, "/"+ProbeDir+"/")
}
