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

package notify

import (
	"errors"
	"testing"
	"time"

	"github.com/matryer/is"
)

func TestTemplate_Check(t *testing.T) {
	is := is.New(t)
	tm, err := ParseTemplate("logs/{YYYY}/{MM}/{DD}/", "UTC")
	is.NoErr(err)
	ev := time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)
	for key, ok := range map[string]bool{
		"logs/2026/10/15/a": true,  // same day
		"logs/2026/10/14/a": true,  // a day earlier: within 24h of the event
		"logs/2026/10/16/a": true,  // a day later
		"logs/2026/10/13/a": false, // earlier by more than the tolerance
		"logs/2026/10/17/a": false, // later by more than the tolerance
		"logs/2026/1/15/a":  false, // not the layout
		"other/a":           false,
	} {
		err := tm.Check(key, ev, 24*time.Hour)
		is.Equal(err == nil, ok) // key
		if !ok {
			is.True(errors.Is(err, ErrTemplateMismatch))
		}
	}
}

func TestTemplate_CheckHourlyAndZone(t *testing.T) {
	is := is.New(t)
	tm, err := ParseTemplate("x/{YYYY}{MM}{DD}/{HH}/", "America/New_York")
	is.NoErr(err)
	ev := time.Date(2026, 10, 15, 12, 30, 0, 0, time.UTC) // 08:30 in New York
	is.NoErr(tm.Check("x/20261015/08/k", ev, time.Hour))
	is.NoErr(tm.Check("x/20261015/09/k", ev, time.Hour))
	is.True(errors.Is(tm.Check("x/20261015/12/k", ev, time.Hour), ErrTemplateMismatch)) // the UTC hour
}

func TestTemplate_Prefixes(t *testing.T) {
	is := is.New(t)
	tm, err := ParseTemplate("logs/{YYYY}/{MM}/{DD}/", "UTC")
	is.NoErr(err)
	from := time.Date(2026, 10, 15, 10, 0, 0, 0, time.UTC)
	to := time.Date(2026, 10, 15, 12, 0, 0, 0, time.UTC)
	is.Equal(tm.Prefixes(from, to, 24*time.Hour), []string{"logs/2026/10/14/", "logs/2026/10/15/", "logs/2026/10/16/"})

	// calendar days across a daylight-saving change: none skipped
	ny, err := ParseTemplate("d/{YYYY}-{MM}-{DD}/", "America/New_York")
	is.NoErr(err)
	from = time.Date(2026, 11, 1, 3, 0, 0, 0, time.UTC) // Oct 31, 23:00 EDT
	to = time.Date(2026, 11, 3, 12, 0, 0, 0, time.UTC)  // Nov 3, 07:00 EST
	is.Equal(ny.Prefixes(from, to, 0), []string{"d/2026-10-31/", "d/2026-11-01/", "d/2026-11-02/", "d/2026-11-03/"})
}
