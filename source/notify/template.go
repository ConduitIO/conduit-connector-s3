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
	"fmt"
	"regexp"
	"strings"
	"time"
)

// ErrTemplateMismatch is the stable error code of a notified key whose
// template date is further from the notification's event time than
// reconcile.templateTolerance, earlier or later, or that does not match the
// template at all: reconciliation lists by the template's dates, so such an
// object, if its notification were lost, would never be listed.
var ErrTemplateMismatch = errors.New("s3.reconcile.template_mismatch")

// Template is a key layout dated by write time: static text with {YYYY},
// {MM}, {DD} and optionally {HH}, in a time zone.
type Template struct {
	raw    string
	hourly bool
	loc    *time.Location
	re     *regexp.Regexp
}

// ParseTemplate parses a reconcile.prefixTemplate (already checked by the
// configuration) in the time zone named by tz.
func ParseTemplate(raw, tz string) (*Template, error) {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, fmt.Errorf("time zone %q: %w", tz, err)
	}
	t := &Template{raw: raw, loc: loc, hourly: strings.Contains(raw, "{HH}")}
	pat := regexp.QuoteMeta(raw)
	for tok, g := range map[string]string{"YYYY": `(?P<Y>\d{4})`, "MM": `(?P<M>\d{2})`, "DD": `(?P<D>\d{2})`, "HH": `(?P<H>\d{2})`} {
		pat = strings.Replace(pat, regexp.QuoteMeta("{"+tok+"}"), g, 1)
	}
	t.re, err = regexp.Compile("^" + pat)
	if err != nil {
		return nil, err
	}
	return t, nil
}

// Date returns the time the key's template date starts at, and whether the
// key matches the template.
func (t *Template) Date(key string) (time.Time, bool) {
	m := t.re.FindStringSubmatch(key)
	if m == nil {
		return time.Time{}, false
	}
	get := func(name string) string { return m[t.re.SubexpIndex(name)] }
	layout, value := "2006-01-02", get("Y")+"-"+get("M")+"-"+get("D")
	if t.hourly {
		layout, value = "2006-01-02T15", value+"T"+get("H")
	}
	d, err := time.ParseInLocation(layout, value, t.loc)
	if err != nil {
		return time.Time{}, false
	}
	return d, true
}

func (t *Template) unit() time.Duration {
	if t.hourly {
		return time.Hour
	}
	return 24 * time.Hour
}

// Check compares a notified key's template date with the event's time: the
// key's period must contain a time within tolerance of the event, earlier
// or later. A key outside the layout fails too.
func (t *Template) Check(key string, event time.Time, tolerance time.Duration) error {
	start, ok := t.Date(key)
	if !ok {
		return fmt.Errorf("%w: a notified key under the prefix does not match reconcile.prefixTemplate, so reconciliation would never list it", ErrTemplateMismatch)
	}
	end := t.next(start)
	// distance from the event to the key's period [start, end)
	var off time.Duration
	switch {
	case event.Before(start):
		off = start.Sub(event)
	case !event.Before(end):
		off = event.Sub(end)
	}
	// Invariant 3: a key dated outside the tolerance would sit in a prefix
	// a pass does not list, earlier or later; stop rather than trust it.
	// guard: template-check-both-directions tests=TestTemplate_Check
	if off > tolerance {
		dir := "later"
		if event.Before(start) {
			dir = "earlier"
		}
		return fmt.Errorf("%w: a notified key is dated %s than its event time by more than reconcile.templateTolerance (%s); the producer does not date keys by write time", ErrTemplateMismatch, dir, tolerance)
	}
	return nil
}

// Prefixes returns the rendered prefixes a pass lists: every period from
// from - tolerance to to + tolerance, so a key dated within the tolerance of
// its write time is listed whichever side it falls on.
func (t *Template) Prefixes(from, to time.Time, tolerance time.Duration) []string {
	u := t.unit()
	// Invariant 3: the range is widened by the tolerance in both
	// directions; a late key in yesterday's prefix and a forward-dated key
	// in tomorrow's prefix are both listed.
	lo, hi := from, to
	// guard: template-range-widened tests=TestTemplate_Prefixes|TestReconcile_LateAndForwardKeys
	if tolerance > 0 {
		lo, hi = from.Add(-tolerance), to.Add(tolerance)
	}
	start := truncate(lo.In(t.loc), u)
	var out []string
	for p := start; !p.After(hi); p = t.next(p) {
		out = append(out, t.render(p))
	}
	return out
}

// next steps one period: an hour, or a calendar day (not 24 hours, which a
// daylight-saving change would make skip or repeat a day).
func (t *Template) next(p time.Time) time.Time {
	if t.hourly {
		return p.Add(time.Hour)
	}
	return p.AddDate(0, 0, 1)
}

func truncate(t time.Time, u time.Duration) time.Time {
	y, m, d := t.Date()
	if u == time.Hour {
		return time.Date(y, m, d, t.Hour(), 0, 0, 0, t.Location())
	}
	return time.Date(y, m, d, 0, 0, 0, 0, t.Location())
}

// render fills the template up to its last token and returns that prefix.
func (t *Template) render(p time.Time) string {
	s := t.raw
	s = strings.Replace(s, "{YYYY}", fmt.Sprintf("%04d", p.Year()), 1)
	s = strings.Replace(s, "{MM}", fmt.Sprintf("%02d", int(p.Month())), 1)
	s = strings.Replace(s, "{DD}", fmt.Sprintf("%02d", p.Day()), 1)
	s = strings.Replace(s, "{HH}", fmt.Sprintf("%02d", p.Hour()), 1)
	return s
}
