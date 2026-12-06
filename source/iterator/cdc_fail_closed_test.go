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
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
)

func stepOnce(d *driver) ([]opencdc.Record, error) {
	var got []opencdc.Record
	err := d.it.step(context.Background(), func(r opencdc.Record) error {
		got = append(got, r)
		return nil
	})
	return got, err
}

// An upload that is already older than maxPendingUploadAge when the source
// first sees it, and shares its second with nothing, cannot be tracked. The
// source stops with ErrUploadPastMaxAge, naming the config paths and the fixes,
// and emits nothing for the failed poll.
func TestCDC_StaleUploadFailsClosed(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(tNow, false)
	d := newDriver(t, m, CDCConfig{MaxPendingUploadAge: 30 * time.Minute}, startState(m))
	m.startUpload("lone")
	m.put("other", 0)
	m.advance(40 * time.Minute)
	before := d.it.State()
	got, err := stepOnce(d)
	is.True(errors.Is(err, ErrUploadPastMaxAge))
	for _, want := range []string{"cdc.maxPendingUploadAge", "cdc.allowMissedUploads", "AbortIncompleteMultipartUpload"} {
		is.True(strings.Contains(err.Error(), want))
	}
	is.True(!strings.Contains(err.Error(), "lone")) // the key never reaches an error
	is.Equal(len(got), 0)
	is.Equal(d.it.State().S, before.S) // nothing moved
}

// An upload that was held (R is full) and then reaches maxPendingUploadAge
// stops the source instead of being released. The objects stay deliverable:
// the cut was held below the upload the whole time, so when the operator lets
// the upload complete, its object is delivered above S, exactly once.
func TestCDC_StaleUploadFailsClosed_HeldUploadReachesMaxAge(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(tNow, false)
	d := newDriver(t, m, CDCConfig{MaxTrackedUploads: 1, MaxPendingUploadAge: 30 * time.Minute}, startState(m))
	u1 := m.startUpload("tracked")
	m.advance(time.Millisecond)
	u2 := m.startUpload("held") // does not fit R: holds the cut
	for i := 0; i < 28; i++ {
		m.advance(time.Minute)
		d.poll()
	}
	heldS := d.it.State().S.Time
	is.True(heldS.Before(u2.initiated))
	m.advance(5 * time.Minute) // u2 is past maxPendingUploadAge
	_, err := stepOnce(d)
	is.True(errors.Is(err, ErrUploadPastMaxAge))
	is.Equal(d.it.State().S.Time, heldS) // S did not pass the upload

	// The operator lets the uploads complete (an abort would drop them): a
	// fresh iterator from the last state delivers both objects once.
	m.complete(u1)
	m.complete(u2)
	for i := 0; i < 8; i++ {
		m.advance(time.Minute)
		d.poll()
	}
	all := d.finish()
	is.Equal(countKey(all, "tracked"), 1)
	is.Equal(countKey(all, "held"), 1)
}

// Aborting the upload is the other way out: the source goes on.
func TestCDC_StaleUploadFailsClosed_AbortClearsTheStop(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(tNow, false)
	d := newDriver(t, m, CDCConfig{MaxPendingUploadAge: 30 * time.Minute}, startState(m))
	u := m.startUpload("lone")
	m.advance(40 * time.Minute)
	_, err := stepOnce(d)
	is.True(errors.Is(err, ErrUploadPastMaxAge))
	m.abort(u)
	m.put("after", 0)
	m.advance(time.Minute)
	d.poll()
	m.advance(10 * time.Minute)
	d.poll()
	is.Equal(countKey(d.finish(), "after"), 1)
}

// cdc.allowMissedUploads restores skip-and-continue for the held case, with
// the error-level log, and S passes the released upload.
func TestCDC_StaleUploadAllowedWithTheOptIn_HeldUploadReleased(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(tNow, false)
	d := newDriver(t, m, CDCConfig{MaxTrackedUploads: 1, MaxPendingUploadAge: 30 * time.Minute, AllowMissedUploads: true}, startState(m))
	var buf bytes.Buffer
	log := zerolog.New(&buf)
	d.it = newCDCIterator(d.cfg, m.client(), startState(m), &log)
	m.startUpload("tracked")
	u2 := m.startUpload("held")
	// Two polls only: the iterator samples its multipart logs to 3 a minute.
	for i := 0; i < 2; i++ {
		m.advance(16 * time.Minute)
		d.poll()
	}
	is.True(d.it.State().S.Time.After(u2.initiated)) // released
	out := buf.String()
	is.True(strings.Contains(out, `"level":"error"`) && strings.Contains(out, "s3.source.stale_upload_ignored"))
}

// The versioning check runs before every poll; its error stops the iterator
// before anything is listed or emitted.
func TestCDC_VersioningRecheckStopsThePoll(t *testing.T) {
	is := is.New(t)
	m := newAWSModel(tNow, false)
	calls := 0
	boom := errors.New("s3.source.bucket_unversioned")
	cfg := CDCConfig{CheckVersioning: func(context.Context) error {
		calls++
		if calls > 2 {
			return boom
		}
		return nil
	}}
	d := newDriver(t, m, cfg, startState(m))
	m.put("a", 0)
	m.advance(time.Minute)
	d.poll()
	d.poll()
	m.put("b", 0)
	before := m.versionCalls[""]
	got, err := stepOnce(d)
	is.True(errors.Is(err, boom))
	is.Equal(len(got), 0)
	is.Equal(m.versionCalls[""], before) // no listing was made
}
