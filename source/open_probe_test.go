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

package source_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	s3Conn "github.com/conduitio/conduit-connector-s3"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/conduitio/conduit-connector-s3/source"
	"github.com/conduitio/conduit-connector-s3/source/iterator"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/rs/zerolog"
)

// probeStore answers HeadBucket and the two listings Open probes; versions
// and uploads return the configured status and S3 error code.
type probeStore struct {
	versionsStatus int
	versionsCode   string
	uploadsStatus  int
	uploadsCode    string
	// versioning is the Status GetBucketVersioning answers: "" means the
	// default, Enabled; "none" answers an empty configuration (never enabled).
	versioning       string
	versioningStatus int
	versioningCode   string
	// suspended and denied switch the answer while the source runs.
	suspended atomic.Bool
	denied    atomic.Bool
}

func (p *probeStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	w.Header().Set("Content-Type", "application/xml")
	q := r.URL.Query()
	fail := func(status int, code string) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `<?xml version="1.0"?><Error><Code>`+code+`</Code><Message>injected</Message></Error>`)
	}
	switch {
	case r.Method == http.MethodHead:
		w.WriteHeader(http.StatusOK)
	case q.Has("versioning"):
		if p.denied.Load() {
			fail(403, "AccessDenied")
			return
		}
		if p.versioningStatus != 0 {
			fail(p.versioningStatus, p.versioningCode)
			return
		}
		status := p.versioning
		if p.suspended.Load() {
			status = "Suspended"
		}
		switch status {
		case "":
			status = "Enabled"
		case "none":
			status = ""
		}
		body := `<?xml version="1.0"?><VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">`
		if status != "" {
			body += `<Status>` + status + `</Status>`
		}
		_, _ = io.WriteString(w, body+`</VersioningConfiguration>`)
	case q.Has("versions"):
		if p.versionsStatus != 0 {
			fail(p.versionsStatus, p.versionsCode)
			return
		}
		_, _ = io.WriteString(w, `<?xml version="1.0"?><ListVersionsResult><IsTruncated>false</IsTruncated></ListVersionsResult>`)
	case q.Has("uploads"):
		if p.uploadsStatus != 0 {
			fail(p.uploadsStatus, p.uploadsCode)
			return
		}
		_, _ = io.WriteString(w, `<?xml version="1.0"?><ListMultipartUploadsResult><Bucket>b</Bucket><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>`)
	default:
		w.WriteHeader(http.StatusOK)
	}
}

func openAgainst(t *testing.T, store http.Handler, extra map[string]string) (string, error) {
	t.Helper()
	srv := httptest.NewServer(store)
	t.Cleanup(srv.Close)
	t.Setenv("AWS_ENDPOINT_URL", "")
	var logs bytes.Buffer
	l := zerolog.New(&logs)
	ctx := l.WithContext(context.Background())
	cfg := map[string]string{
		config.ConfigKeyAWSAccessKeyID:       "fake",
		config.ConfigKeyAWSSecretAccessKey:   "fake",
		config.ConfigKeyAWSRegion:            "us-east-1",
		config.ConfigKeyAWSBucket:            "probe-bucket",
		config.ConfigKeyAWSEndpoint:          srv.URL,
		config.ConfigKeyAWSPathStyle:         "true",
		"sdk.schema.extract.key.enabled":     "false",
		"sdk.schema.extract.payload.enabled": "false",
		// These tests probe the listing-mode checks after the lossy-listing
		// refusal; TestOpen_ListingLossy covers the refusal itself.
		source.ConfigKeyAllowLossyListing: "true",
	}
	for k, v := range extra {
		cfg[k] = v
	}
	s := &source.Source{}
	if err := sdk.Util.ParseConfig(ctx, cfg, s.Config(), s3Conn.Connector.NewSpecification().SourceParams); err != nil {
		t.Fatalf("parse config: %v", err)
	}
	err := s.Open(ctx, nil)
	t.Cleanup(func() { _ = s.Teardown(ctx) })
	return logs.String(), err
}

func TestOpen_Probes(t *testing.T) {
	t.Run("defaults pass", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{}, nil)
		is.NoErr(err)
	})
	t.Run("versions listing not implemented: unsupported store", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{versionsStatus: 501, versionsCode: "NotImplemented"}, nil)
		is.True(errors.Is(err, source.ErrStoreUnsupported))
	})
	t.Run("versions listing denied names the permission", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{versionsStatus: 403, versionsCode: "AccessDenied"}, nil)
		is.True(err != nil && strings.Contains(err.Error(), "s3:ListBucketVersions"))
	})
	t.Run("uploads listing denied fails Open with the code and both fixes", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{uploadsStatus: 403, uploadsCode: "AccessDenied"}, nil)
		is.True(errors.Is(err, iterator.ErrMultipartListingDenied))
		is.True(strings.Contains(err.Error(), "s3:ListBucketMultipartUploads"))
		is.True(strings.Contains(err.Error(), source.ConfigKeyMultipartHold))
	})
	t.Run("opt-out skips the uploads probe and warns", func(t *testing.T) {
		is := is.New(t)
		logs, err := openAgainst(t, &probeStore{uploadsStatus: 403, uploadsCode: "AccessDenied"}, map[string]string{source.ConfigKeyMultipartHold: "false", source.ConfigKeyAllowMissedUploads: "true"})
		is.NoErr(err)
		is.True(strings.Contains(logs, "s3.source.multipart_hold_disabled"))
	})
	t.Run("S3 Express directory bucket is rejected", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{}, map[string]string{config.ConfigKeyAWSBucket: "data--usw2-az1--x-s3"})
		is.True(errors.Is(err, source.ErrStoreUnsupported))
	})
	t.Run("short lookback warns", func(t *testing.T) {
		is := is.New(t)
		logs, err := openAgainst(t, &probeStore{}, map[string]string{source.ConfigKeyLookbackPeriod: "10s"})
		is.NoErr(err)
		is.True(strings.Contains(logs, "s3.source.lookback_short"))
		// 0 is no longer a warning of its own: it needs cdc.allowLossyListing
		// (set by openAgainst), whose error-level line names it.
		logs, err = openAgainst(t, &probeStore{}, map[string]string{source.ConfigKeyLookbackPeriod: "0s"})
		is.NoErr(err)
		is.True(strings.Contains(logs, `"level":"error"`))
		is.True(strings.Contains(logs, "lookbackPeriod 0"))
		logs, err = openAgainst(t, &probeStore{}, map[string]string{source.ConfigKeyLookbackPeriod: "30s"})
		is.NoErr(err)
		is.True(!strings.Contains(logs, "s3.source.lookback_short"))
	})
}

// Every source runs change capture after its snapshot, and change capture on
// a bucket without versioning never reports a delete and reports an overwrite
// as a create (Invariant 6), so Open refuses such a bucket with a stable code,
// unless cdc.allowUnversionedBucket says so.
func TestOpen_Versioning(t *testing.T) {
	t.Run("enabled passes", func(t *testing.T) {
		is := is.New(t)
		logs, err := openAgainst(t, &probeStore{versioning: "Enabled"}, nil)
		is.NoErr(err)
		is.True(!strings.Contains(logs, "s3.source.unversioned_bucket_allowed"))
	})
	for _, state := range []string{"none", "Suspended"} {
		t.Run(state+" is refused with the code and both fixes", func(t *testing.T) {
			is := is.New(t)
			_, err := openAgainst(t, &probeStore{versioning: state}, nil)
			is.True(errors.Is(err, source.ErrBucketUnversioned))
			is.True(strings.Contains(err.Error(), source.ConfigKeyAllowUnversionedBucket))
			is.True(strings.Contains(err.Error(), "enable versioning"))
		})
		t.Run(state+" with the opt-in opens and warns", func(t *testing.T) {
			is := is.New(t)
			logs, err := openAgainst(t, &probeStore{versioning: state}, map[string]string{source.ConfigKeyAllowUnversionedBucket: "true"})
			is.NoErr(err)
			is.True(strings.Contains(logs, "s3.source.unversioned_bucket_allowed"))
		})
	}
	t.Run("denied fails closed and names the permission", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{versioningStatus: 403, versioningCode: "AccessDenied"}, nil)
		is.True(errors.Is(err, source.ErrVersioningUnverifiable))
		is.True(strings.Contains(err.Error(), "s3:GetBucketVersioning"))
		is.True(strings.Contains(err.Error(), source.ConfigKeyAllowUnversionedBucket))
	})
	t.Run("denied with the opt-in opens and warns", func(t *testing.T) {
		is := is.New(t)
		logs, err := openAgainst(t, &probeStore{versioningStatus: 403, versioningCode: "AccessDenied"}, map[string]string{source.ConfigKeyAllowUnversionedBucket: "true"})
		is.NoErr(err)
		is.True(strings.Contains(logs, "s3.source.versioning_unverified"))
	})
	t.Run("a store that cannot answer fails closed", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{versioningStatus: 501, versioningCode: "NotImplemented"}, nil)
		is.True(errors.Is(err, source.ErrVersioningUnverifiable))
	})
}

// cdc.multipartHold=false makes every multipart upload longer than
// lookbackPeriod silently missed, so Open refuses it unless
// cdc.allowMissedUploads accepts the loss.
// TestOpen_ListingLossy: listing mode (the default) misses change events with
// no error (limits b, c, e, f), so Open refuses it unless
// cdc.allowLossyListing is set, and with it logs one error-level line naming
// the limits. The refusal comes before any request to the store.
func TestOpen_ListingLossy(t *testing.T) {
	t.Run("refused without the opt-in, before any request", func(t *testing.T) {
		is := is.New(t)
		store := &countingStore{}
		_, err := openAgainst(t, store, map[string]string{source.ConfigKeyAllowLossyListing: "false"})
		is.True(errors.Is(err, source.ErrListingLossy))
		for _, want := range []string{"(b)", "(c)", "(e)", "(f)", "mode: notifications", source.ConfigKeyAllowLossyListing, "#1183"} {
			is.True(strings.Contains(err.Error(), want))
		}
		is.Equal(store.requests.Load(), int32(0)) // refused before talking to the store
	})
	t.Run("lookbackPeriod 0 is refused too", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{}, map[string]string{source.ConfigKeyAllowLossyListing: "false", source.ConfigKeyLookbackPeriod: "0s"})
		is.True(errors.Is(err, source.ErrListingLossy))
		is.True(strings.Contains(err.Error(), "lookbackPeriod 0"))
	})
	t.Run("opt-in opens and logs the limits at error level", func(t *testing.T) {
		is := is.New(t)
		logs, err := openAgainst(t, &probeStore{}, map[string]string{source.ConfigKeyAllowLossyListing: "true"})
		is.NoErr(err)
		var line string
		for _, l := range strings.Split(logs, "\n") {
			if strings.Contains(l, `"code":"s3.source.listing_lossy"`) {
				is.Equal(line, "") // exactly one line
				line = l
			}
		}
		is.True(strings.Contains(line, `"level":"error"`))
		for _, want := range []string{"(b)", "(c)", "(e)", "(f)", "mode: notifications"} {
			is.True(strings.Contains(line, want))
		}
	})
	t.Run("notification mode is not refused", func(t *testing.T) {
		is := is.New(t)
		_, err := openAgainst(t, &probeStore{}, map[string]string{
			source.ConfigKeyAllowLossyListing: "false",
			source.ConfigKeyMode:              source.ModeNotifications,
			"notifications.queueURL":          "https://sqs.us-east-1.amazonaws.com/123456789012/q",
			"notifications.envelope":          "direct",
			"reconcile.producer":              "other",
		})
		// It fails later (the fake store is no SQS queue), but not on the
		// lossy-listing refusal.
		is.True(err != nil)
		is.True(!errors.Is(err, source.ErrListingLossy))
	})
}

// countingStore counts the requests it gets and answers like probeStore.
type countingStore struct {
	probeStore
	requests atomic.Int32
}

func (c *countingStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.requests.Add(1)
	c.probeStore.ServeHTTP(w, r)
}

func TestOpen_MultipartHoldOff(t *testing.T) {
	is := is.New(t)
	_, err := openAgainst(t, &probeStore{}, map[string]string{source.ConfigKeyMultipartHold: "false"})
	is.True(errors.Is(err, source.ErrMultipartHoldDisabled))
	is.True(strings.Contains(err.Error(), source.ConfigKeyAllowMissedUploads))
	logs, err := openAgainst(t, &probeStore{}, map[string]string{source.ConfigKeyMultipartHold: "false", source.ConfigKeyAllowMissedUploads: "true"})
	is.NoErr(err)
	is.True(strings.Contains(logs, "s3.source.multipart_hold_disabled"))
}

// Versioning suspended (or its state unreadable) after Open stops the source
// at the next poll, with the same codes as Open.
func TestSource_VersioningSuspendedWhileRunning(t *testing.T) {
	run := func(t *testing.T, store *probeStore, flip func(), extra map[string]string) error {
		t.Helper()
		cfg := map[string]string{source.ConfigKeyPollingPeriod: "50ms", source.ConfigKeyAllowLossyListing: "true"}
		for k, v := range extra {
			cfg[k] = v
		}
		srv := httptest.NewServer(store)
		t.Cleanup(srv.Close)
		t.Setenv("AWS_ENDPOINT_URL", "")
		l := zerolog.Nop()
		ctx := l.WithContext(context.Background())
		cfg[config.ConfigKeyAWSAccessKeyID], cfg[config.ConfigKeyAWSSecretAccessKey] = "fake", "fake"
		cfg[config.ConfigKeyAWSRegion], cfg[config.ConfigKeyAWSBucket] = "us-east-1", "probe-bucket"
		cfg[config.ConfigKeyAWSEndpoint], cfg[config.ConfigKeyAWSPathStyle] = srv.URL, "true"
		cfg["sdk.schema.extract.key.enabled"], cfg["sdk.schema.extract.payload.enabled"] = "false", "false"
		s := &source.Source{}
		if err := sdk.Util.ParseConfig(ctx, cfg, s.Config(), s3Conn.Connector.NewSpecification().SourceParams); err != nil {
			t.Fatal(err)
		}
		if err := s.Open(ctx, nil); err != nil {
			t.Fatalf("open: %v", err)
		}
		t.Cleanup(func() { _ = s.Teardown(ctx) })
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) { // the snapshot is empty; CDC polls
			if _, err := s.Read(ctx); err != nil && !errors.Is(err, sdk.ErrBackoffRetry) {
				t.Fatalf("stopped before the flip: %v", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
		flip()
		deadline = time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := s.Read(ctx); err != nil && !errors.Is(err, sdk.ErrBackoffRetry) {
				return err
			}
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}
	t.Run("suspended stops with bucket_unversioned", func(t *testing.T) {
		is := is.New(t)
		store := &probeStore{}
		err := run(t, store, func() { store.suspended.Store(true) }, nil)
		is.True(errors.Is(err, source.ErrBucketUnversioned))
	})
	t.Run("denied stops with versioning_unverifiable", func(t *testing.T) {
		is := is.New(t)
		store := &probeStore{}
		err := run(t, store, func() { store.denied.Store(true) }, nil)
		is.True(errors.Is(err, source.ErrVersioningUnverifiable))
	})
	t.Run("the opt-in keeps running", func(t *testing.T) {
		is := is.New(t)
		store := &probeStore{}
		err := run(t, store, func() { store.suspended.Store(true) }, map[string]string{source.ConfigKeyAllowUnversionedBucket: "true"})
		is.NoErr(err)
	})
}
