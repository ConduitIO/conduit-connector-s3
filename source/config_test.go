// Copyright © 2022 Meroxa, Inc.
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

package source

import (
	"errors"
	"strings"
	"testing"
	"time"

	cconfig "github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-connector-s3/config"
	"github.com/matryer/is"
)

var exampleConfig = cconfig.Config{
	"aws.accessKeyId":     "access-key-123",
	"aws.secretAccessKey": "secret-key-321",
	"aws.region":          "us-west-2",
	"aws.bucket":          "foobucket",
	"pollingPeriod":       "2s",
}

func TestParseConfig(t *testing.T) {
	is := is.New(t)
	var got Config
	err := exampleConfig.DecodeInto(&got)
	want := Config{
		Config: config.Config{
			AWSAccessKeyID:     "access-key-123",
			AWSSecretAccessKey: "secret-key-321",
			AWSRegion:          "us-west-2",
			AWSBucket:          "foobucket",
		},
		PollingPeriod: 2 * time.Second,
	}

	is.NoErr(err)
	is.Equal(want, got)
}

func TestConfig_Validate_LookbackPeriod(t *testing.T) {
	for _, tc := range []struct {
		name    string
		in      time.Duration
		wantErr bool
	}{
		{"zero is accepted (lossy, warned at Open)", 0, false},
		{"deprecated short value is accepted (warned at Open)", 10 * time.Second, false},
		{"default", 5 * time.Minute, false},
		{"above the warning threshold is accepted", 2 * time.Hour, false},
		{"exactly the maximum", MaxLookbackPeriod, false},
		{"above the maximum", MaxLookbackPeriod + time.Second, true},
		{"negative", -time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			// Static keys, so only the lookback rule is under test (no keys and
			// no operator policy is refused by the credentials check).
			c := Config{LookbackPeriod: tc.in, MaxEarlyObjects: 2048, MaxTrackedUploads: 256, MaxSettledBytesPerPoll: 1 << 26, MaxPendingUploadAge: MaxLookbackPeriod}
			c.AWSAccessKeyID, c.AWSSecretAccessKey = "id", "secret"
			err := c.Validate(t.Context())
			is.Equal(err != nil, tc.wantErr)
		})
	}
}

func TestConfig_Validate_CDCBounds(t *testing.T) {
	ok := func() Config {
		// Static keys, so the CDC bounds are what is under test (no keys and
		// no operator policy is refused by the credentials check).
		c := Config{LookbackPeriod: 5 * time.Minute, MaxEarlyObjects: 2048, MaxTrackedUploads: 256, MaxSettledBytesPerPoll: 1 << 26, MaxPendingUploadAge: 24 * time.Hour}
		c.AWSAccessKeyID, c.AWSSecretAccessKey = "id", "secret"
		return c
	}
	for _, tc := range []struct {
		name string
		mut  func(*Config)
		want string // config key named in the error; "" for valid
	}{
		{"defaults", func(*Config) {}, ""},
		{"settled-only (no early set)", func(c *Config) { c.MaxEarlyObjects = 0 }, ""},
		{"early set too large", func(c *Config) { c.MaxEarlyObjects = maxEarlyBound + 1 }, ConfigKeyMaxEarlyObjects},
		{"negative early set", func(c *Config) { c.MaxEarlyObjects = -1 }, ConfigKeyMaxEarlyObjects},
		{"tracked set too large", func(c *Config) { c.MaxTrackedUploads = maxTrackedBound + 1 }, ConfigKeyMaxTrackedUploads},
		{"zero settled budget", func(c *Config) { c.MaxSettledBytesPerPoll = 0 }, ConfigKeyMaxSettledBytesPerPoll},
		{"pending age below the lookback", func(c *Config) { c.MaxPendingUploadAge = time.Minute }, ConfigKeyMaxPendingUploadAge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			c := ok()
			tc.mut(&c)
			err := c.Validate(t.Context())
			if tc.want == "" {
				is.NoErr(err)
				return
			}
			is.True(err != nil)
			is.True(strings.Contains(err.Error(), tc.want))
		})
	}
}

// Parquet is read; combinations that cannot work are refused with the
// configuration code.
func TestConfig_Validate_Reader(t *testing.T) {
	is := is.New(t)
	c := Config{LookbackPeriod: 5 * time.Minute, MaxEarlyObjects: 2048, MaxTrackedUploads: 256, MaxSettledBytesPerPoll: 1 << 26, MaxPendingUploadAge: 24 * time.Hour}
	c.AWSAccessKeyID, c.AWSSecretAccessKey = "id", "secret"
	for _, f := range []string{"object", "jsonl", "cloudtrail", "parquet"} {
		c.ReaderFormat, c.ReaderCompression = f, "none"
		is.NoErr(c.Validate(t.Context()))
	}
	c.ReaderFormat, c.ReaderCompression = "parquet", "gzip"
	err := c.Validate(t.Context())
	is.True(errors.Is(err, ErrConfigInvalid))
	c.ReaderCompression, c.ReaderParquetMaxRowGroupBytes = "none", -1
	is.True(errors.Is(c.Validate(t.Context()), ErrConfigInvalid))
}

func notifConfig() Config {
	c := Config{LookbackPeriod: 5 * time.Minute, MaxEarlyObjects: 2048, MaxTrackedUploads: 256, MaxSettledBytesPerPoll: 1 << 26, MaxPendingUploadAge: 24 * time.Hour}
	c.AWSAccessKeyID, c.AWSSecretAccessKey = "id", "secret"
	c.Mode = ModeNotifications
	c.NotificationsQueueURL = "https://sqs.us-east-1.amazonaws.com/123456789012/q"
	c.NotificationsEnvelope = "direct"
	c.NotificationsVerifyInterval = 10 * time.Minute
	c.NotificationsRouteCheck = "verify"
	c.NotificationsReconcile = "watermark"
	c.ReconcileProducer = "other"
	c.ReconcileTemplateTimeZone = "UTC"
	c.ReconcileTemplateTolerance = 24 * time.Hour
	c.ReconcileInterval = 10 * time.Minute
	c.ReconcileMargin = 5 * time.Minute
	c.ReconcileSettle = 5 * time.Minute
	c.ReconcileMaxTracked = 16384
	c.ReconcileMaxListedObjects = 100000
	return c
}

// The refusals that guard against loss keep their own codes.
func TestConfig_Validate_Notifications(t *testing.T) {
	for _, tc := range []struct {
		name string
		mut  func(*Config)
		code error
		want string
	}{
		{"a complete configuration is accepted", func(*Config) {}, nil, ""},
		{"no queue", func(c *Config) { c.NotificationsQueueURL = "" }, ErrConfigInvalid, "queueURL"},
		{"envelope never guessed", func(c *Config) { c.NotificationsEnvelope = "" }, ErrConfigInvalid, "never guessed"},
		{"unknown envelope", func(c *Config) { c.NotificationsEnvelope = "kinesis" }, ErrConfigInvalid, "envelope"},
		{"reconcile off without the opt-in", func(c *Config) { c.NotificationsReconcile = "none" }, ErrConfigInvalid, "allowUnreconciled"},
		{"reconcile off with the opt-in", func(c *Config) {
			c.NotificationsReconcile, c.NotificationsAllowUnreconciled = "none", true
		}, nil, ""},
		{"route check skipped without reconciliation", func(c *Config) {
			c.NotificationsReconcile, c.NotificationsAllowUnreconciled, c.NotificationsRouteCheck = "none", true, "skip"
		}, ErrConfigInvalid, "routeCheck skip requires reconciliation"},
		{"no producer", func(c *Config) { c.ReconcileProducer = "" }, ErrConfigInvalid, "reconcile.producer is required"},
		{"cloudtrail unverified", func(c *Config) { c.ReconcileProducer = "cloudtrail" }, ErrProducerUnverified, "not been verified"},
		{"vpc flow logs unverified", func(c *Config) { c.ReconcileProducer = "vpc-flow-logs" }, ErrProducerUnverified, "not been verified"},
		{"logpush unverified", func(c *Config) { c.ReconcileProducer = "logpush" }, ErrProducerUnverified, "not been verified"},
		{"template with other", func(c *Config) { c.ReconcilePrefixTemplate = "logs/{YYYY}/{MM}/{DD}/" }, ErrConfigInvalid, "only allowed for a declared write-time producer"},
		{"bad time zone", func(c *Config) { c.ReconcileTemplateTimeZone = "Mars/Olympus" }, ErrConfigInvalid, "time zone"},
		{"tracked over the format limit", func(c *Config) { c.ReconcileMaxTracked = 65537 }, ErrConfigInvalid, "maxTracked"},
		{"listing bound zero", func(c *Config) { c.ReconcileMaxListedObjects = 0 }, ErrConfigInvalid, "maxListedObjects"},
		{"listing bound over the cap", func(c *Config) { c.ReconcileMaxListedObjects = maxListedBound + 1 }, ErrConfigInvalid, "maxListedObjects"},
		{"zero tolerance", func(c *Config) { c.ReconcileTemplateTolerance = 0 }, ErrConfigInvalid, "templateTolerance"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			c := notifConfig()
			tc.mut(&c)
			err := c.Validate(t.Context())
			if tc.code == nil {
				is.NoErr(err)
				return
			}
			is.True(errors.Is(err, tc.code))
			is.True(strings.Contains(err.Error(), tc.want))
		})
	}
	t.Run("listing mode ignores the notification settings", func(t *testing.T) {
		is := is.New(t)
		c := notifConfig()
		c.Mode, c.NotificationsReconcile = ModeListing, "none"
		is.NoErr(c.Validate(t.Context()))
	})
}

func TestCheckPrefixTemplate(t *testing.T) {
	is := is.New(t)
	for tmpl, ok := range map[string]bool{
		"AWSLogs/123/CloudTrail/us-east-1/{YYYY}/{MM}/{DD}/": true,
		"x/{YYYY}/{MM}/{DD}/{HH}/":                           true,
		"x/{YYYY}-{MM}-{DD}":                                 true,
		"x/{MM}/{YYYY}/{DD}/":                                false,
		"x/{YYYY}/{MM}/":                                     false,
		"x/{YYYY}/{MM}/{DD}/{mm}/":                           false,
		"x/{YYYY}/{MM}/{DD":                                  false,
		"x/YYYY}/{MM}/{DD}":                                  false,
		"x/{YYYY}/{YYYY}/{MM}/{DD}":                          false,
	} {
		is.Equal(checkPrefixTemplate(tmpl) == nil, ok)
	}
}
