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
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/matryer/is"
)

const testRoleARN = "arn:aws:iam::123456789012:role/AmazonSecurityLake-Provider-test-us-west-1"

func TestCheckAssumeRole(t *testing.T) {
	static := ClientParams{AccessKeyID: "AKIDBASE", SecretAccessKey: "secret"}
	with := func(p ClientParams, arn, ext string) ClientParams {
		p.RoleARN, p.ExternalID = arn, ext
		return p
	}
	cases := []struct {
		name string
		p    ClientParams
		ok   bool
	}{
		{"no role", static, true},
		{"role with static keys", with(static, testRoleARN, "ext-1"), true},
		{"role without external id", with(static, testRoleARN, ""), true},
		{"gov partition", with(static, "arn:aws-us-gov:iam::123456789012:role/r", ""), true},
		{"role with ambient credentials", with(ClientParams{}, testRoleARN, "ext-1"), false},
		{"external id without role", with(static, "", "ext-1"), false},
		{"not a role arn", with(static, "arn:aws:iam::123456789012:user/u", ""), false},
		{"short account", with(static, "arn:aws:iam::1234:role/r", ""), false},
		{"external id too long", with(static, testRoleARN, strings.Repeat("x", 1225)), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			is := is.New(t)
			err := checkAssumeRole(tc.p)
			if tc.ok {
				is.NoErr(err)
				return
			}
			is.True(errors.Is(err, ErrInvalidParameterValue))
		})
	}
}

// fakeSTS answers AssumeRole like STS (query protocol) and S3 requests with
// an empty 200, recording what it saw.
type fakeSTS struct {
	mu     sync.Mutex
	refuse bool
	// refuseFrom refuses the AssumeRole calls from this one on (1-based);
	// 0 never.
	refuseFrom int
	expires    time.Duration
	calls      int
	form       url.Values
	s3Auth     []string
}

func (f *fakeSTS) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	form, _ := url.ParseQuery(string(body))
	f.mu.Lock()
	defer f.mu.Unlock()
	if form.Get("Action") != "AssumeRole" {
		f.s3Auth = append(f.s3Auth, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>b</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>`)
		return
	}
	f.calls++
	f.form = form
	w.Header().Set("Content-Type", "text/xml")
	if f.refuse || (f.refuseFrom > 0 && f.calls >= f.refuseFrom) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `<ErrorResponse><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>not authorized to perform sts:AssumeRole</Message></Error><RequestId>r</RequestId></ErrorResponse>`)
		return
	}
	exp := time.Now().Add(f.expires).UTC().Format(time.RFC3339)
	_, _ = fmt.Fprintf(w, `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials><AccessKeyId>ASIAROLE%d</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>%s</Expiration></Credentials><AssumedRoleUser><Arn>%s/conduit</Arn><AssumedRoleId>AROA:conduit</AssumedRoleId></AssumedRoleUser></AssumeRoleResult></AssumeRoleResponse>`, f.calls, exp, testRoleARN)
}

func assumeParams(endpoint string) ClientParams {
	return ClientParams{
		AccessKeyID: "AKIDBASE", SecretAccessKey: "secret",
		Region: "us-west-1", Bucket: "b", Endpoint: endpoint, PathStyle: true,
		RoleARN: testRoleARN, ExternalID: "ext-1",
	}
}

func TestNewS3Client_AssumeRole(t *testing.T) {
	ctx := context.Background()

	t.Run("refused role stops Open", func(t *testing.T) {
		is := is.New(t)
		f := &fakeSTS{refuse: true}
		srv := httptest.NewServer(f)
		defer srv.Close()
		_, _, err := NewS3Client(ctx, assumeParams(srv.URL), PurposeOpen)
		is.True(errors.Is(err, ErrAssumeRoleFailed))
		is.Equal(f.calls, 1)
	})

	t.Run("validate does not call STS", func(t *testing.T) {
		is := is.New(t)
		f := &fakeSTS{refuse: true}
		srv := httptest.NewServer(f)
		defer srv.Close()
		_, _, err := NewS3Client(ctx, assumeParams(srv.URL), PurposeValidate)
		is.NoErr(err)
		is.Equal(f.calls, 0)
	})

	t.Run("S3 requests are signed with the role", func(t *testing.T) {
		is := is.New(t)
		f := &fakeSTS{expires: time.Hour}
		srv := httptest.NewServer(f)
		defer srv.Close()
		client, auth, err := NewS3Client(ctx, assumeParams(srv.URL), PurposeOpen)
		is.NoErr(err)
		is.True(!auth.Ambient())
		is.Equal(f.calls, 1)
		is.Equal(f.form.Get("RoleArn"), testRoleARN)
		is.Equal(f.form.Get("ExternalId"), "ext-1")
		is.Equal(f.form.Get("RoleSessionName"), assumeRoleSessionName)

		_, err = client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: strPtr("b")})
		is.NoErr(err)
		is.Equal(len(f.s3Auth), 1)
		is.True(strings.Contains(f.s3Auth[0], "Credential=ASIAROLE1/"))
		is.Equal(f.calls, 1) // cached
	})

	t.Run("credentials refresh before they expire", func(t *testing.T) {
		is := is.New(t)
		// Inside the refresh window: every use assumes the role again.
		f := &fakeSTS{expires: assumeRoleRefreshWindow - time.Minute}
		srv := httptest.NewServer(f)
		defer srv.Close()
		client, _, err := NewS3Client(ctx, assumeParams(srv.URL), PurposeOpen)
		is.NoErr(err)
		_, err = client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: strPtr("b")})
		is.NoErr(err)
		is.Equal(f.calls, 2)
		is.True(strings.Contains(f.s3Auth[0], "Credential=ASIAROLE2/"))
	})

	t.Run("refresh refused mid-run carries the code", func(t *testing.T) {
		is := is.New(t)
		// Inside the refresh window, so the first S3 call assumes again;
		// STS refuses that second assume (role deleted after Open).
		f := &fakeSTS{expires: assumeRoleRefreshWindow - time.Minute, refuseFrom: 2}
		srv := httptest.NewServer(f)
		defer srv.Close()
		client, _, err := NewS3Client(ctx, assumeParams(srv.URL), PurposeOpen)
		is.NoErr(err)
		_, err = client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: strPtr("b")})
		is.True(err != nil)
		is.True(errors.Is(err, ErrAssumeRoleFailed))
		is.Equal(f.calls, 2)
		is.Equal(len(f.s3Auth), 0) // nothing reached S3 unsigned or with stale keys
	})

	t.Run("notification clients use the role", func(t *testing.T) {
		is := is.New(t)
		f := &fakeSTS{expires: time.Hour}
		srv := httptest.NewServer(f)
		defer srv.Close()
		cfg, err := AWSConfig(ctx, assumeParams(srv.URL))
		is.NoErr(err)
		creds, err := cfg.Credentials.Retrieve(ctx)
		is.NoErr(err)
		is.Equal(creds.AccessKeyID, "ASIAROLE1")
	})
}

func strPtr(s string) *string { return &s }
