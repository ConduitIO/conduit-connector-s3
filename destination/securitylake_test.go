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

package destination

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/destination/format"
	"github.com/conduitio/conduit-connector-s3/destination/securitylake"
	"github.com/matryer/is"
)

const lakeAccount = "123456789012"

func lakeDest(t *testing.T, w *fakeWriter) *Destination {
	t.Helper()
	l, err := securitylake.New(securitylake.Config{Sources: map[int]securitylake.Source{3002: {Name: "okta-auth", Version: "1.0"}},
		AccountID: lakeAccount, Region: "us-west-1"})
	if err != nil {
		t.Fatal(err)
	}
	return &Destination{config: Config{Format: format.Parquet, Layout: LayoutSecurityLake}, Writer: w, lake: l}
}

// lakeRec is an OCSF 1.3.0 Authentication event as raw JSON. day is the day
// of December 2026; account "" leaves cloud out (accountId=external); class
// 0 keeps 3002.
func lakeRec(i, day int, account string, class int) opencdc.Record {
	if class == 0 {
		class = 3002
	}
	ev := map[string]any{
		"class_uid": class, "category_uid": class / 1000, "activity_id": 1, "type_uid": class*100 + 1, "severity_id": 1,
		"time":     int64(1796083200000) + int64(day-1)*86400000 + 3600000, // 2026-12-<day>T01:00:00Z
		"metadata": map[string]any{"version": "1.3.0", "uid": fmt.Sprintf("e%d", i), "product": map[string]any{"name": "p", "vendor_name": "v"}},
	}
	if account != "" {
		ev["cloud"] = map[string]any{"provider": "AWS", "account": map[string]any{"uid": account}}
	}
	b, _ := json.Marshal(ev)
	return opencdc.Record{Position: opencdc.Position(fmt.Sprintf("p%d", i)), Operation: opencdc.OperationCreate,
		Payload: opencdc.Change{After: opencdc.RawData(b)}}
}

func TestSecurityLake_WriteGroupsByClassAccountAndDay(t *testing.T) {
	is := is.New(t)
	w := &fakeWriter{}
	d := lakeDest(t, w)
	rs := []opencdc.Record{lakeRec(0, 15, lakeAccount, 0), lakeRec(1, 15, "", 0), lakeRec(2, 14, lakeAccount, 0), lakeRec(3, 15, lakeAccount, 0)}
	n, err := d.Write(context.Background(), rs)
	is.NoErr(err)
	is.Equal(n, 4)
	var dirs []string
	for _, b := range w.written {
		dirs = append(dirs, b.Dir)
		is.True(len(b.Body) > 0)
		is.Equal(b.Format.Ext(), "parquet")
	}
	is.Equal(dirs, []string{
		"ext/okta-auth/1.0/region=us-west-1/accountId=123456789012/eventDay=20261215",
		"ext/okta-auth/1.0/region=us-west-1/accountId=external/eventDay=20261215",
		"ext/okta-auth/1.0/region=us-west-1/accountId=123456789012/eventDay=20261214",
	})
}

// A refused record is nacked with its code; the records before it are
// written and acked, the ones after it are not.
func TestSecurityLake_RefusalAcksThePrefix(t *testing.T) {
	is := is.New(t)
	w := &fakeWriter{}
	d := lakeDest(t, w)
	rs := []opencdc.Record{lakeRec(0, 15, lakeAccount, 0), lakeRec(1, 15, lakeAccount, 0), lakeRec(2, 15, lakeAccount, 3001), lakeRec(3, 15, lakeAccount, 0)}
	n, err := d.Write(context.Background(), rs)
	is.Equal(n, 2)
	var re *format.RecordError
	is.True(errors.As(err, &re))
	var le *securitylake.Error
	is.True(errors.As(err, &le))
	is.Equal(le.Code, securitylake.CodeClassUnrouted)
	is.Equal(len(w.written), 1)
}

// Invariant 1: a group whose PutObject failed is not acked, and nothing after
// its first record is reported written, even records of groups written
// successfully (a duplicate on retry, never a loss).
func TestSecurityLake_FailedPutAcksNothingAfter(t *testing.T) {
	is := is.New(t)
	day14 := "ext/okta-auth/1.0/region=us-west-1/accountId=123456789012/eventDay=20261214"
	w := &fakeWriter{fail: map[string]bool{day14: true}}
	d := lakeDest(t, w)
	rs := []opencdc.Record{lakeRec(0, 15, lakeAccount, 0), lakeRec(1, 14, lakeAccount, 0), lakeRec(2, 15, lakeAccount, 0)}
	n, err := d.Write(context.Background(), rs)
	is.True(err != nil)
	is.Equal(n, 1)
}

func TestSecurityLake_ConfigValidation(t *testing.T) {
	base := func() Config {
		c := Config{Format: format.Parquet, Layout: LayoutSecurityLake, Partitioner: "none",
			SecurityLakeSources: "3002:okta-auth:1.0", SecurityLakeAccountID: lakeAccount}
		c.AWSRegion = "us-west-1"
		return c
	}
	if c := base(); c.validateSecurityLake() != nil {
		t.Fatal("valid config refused")
	}
	for name, f := range map[string]func(c *Config){
		"json":           func(c *Config) { c.Format = format.JSON },
		"typed":          func(c *Config) { c.ParquetTyped = true },
		"prefix":         func(c *Config) { c.Prefix = "x/" },
		"partitioner":    func(c *Config) { c.Partitioner = "daily" },
		"gzip":           func(c *Config) { c.Compression = "gzip" },
		"no sources":     func(c *Config) { c.SecurityLakeSources = "" },
		"bad account":    func(c *Config) { c.SecurityLakeAccountID = "1" },
		"unknown class":  func(c *Config) { c.SecurityLakeSources = "9999:a:1" },
		"region missing": func(c *Config) { c.AWSRegion = "" },
	} {
		c := base()
		f(&c)
		if err := c.validateSecurityLake(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

// A record too large for an object is refused with its code at its own
// index: the records before it are written and acked, it and the ones after
// it are nacked (the SDK's prefix contract), and no object holds it.
func TestSecurityLake_RecordTooLargeRefusedAtItsIndex(t *testing.T) {
	is := is.New(t)
	w := &fakeWriter{}
	d := lakeDest(t, w)
	small := lakeRec(0, 15, lakeAccount, 0)
	big := lakeRec(1, 15, lakeAccount, 0)
	var ev map[string]any
	is.NoErr(json.Unmarshal(big.Payload.After.Bytes(), &ev))
	// random text, so compression cannot bring it under the bound
	rng := rand.New(rand.NewSource(1))
	msg := make([]byte, 4<<20)
	for i := range msg {
		msg[i] = byte('a' + rng.Intn(26))
	}
	ev["message"] = string(msg)
	b, _ := json.Marshal(ev)
	big.Payload.After = opencdc.RawData(b)
	l, err := securitylake.New(securitylake.Config{Sources: map[int]securitylake.Source{3002: {Name: "okta-auth", Version: "1.0"}},
		AccountID: lakeAccount, Region: "us-west-1", MaxObjectBytes: 2 << 20})
	is.NoErr(err)
	d.lake = l
	rs := []opencdc.Record{small, lakeRec(2, 14, lakeAccount, 0), big, lakeRec(3, 15, lakeAccount, 0)}
	n, err := d.Write(context.Background(), rs)
	is.Equal(n, 2)
	var le *securitylake.Error
	is.True(errors.As(err, &le))
	is.Equal(le.Code, securitylake.CodeRecordTooLarge)
	var re *format.RecordError
	is.True(errors.As(err, &re))
	is.Equal(re.Index, 2)
	is.Equal(len(w.written), 2) // the two groups before it, nothing of the big record
}

// TestSecurityLake_BeforeImage: an OCSF event row has no place for a before
// image, so a record that carries one is refused at its index with
// s3.destination.before_image_unrepresentable (#1030), and written without
// it only when format.allowBeforeImageLoss accepts the loss.
func TestSecurityLake_BeforeImage(t *testing.T) {
	is := is.New(t)
	w := &fakeWriter{}
	d := lakeDest(t, w)
	rs := []opencdc.Record{lakeRec(0, 15, lakeAccount, 0), lakeRec(1, 15, lakeAccount, 0)}
	rs[1].Operation = opencdc.OperationUpdate
	rs[1].Payload.Before = rs[0].Payload.After
	n, err := d.Write(context.Background(), rs)
	is.Equal(n, 1)
	var re *format.RecordError
	is.True(errors.As(err, &re))
	is.Equal(re.Index, 1)
	is.True(strings.Contains(err.Error(), format.CodeBeforeImageUnrepresentable))

	d = lakeDest(t, &fakeWriter{})
	d.encoder.AllowBeforeImageLoss = true
	n, err = d.Write(context.Background(), rs)
	is.NoErr(err)
	is.Equal(n, 2)
}
