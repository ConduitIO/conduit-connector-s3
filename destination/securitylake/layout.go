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

package securitylake

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/destination/format/typedparquet"
	"github.com/conduitio/conduit-processor-ocsf-validate/ocsf"
)

// Stable error codes of the layout. Codes are API: never renamed or reused.
const (
	CodeSchemaMissing      = "securitylake.schema_missing"
	CodeSchemaMismatch     = "securitylake.schema_mismatch"
	CodeClassUnrouted      = "securitylake.class_unrouted"
	CodeTimeMissing        = "securitylake.time_missing"
	CodeVersionUnsupported = "securitylake.ocsf_version_unsupported"
	CodeAccountMismatch    = "securitylake.account_mismatch"
	CodeRecordTooLarge     = "securitylake.record_too_large"
)

// OCSFVersion is the only OCSF version the layout writes: Security Lake takes
// 1.3 and earlier (design P5), and 1.3.0 is the version built into ocsf.
const OCSFVersion = ocsf.Version130

// AccountExternal is the accountId of a record with no cloud.account.uid, as
// AWS advises for data from outside AWS.
const AccountExternal = "external"

// MaxObjectBytes is the largest object the layout writes. Security Lake takes
// row groups up to 256 MB, but arch-v2 bounds a flush's acks to one minute
// (destinationStallTimeout), and a 256 MB typed OCSF object took about 32 s to
// encode and 3 s to put on a fast machine, against 6.4 s for 64 MiB (#3807,
// section 2b). A larger group of records is split.
const MaxObjectBytes = 64 << 20

// Error is a record the layout refuses. It never contains a value.
type Error struct {
	Code string
	Rule string
	// Row is the index, in the rows given to Encode, of the record a
	// CodeRecordTooLarge refusal is about.
	Row int
}

func (e *Error) Error() string { return e.Code + ": " + e.Rule }

func refuse(code, format string, args ...any) *Error {
	return &Error{Code: code, Rule: fmt.Sprintf(format, args...)}
}

// Source is one configured custom source.
type Source struct {
	Name    string
	Version string
}

// Config is the layout's configuration.
type Config struct {
	// Sources routes class_uid to its custom source.
	Sources   map[int]Source
	AccountID string
	Region    string
	// MaxObjectBytes overrides MaxObjectBytes (tests); 0 is the default.
	MaxObjectBytes int
}

var (
	nameRe    = regexp.MustCompile(`^[A-Za-z0-9_.\-]{1,64}$`)
	accountRe = regexp.MustCompile(`^[0-9]{12}$`)
	regionRe  = regexp.MustCompile(`^[a-z]{2}(-[a-z]+)+-[0-9]$`)
)

// ParseSources parses securityLake.sources: comma-separated
// <class_uid>:<sourceName>:<sourceVersion> entries.
func ParseSources(s string) (map[int]Source, error) {
	out := map[int]Source{}
	names := map[string]int{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		f := strings.Split(part, ":")
		if len(f) != 3 {
			return nil, fmt.Errorf("entry %q is not <class_uid>:<sourceName>:<sourceVersion>", part)
		}
		uid, err := strconv.Atoi(f[0])
		if err != nil || uid <= 0 {
			return nil, fmt.Errorf("entry %q: class_uid %q is not a positive integer", part, f[0])
		}
		if !nameRe.MatchString(f[1]) || !nameRe.MatchString(f[2]) {
			return nil, fmt.Errorf("entry %q: source name and version may hold only letters, digits, '_', '-' and '.' (1 to 64)", part)
		}
		if _, dup := out[uid]; dup {
			return nil, fmt.Errorf("class_uid %d is routed twice", uid)
		}
		key := f[1] + "/" + f[2]
		if other, dup := names[key]; dup {
			// One OCSF class per custom source (design P4; Security Lake
			// would merge both into one table, #3807 SL6).
			return nil, fmt.Errorf("custom source %s version %s is configured for class %d and class %d; a custom source holds one class", f[1], f[2], other, uid)
		}
		names[key] = uid
		out[uid] = Source{Name: f[1], Version: f[2]}
	}
	if len(out) == 0 {
		return nil, errors.New("no custom source is configured")
	}
	return out, nil
}

// Validate checks the configuration against the built-in schema.
func (c Config) Validate() error {
	if !accountRe.MatchString(c.AccountID) {
		return errors.New("the account id must be 12 digits")
	}
	if !regionRe.MatchString(c.Region) {
		return fmt.Errorf("%q is not an AWS region name", c.Region)
	}
	s, err := ocsf.Load(OCSFVersion)
	if err != nil {
		return err
	}
	for uid := range c.Sources {
		if _, ok := s.Class(uid); !ok {
			return fmt.Errorf("class_uid %d is not a class of OCSF %s", uid, OCSFVersion)
		}
	}
	return nil
}

// Layout routes, checks and encodes records. It is safe for one goroutine.
type Layout struct {
	cfg     Config
	schema  *ocsf.Schema
	mu      sync.Mutex
	classes map[int]*classCols
}

type classCols struct {
	cols  *typedparquet.Columns
	arrow *arrow.Schema
	class *ocsf.Class
}

// New returns a layout for a validated configuration.
func New(cfg Config) (*Layout, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	s, err := ocsf.Load(OCSFVersion)
	if err != nil {
		return nil, err
	}
	return &Layout{cfg: cfg, schema: s, classes: map[int]*classCols{}}, nil
}

// Routed is a record accepted by the layout.
type Routed struct {
	Class int
	// Dir is the object's directory: ext/<source>/<sourceVersion>/region=<r>/accountId=<a>/eventDay=<YYYYMMDD>.
	Dir string
	Row map[string]any
}

// Route checks a record and returns where it goes and its normalized row, or
// a *Error.
func (l *Layout) Route(r opencdc.Record) (Routed, error) {
	ev, err := event(r)
	if err != nil {
		return Routed{}, err
	}
	md, _ := ev["metadata"].(map[string]any)
	ver, _ := md["version"].(string)
	// Invariant 6: the lake accepts any OCSF version under a source and merges
	// it into the source's table (#3807 SL5), so only this check keeps a
	// version the layout has no schema for out of it.
	// guard: securitylake-version tests=TestRoute_Refusals
	if err := checkVersion(ver); err != nil {
		return Routed{}, err
	}
	uid, ok := intOf(ev["class_uid"])
	if !ok {
		return Routed{}, refuse(CodeSchemaMissing, "class_uid is missing or not an integer")
	}
	cc, err := l.class(int(uid))
	if err != nil {
		return Routed{}, err
	}
	src, routed := l.cfg.Sources[int(uid)]
	// Invariant 6: the lake accepts another class under a source (#3807 SL6);
	// a class without its own custom source is refused, never written to
	// another one.
	// guard: securitylake-class-routed tests=TestRoute_Refusals
	if !routed {
		return Routed{}, refuse(CodeClassUnrouted, "class_uid %d has no custom source in securityLake.sources", uid)
	}
	ms, ok := intOf(ev["time"])
	// Invariant 6: the partition is the record's own event day, never the
	// time it was written.
	// guard: securitylake-time tests=TestRoute_Refusals
	if !ok || ms < 0 || ms > maxMillis {
		return Routed{}, refuse(CodeTimeMissing, "time is missing or not epoch milliseconds between 1970 and 9999")
	}
	acct, err := l.account(ev)
	if err != nil {
		return Routed{}, err
	}
	if err := encodeJSON(l.schema, cc.class.Attributes, ev, ocsf.AvroObjectDepth, ""); err != nil {
		return Routed{}, err
	}
	row, err := cc.cols.Normalize(opencdc.StructuredData(ev))
	if err != nil {
		var te *typedparquet.Error
		if errors.As(err, &te) {
			return Routed{}, refuse(CodeSchemaMismatch, "%s", te.Rule)
		}
		return Routed{}, refuse(CodeSchemaMismatch, "%v", err)
	}
	day := time.UnixMilli(ms).UTC().Format("20060102")
	dir := fmt.Sprintf("ext/%s/%s/region=%s/accountId=%s/eventDay=%s", src.Name, src.Version, l.cfg.Region, acct, day)
	return Routed{Class: int(uid), Dir: dir, Row: row}, nil
}

// maxMillis is 9999-12-31T23:59:59.999Z.
const maxMillis = 253402300799999

func (l *Layout) account(ev map[string]any) (string, error) {
	cloud, _ := ev["cloud"].(map[string]any)
	acc, _ := cloud["account"].(map[string]any)
	uid, present := acc["uid"]
	if !present || uid == nil || uid == "" {
		// No account: data from outside an AWS account (design 2b).
		return AccountExternal, nil
	}
	s, ok := uid.(string)
	// Invariant 6: a record of another account would sit in this account's
	// partition, where nobody querying that account's data looks.
	// guard: securitylake-account tests=TestRoute_Refusals
	if !ok || s != l.cfg.AccountID {
		return "", refuse(CodeAccountMismatch, "cloud.account.uid differs from securityLake.accountId")
	}
	return s, nil
}

func checkVersion(v string) error {
	if v == OCSFVersion {
		return nil
	}
	if v == "" {
		return refuse(CodeSchemaMissing, "metadata.version is missing")
	}
	parts := strings.SplitN(strings.TrimPrefix(v, "v"), ".", 3)
	if len(parts) >= 2 {
		maj, err1 := strconv.Atoi(parts[0])
		minor, err2 := strconv.Atoi(parts[1])
		if err1 == nil && err2 == nil && (maj > 1 || (maj == 1 && minor > 3)) {
			return refuse(CodeVersionUnsupported, "metadata.version is above 1.3, which Security Lake does not take")
		}
	}
	return refuse(CodeSchemaMissing, "metadata.version has no built-in schema (only %s)", OCSFVersion)
}

func (l *Layout) class(uid int) (*classCols, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if c, ok := l.classes[uid]; ok {
		return c, nil
	}
	cl, ok := l.schema.Class(uid)
	if !ok {
		return nil, refuse(CodeSchemaMissing, "class_uid %d is not a class of OCSF %s", uid, OCSFVersion)
	}
	a, err := l.schema.AvroSchema(uid)
	if err != nil {
		return nil, refuse(CodeSchemaMissing, "class_uid %d: %v", uid, err)
	}
	cols, err := typedparquet.CompileColumns("", []byte(a))
	if err != nil {
		return nil, refuse(CodeSchemaMissing, "class_uid %d has no typed Parquet schema: %v", uid, err)
	}
	c := &classCols{cols: cols, arrow: arrow.NewSchema(cols.Fields(), nil), class: cl}
	l.classes[uid] = c
	return c, nil
}

// Encode writes the rows of one class as Parquet, split into objects of at
// most MaxObjectBytes. Data pages are the library's default 1 MiB
// (Security Lake's page bound). A row that alone encodes to more than the
// bound is a *Error with CodeRecordTooLarge and its index in rows: it is
// refused like any other record, never written as a larger object.
func (l *Layout) Encode(class int, rows []map[string]any, codec typedparquet.Codec) ([][]byte, error) {
	cc, err := l.class(class)
	if err != nil {
		return nil, err
	}
	limit := l.cfg.MaxObjectBytes
	if limit <= 0 {
		limit = MaxObjectBytes
	}
	return encodeSplit(cc, rows, codec, limit, 0)
}

func encodeSplit(cc *classCols, rows []map[string]any, codec typedparquet.Codec, limit, offset int) ([][]byte, error) {
	b := array.NewRecordBuilder(memory.DefaultAllocator, cc.arrow)
	defer b.Release()
	for _, row := range rows {
		if err := cc.cols.Append(b.Fields(), row); err != nil {
			return nil, err
		}
	}
	rec := b.NewRecordBatch()
	data, err := typedparquet.WriteParquet(cc.arrow, rec, codec)
	rec.Release()
	if err != nil {
		return nil, err
	}
	if len(data) > limit && len(rows) > 1 {
		half := len(rows) / 2
		a, err := encodeSplit(cc, rows[:half], codec, limit, offset)
		if err != nil {
			return nil, err
		}
		z, err := encodeSplit(cc, rows[half:], codec, limit, offset+half)
		if err != nil {
			return nil, err
		}
		return append(a, z...), nil
	}
	// Invariant 6: an object is never larger than the bound; a record that
	// cannot fit alone is refused with its code and index.
	// guard: securitylake-record-too-large tests=TestEncodeSplit
	if len(data) > limit {
		return nil, &Error{Code: CodeRecordTooLarge, Row: offset,
			Rule: fmt.Sprintf("the record alone encodes to %d bytes, more than the %d-byte object bound", len(data), limit)}
	}
	return [][]byte{data}, nil
}

// event returns the record's payload as a JSON object with exact numbers.
func event(r opencdc.Record) (map[string]any, error) {
	switch p := r.Payload.After.(type) {
	case opencdc.StructuredData:
		// copy the top level and every nested map we will change
		return deepCopy(map[string]any(p)).(map[string]any), nil //nolint:forcetypeassert // a map copies to a map
	case opencdc.RawData:
		dec := json.NewDecoder(bytes.NewReader(p))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, refuse(CodeSchemaMismatch, "the payload is not JSON")
		}
		if dec.More() {
			return nil, refuse(CodeSchemaMismatch, "the payload holds more than one JSON value")
		}
		m, ok := v.(map[string]any)
		if !ok {
			return nil, refuse(CodeSchemaMismatch, "the payload is not a JSON object")
		}
		return m, nil
	default:
		return nil, refuse(CodeSchemaMismatch, "the record has no payload")
	}
}

func deepCopy(v any) any {
	switch x := v.(type) {
	case map[string]any:
		m := make(map[string]any, len(x))
		for k, e := range x {
			m[k] = deepCopy(e)
		}
		return m
	case opencdc.StructuredData:
		return deepCopy(map[string]any(x))
	case []any:
		s := make([]any, len(x))
		for i, e := range x {
			s[i] = deepCopy(e)
		}
		return s
	default:
		return v
	}
}

// intOf reads an integer: json.Number, a Go integer, or a float64 that is
// integral and within 2^53 (exactly representable).
func intOf(v any) (int64, bool) {
	switch x := v.(type) {
	case json.Number:
		i, err := strconv.ParseInt(string(x), 10, 64)
		return i, err == nil
	case float64:
		if x != math.Trunc(x) || math.Abs(x) > 1<<53 {
			return 0, false
		}
		return int64(x), true
	case float32:
		return intOf(float64(x))
	case int:
		return int64(x), true
	case int8:
		return int64(x), true
	case int16:
		return int64(x), true
	case int32:
		return int64(x), true
	case int64:
		return x, true
	case uint8:
		return int64(x), true
	case uint16:
		return int64(x), true
	case uint32:
		return int64(x), true
	case uint64:
		if x > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	}
	return 0, false
}

// SortedClasses returns the configured classes in order (for logs and tests).
func (c Config) SortedClasses() []int {
	out := make([]int, 0, len(c.Sources))
	for uid := range c.Sources {
		out = append(out, uid)
	}
	sort.Ints(out)
	return out
}
