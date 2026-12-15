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
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-commons/schema"
	"github.com/conduitio/conduit-connector-s3/destination/format"
	"github.com/conduitio/conduit-connector-s3/destination/format/typedparquet"
	"github.com/matryer/is"
)

const schemaA = `{"type":"record","name":"a","fields":[{"name":"id","type":"long"}]}`
const schemaB = `{"type":"record","name":"b","fields":[{"name":"name","type":"string"}]}`

func typedDest(t *testing.T, w *encodingWriter, registry map[string]string, fetchErr error) *Destination {
	t.Helper()
	enc, err := (&Config{Format: format.Parquet, ParquetTyped: true}).Encoder()
	if err != nil {
		t.Fatal(err)
	}
	return &Destination{
		config: Config{Format: format.Parquet, ParquetTyped: true}, encoder: enc, Writer: w,
		getSchema: func(_ context.Context, subject string, version int) (schema.Schema, error) {
			if fetchErr != nil {
				return schema.Schema{}, fetchErr
			}
			txt, ok := registry[subject+":"+strconv.Itoa(version)]
			if !ok {
				return schema.Schema{}, errors.New("not found")
			}
			return schema.Schema{Subject: subject, Version: version, Type: schema.TypeAvro, Bytes: []byte(txt)}, nil
		},
	}
}

func typedRec(pos, subject string, payload opencdc.StructuredData) opencdc.Record {
	r := opencdc.Record{Operation: opencdc.OperationCreate, Position: opencdc.Position(pos), Metadata: opencdc.Metadata{},
		Payload: opencdc.Change{After: payload}}
	if subject != "" {
		r.Metadata.SetPayloadSchemaSubject(subject)
		r.Metadata.SetPayloadSchemaVersion(1)
	}
	return r
}

// TestDestination_TypedParquet_GroupsBySchema: records with different payload
// schemas go to different objects, written in order of their first record.
func TestDestination_TypedParquet_GroupsBySchema(t *testing.T) {
	is := is.New(t)
	w := &encodingWriter{stored: map[string]bool{}}
	d := typedDest(t, w, map[string]string{"a:1": schemaA, "b:1": schemaB}, nil)
	batch := []opencdc.Record{
		typedRec("p0", "a", opencdc.StructuredData{"id": int64(0)}),
		typedRec("p1", "b", opencdc.StructuredData{"name": "x"}),
		typedRec("p2", "a", opencdc.StructuredData{"id": int64(2)}),
	}
	n, err := d.Write(context.Background(), batch)
	is.NoErr(err)
	is.Equal(n, 3)
	is.Equal(len(w.dirs), 2) // two objects
	is.Equal(len(w.stored), 3)
}

// TestDestination_TypedParquet_RefusesRecordWithoutSchema: a record with no
// payload schema stops the batch at its index; the records before it are
// stored and acked, the rest are not.
func TestDestination_TypedParquet_RefusesRecordWithoutSchema(t *testing.T) {
	is := is.New(t)
	w := &encodingWriter{stored: map[string]bool{}}
	d := typedDest(t, w, map[string]string{"a:1": schemaA}, nil)
	batch := []opencdc.Record{
		typedRec("p0", "a", opencdc.StructuredData{"id": int64(0)}),
		typedRec("p1", "", opencdc.StructuredData{"id": int64(1)}),
		typedRec("p2", "a", opencdc.StructuredData{"id": int64(2)}),
	}
	n, err := d.Write(context.Background(), batch)
	is.Equal(n, 1)
	var re *format.RecordError
	is.True(errors.As(err, &re))
	is.Equal(re.Index, 1)
	is.True(strings.Contains(err.Error(), typedparquet.CodeSchemaMissing))
	is.True(w.stored["p0"] && !w.stored["p1"] && !w.stored["p2"])
}

func TestDestination_TypedParquet_RefusesUnsupportedSchemaAndMismatch(t *testing.T) {
	is := is.New(t)
	union := `{"type":"record","name":"u","fields":[{"name":"v","type":["string","long"]}]}`
	for name, tc := range map[string]struct {
		rec  opencdc.Record
		code string
	}{
		"unsupported schema": {typedRec("p1", "u", opencdc.StructuredData{"v": "x"}), typedparquet.CodeSchemaUnsupported},
		"value mismatch":     {typedRec("p1", "a", opencdc.StructuredData{"id": "1"}), typedparquet.CodeValueMismatch},
	} {
		w := &encodingWriter{stored: map[string]bool{}}
		d := typedDest(t, w, map[string]string{"a:1": schemaA, "u:1": union}, nil)
		n, err := d.Write(context.Background(), []opencdc.Record{typedRec("p0", "a", opencdc.StructuredData{"id": int64(0)}), tc.rec})
		is.Equal(n, 1)
		if err == nil || !strings.Contains(err.Error(), tc.code) {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// TestDestination_TypedParquet_SchemaFetchErrorWritesNothingAfter: a registry
// error is not a property of the record: the batch stops there, and only the
// records before it are acked.
func TestDestination_TypedParquet_SchemaFetchErrorWritesNothingAfter(t *testing.T) {
	is := is.New(t)
	w := &encodingWriter{stored: map[string]bool{}}
	d := typedDest(t, w, nil, errors.New("registry unavailable"))
	n, err := d.Write(context.Background(), []opencdc.Record{typedRec("p0", "a", opencdc.StructuredData{"id": int64(0)})})
	is.Equal(n, 0)
	is.True(err != nil && strings.Contains(err.Error(), "registry unavailable"))
	is.Equal(len(w.stored), 0)
}

func TestConfig_TypedParquetOnlyWithParquet(t *testing.T) {
	_, err := (&Config{Format: format.JSON, ParquetTyped: true}).Encoder()
	if err == nil || !strings.Contains(err.Error(), format.ConfigKeyParquetTyped) {
		t.Fatalf("got %v", err)
	}
}
