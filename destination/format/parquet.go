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

package format

import (
	"bytes"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/xitongsys/parquet-go/parquet"
	"github.com/xitongsys/parquet-go/writer"
)

type parquetRecord struct {
	// TODO save schema type
	Operation string            `parquet:"name=operation, type=BYTE_ARRAY"`
	Position  string            `parquet:"name=position, type=BYTE_ARRAY"`
	Payload   string            `parquet:"name=payload, type=BYTE_ARRAY"`
	Key       string            `parquet:"name=key, type=BYTE_ARRAY"`
	Metadata  map[string]string `parquet:"name=metadata, type=MAP, convertedtype=MAP, keytype=BYTE_ARRAY, keyconvertedtype=UTF8, valuetype=BYTE_ARRAY, valueconvertedtype=UTF8"`
}

func makeParquetBytes(records []opencdc.Record, c Compression) ([]byte, error) {
	var buf bytes.Buffer

	pw, err := writer.NewParquetWriterFromWriter(&buf, new(parquetRecord), int64(len(records)))
	if err != nil {
		return nil, err
	}

	switch c {
	case CompressionNone:
		pw.CompressionType = parquet.CompressionCodec_UNCOMPRESSED
	case CompressionSnappy:
		pw.CompressionType = parquet.CompressionCodec_SNAPPY
	case CompressionZstd:
		pw.CompressionType = parquet.CompressionCodec_ZSTD
	default:
		pw.CompressionType = parquet.CompressionCodec_GZIP
	}

	for _, r := range records {
		pr := &parquetRecord{
			Operation: r.Operation.String(),
			Position:  string(r.Position),
			Payload:   dataString(r.Payload.After),
			Key:       dataString(r.Key),
			Metadata:  r.Metadata,
		}

		if err = pw.Write(pr); err != nil {
			return nil, err
		}
	}

	if err = pw.WriteStop(); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}
