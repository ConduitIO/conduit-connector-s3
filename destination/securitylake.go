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
	"fmt"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/destination/format"
	"github.com/conduitio/conduit-connector-s3/destination/format/typedparquet"
	"github.com/conduitio/conduit-connector-s3/destination/securitylake"
	"github.com/conduitio/conduit-connector-s3/destination/writer"
	"github.com/conduitio/conduit-connector-s3/internal/logsafe"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// openSecurityLake builds the layout and applies its batching defaults.
//
// The window is the SDK's batching on the classic engine: sdk.batch.size
// and sdk.batch.delay left at the destination's general defaults become
// 100000 records (about 64 MiB of typed OCSF) and 5 minutes, each on its own.
// On arch-v2 the engine
// batches with the pipeline's sdk.batch.* and sets the plugin's to 0, so this
// changes nothing there (#3807, section 2b).
func (d *Destination) openSecurityLake(ctx context.Context) error {
	cfg, err := d.config.SecurityLakeConfig()
	if err != nil {
		return err
	}
	lake, err := securitylake.New(cfg)
	if err != nil {
		return err
	}
	d.lake = lake
	b := &d.config.DestinationWithBatch
	// Each default applies on its own: with only sdk.batch.delay set, the
	// size would stay at 1000 records and busy pipelines would cut objects
	// far below the 64 MiB the 100000-record default reaches (about 680
	// bytes per typed event, conduit#3807).
	if b.BatchSize == defaultBatchSize {
		b.BatchSize = securityLakeBatchSize
	}
	if b.BatchDelay == defaultBatchDelay {
		b.BatchDelay = securityLakeBatchDelay
	}
	sdk.Logger(ctx).Info().Ints("classes", cfg.SortedClasses()).Int("batch_size", b.BatchSize).Dur("batch_delay", b.BatchDelay).
		Msg("layout security-lake: one object per class, region, account and event day, cut at 64 MiB")
	return nil
}

// lakeCodec is the Parquet codec of layout security-lake: zstd unless snappy
// is configured.
func (d *Destination) lakeCodec() typedparquet.Codec {
	if format.Compression(d.config.Compression) == format.CompressionSnappy {
		return typedparquet.Codec(format.CompressionSnappy)
	}
	return typedparquet.Codec(format.CompressionZstd)
}

type lakeGroup struct {
	dir   string
	class int
	first int
	rows  []map[string]any
}

// writeSecurityLake routes every record, then writes one or more objects per
// (class, region, account, event day), in the order each group first appears.
//
// As in writePartitioned, the count is the index of the first record that is
// not stored: the first refused record, or the first record of the first
// group whose write failed. Every record before it is in a group that starts
// earlier and was written.
func (d *Destination) writeSecurityLake(ctx context.Context, records []opencdc.Record) (int, error) {
	var groups []*lakeGroup
	byDir := map[string]*lakeGroup{}
	limit, stopErr := len(records), error(nil)
	for i, r := range records {
		rt, err := d.lake.Route(r)
		if err != nil {
			// Refused: this record is nacked (to the DLQ), the ones before it
			// are written and acked.
			limit, stopErr = i, &format.RecordError{Index: i, Position: r.Position, Err: err}
			break
		}
		g, ok := byDir[rt.Dir]
		if !ok {
			g = &lakeGroup{dir: rt.Dir, class: rt.Class, first: i}
			byDir[rt.Dir] = g
			groups = append(groups, g)
		}
		g.rows = append(g.rows, rt.Row)
	}
	enc := format.Encoder{Format: format.Parquet, Compression: format.Compression(d.lakeCodec())}
	for _, g := range groups {
		objects, err := d.lake.Encode(g.class, g.rows, d.lakeCodec())
		if err != nil {
			return g.first, fmt.Errorf("encoding %d records for the directory with key hash %s: %w", len(g.rows), logsafe.KeyHash([]byte(g.dir)), err)
		}
		for _, body := range objects {
			err := d.Writer.Write(ctx, &writer.Batch{Format: enc, Dir: g.dir, Body: body})
			// Invariant 1: a group is acked only when every one of its objects
			// is stored; groups are written in order of their first record,
			// so reporting g.first acks exactly the records stored before it.
			// guard: securitylake-ack-after-put tests=TestSecurityLake_FailedPutAcksNothingAfter
			if err != nil {
				return g.first, fmt.Errorf("writing %d records to the directory with key hash %s: %w", len(g.rows), logsafe.KeyHash([]byte(g.dir)), err)
			}
		}
		sdk.Logger(ctx).Debug().Str("dir_hash", logsafe.KeyHash([]byte(g.dir))).Int("records", len(g.rows)).Int("objects", len(objects)).Msg("wrote Security Lake objects")
	}
	if stopErr != nil {
		return limit, stopErr
	}
	return len(records), nil
}
