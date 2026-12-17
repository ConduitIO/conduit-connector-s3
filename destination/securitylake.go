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
	"fmt"

	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/conduitio/conduit-connector-s3/destination/format"
	"github.com/conduitio/conduit-connector-s3/destination/format/typedparquet"
	"github.com/conduitio/conduit-connector-s3/destination/securitylake"
	"github.com/conduitio/conduit-connector-s3/destination/writer"
	"github.com/conduitio/conduit-connector-s3/internal/logsafe"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

// openSecurityLake builds the layout and checks what it can see of the
// window.
//
// The window is batching outside the connector, and the connector cannot
// change it: on the classic engine the SDK batches with this destination's
// sdk.batch.size and sdk.batch.delay (an explicit value is indistinguishable
// from the default, so the layout overrides neither); on arch-v2 the engine
// batches with the pipeline's settings and configures the plugin with 0 for
// both, so the connector sees no batching at all. Objects far below the
// 64 MiB cut are expensive in Security Lake (conduit#3807, SL3), so Open logs
// a coded warning when the settings it sees are below the recommended
// 100000 records and 5 minutes, or when it sees none.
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
	b := d.config.DestinationWithBatch
	log := sdk.Logger(ctx)
	switch {
	case b.BatchSize == 0 && b.BatchDelay == 0:
		log.Warn().Str("code", CodeSecurityLakeBatchUnseen).
			Msgf("layout security-lake sees no batching: on arch-v2 the engine batches with the pipeline's sdk.batch.size and sdk.batch.delay, so set them there (recommended %d and %s); on the classic engine every record would be its own object",
				securityLakeBatchSize, securityLakeBatchDelay)
	case b.BatchSize < securityLakeBatchSize || b.BatchDelay < securityLakeBatchDelay:
		log.Warn().Str("code", CodeSecurityLakeSmallObjects).Int("batch_size", b.BatchSize).Dur("batch_delay", b.BatchDelay).
			Msgf("layout security-lake: sdk.batch.size %d and sdk.batch.delay %s cut objects well below the 64 MiB the layout aims for; small typed OCSF objects are expensive in Security Lake. Recommended: %d and %s",
				b.BatchSize, b.BatchDelay, securityLakeBatchSize, securityLakeBatchDelay)
	}
	log.Info().Ints("classes", cfg.SortedClasses()).Int("batch_size", b.BatchSize).Dur("batch_delay", b.BatchDelay).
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
	idx   []int // batch index of each row
	rows  []map[string]any
	objs  [][]byte
}

// writeSecurityLake routes every record, encodes one or more objects per
// (class, region, account, event day), and writes the groups in the order
// each first appears.
//
// The count is the index of the first record that is not stored: the first
// record refused (by Route, or by Encode as too large to fit an object), or
// the first record of the first group whose write failed. Every record before
// it is in a group that starts earlier and was written. This is the SDK's
// write contract: the records after a refused one are nacked with it even
// when they are valid (the pipeline's DLQ policy decides), and a restart
// delivers them again.
//
// Everything is encoded before anything is written, so a record found too
// large while encoding moves the limit down before any object exists.
func (d *Destination) writeSecurityLake(ctx context.Context, records []opencdc.Record) (int, error) {
	routed := make([]securitylake.Routed, 0, len(records))
	limit, stopErr := len(records), error(nil)
	for i, r := range records {
		// Invariant 6: an OCSF event row has no place for a before image, so
		// a record that carries one is refused unless the loss is accepted.
		// guard: securitylake-before-image tests=TestSecurityLake_BeforeImage
		if format.HasBeforeImage(r) && !d.encoder.AllowBeforeImageLoss {
			limit, stopErr = i, &format.RecordError{Index: i, Position: r.Position, Err: format.BeforeImageError("layout security-lake", r)}
			break
		}
		rt, err := d.lake.Route(r)
		if err != nil {
			// Refused: this record is nacked (to the DLQ), the ones before it
			// are written and acked.
			limit, stopErr = i, &format.RecordError{Index: i, Position: r.Position, Err: err}
			break
		}
		routed = append(routed, rt)
	}
	groups, err := d.encodeLakeGroups(routed[:limit], &limit, &stopErr, records)
	if err != nil {
		return 0, err
	}
	enc := format.Encoder{Format: format.Parquet, Compression: format.Compression(d.lakeCodec())}
	for _, g := range groups {
		for _, body := range g.objs {
			err := d.Writer.Write(ctx, &writer.Batch{Format: enc, Dir: g.dir, Body: body})
			// Invariant 1: a group is acked only when every one of its objects
			// is stored; groups are written in order of their first record,
			// so reporting g.first acks exactly the records stored before it.
			// guard: securitylake-ack-after-put tests=TestSecurityLake_FailedPutAcksNothingAfter
			if err != nil {
				return g.first, fmt.Errorf("writing %d records to the directory with key hash %s: %w", len(g.rows), logsafe.KeyHash([]byte(g.dir)), err)
			}
		}
		sdk.Logger(ctx).Debug().Str("dir_hash", logsafe.KeyHash([]byte(g.dir))).Int("records", len(g.rows)).Int("objects", len(g.objs)).Msg("wrote Security Lake objects")
	}
	if stopErr != nil {
		return limit, stopErr
	}
	return len(records), nil
}

// encodeLakeGroups groups routed records and encodes them. A record too large
// for an object lowers *limit to its index and becomes *stopErr; the groups
// are then rebuilt from the records before it, so no object holds a record at
// or after the limit.
func (d *Destination) encodeLakeGroups(routed []securitylake.Routed, limit *int, stopErr *error, records []opencdc.Record) ([]*lakeGroup, error) {
	for {
		var groups []*lakeGroup
		byDir := map[string]*lakeGroup{}
		for i, rt := range routed[:*limit] {
			g, ok := byDir[rt.Dir]
			if !ok {
				g = &lakeGroup{dir: rt.Dir, class: rt.Class, first: i}
				byDir[rt.Dir] = g
				groups = append(groups, g)
			}
			g.idx = append(g.idx, i)
			g.rows = append(g.rows, rt.Row)
		}
		tooLarge := -1
		var tooLargeErr error
		for _, g := range groups {
			objs, err := d.lake.Encode(g.class, g.rows, d.lakeCodec())
			var le *securitylake.Error
			if errors.As(err, &le) && le.Code == securitylake.CodeRecordTooLarge {
				if k := g.idx[le.Row]; tooLarge < 0 || k < tooLarge {
					tooLarge, tooLargeErr = k, le
				}
				continue
			}
			if err != nil {
				return nil, fmt.Errorf("encoding %d records for the directory with key hash %s: %w", len(g.rows), logsafe.KeyHash([]byte(g.dir)), err)
			}
			g.objs = objs
		}
		if tooLarge < 0 {
			return groups, nil
		}
		*limit = tooLarge
		*stopErr = &format.RecordError{Index: tooLarge, Position: records[tooLarge].Position, Err: tooLargeErr}
	}
}
