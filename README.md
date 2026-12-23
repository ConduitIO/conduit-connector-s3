# Conduit Connector S3

## Compatible systems

A store is listed as compatible only when a CI job runs this connector's
integration suite against it. The jobs are in `.github/workflows/test.yml`, the
MinIO image is pinned by digest, and nothing here is claimed from a vendor's
documentation.

| System | Version tested | Result | Caveats |
| --- | --- | --- | --- |
| Amazon S3 | the service | Pass (`test` job, real AWS credentials, `S3_ALLOW_REAL_AWS=1`) | |
| MinIO | `pgsty/minio` RELEASE.2026-08-04T00-00-00Z | Pass: `minio` job (`TestS3MinIO*`, `TestSource_*`, `TestMinIO_*`, ambient credentials against a TLS MinIO) and `acceptance-v2` | Upstream MinIO stopped publishing images, so CI runs `pgsty/minio`, a community build of the same server. Path-style addressing is required (`aws.pathStyle`) unless `MINIO_DOMAIN` is set. SSE-S3 needs a KMS key configured on the server. |
| Ceph RGW | | Untested | Not run: Ceph has no single-container image light enough for a CI job. Not claimed. |
| Cloudflare R2, Backblaze B2, Wasabi | | Untested, needs account | Not claimed. They need a cloud account, which CI does not have. |

What the MinIO jobs prove about the refusals, rather than degrading:

- Overwrite protection: `conditionalWrites` (default true) sends `If-None-Match: *`
  with every `PutObject`; `TestS3MinIO_TwoDestinationsNeverOverwrite` has two
  destinations writing the same prefix and checks no object is replaced. A store
  that rejects the header stops the destination with
  `s3.destination.conditional_writes_unsupported`. A store that accepts the
  header and ignores it is refused at Open by a probe write
  (`s3.destination.conditional_writes_ignored`, see "Writes and delivery"), and a
  store is listed here only after a test like this one passes against it.
- Versioning: a bucket without versioning is refused by the source
  (`TestMinIO_VersioningRefusedWithoutOptIn`), and a bucket whose versioning is
  suspended while the source runs stops it (`TestMinIO_VersioningSuspendedWhileRunning`).

<!-- readmegen:description -->
The S3 connector is one of [Conduit](https://github.com/ConduitIO/conduit)
builtin plugins. It provides both, a source and a destination S3 connectors.

## Source

The S3 Source Connector connects to a S3 bucket with the provided
configurations, using `aws.bucket`, `aws.accessKeyId`,`aws.secretAccessKey` and
`aws.region`. If the bucket doesn't exist, or the permissions fail, then an
error will occur. After that, the `Open` method is called to start the
connection from the provided position.

### Change Data Capture (CDC)

This connector implements CDC features for S3 by scanning the bucket for changes
every `pollingPeriod` and detecting any change that happened after a certain
timestamp. These changes (update, delete, create) are then inserted into a
buffer that is checked on each Read request.

**Listing mode loses change events, so `Open` refuses it by default.** Listing
mode (`mode: listing`, the default) misses these with no error:

* **(b)** an object that becomes visible in listings later than `lookbackPeriod`
  after its `LastModified` (replica lag, a slow PUT, a restore) is never
  delivered; with `lookbackPeriod: 0` any late-visible object can be missed;
* **(c)** an identical re-put of an object within the same second is not seen;
* **(e)** in a versioned bucket, versions written and superseded within one poll
  are collapsed to the latest;
* **(f)** an undelete (a removed delete marker) and a permanent delete of the
  latest version are not emitted.

`Open` refuses listing mode with the error code `s3.source.listing_lossy`, which
names these limits. Every source runs change capture after its snapshot, so
this applies to every listing-mode source. Use `mode: notifications` (see
"Notification mode") for lossless change capture. To keep listing mode and
accept the loss, set `cdc.allowLossyListing: true`: the source then logs one
error-level line with the code `s3.source.listing_lossy` naming the limits at
every `Open`, and runs as before. Tracked in
[#1183](https://github.com/ConduitIO/conduit-connector-s3/issues/1183) and
[#1150](https://github.com/ConduitIO/conduit-connector-s3/issues/1150).

**Upgrading a listing pipeline.** After the upgrade, a pipeline that ran in
listing mode stops at `Open` with `s3.source.listing_lossy`. Either move it to
`mode: notifications` (which needs a reset to a new snapshot; see "Notification
mode"), or add `cdc.allowLossyListing: true` to keep exactly the behaviour it had.
No position format changes. To roll back, remove that setting first: older
versions do not know it and refuse it as an unknown parameter.

* Bucket versioning must be enabled. Without it a delete is never reported
  and an overwrite is reported as a create, so `Open` refuses an unversioned
  (or versioning-suspended) bucket with the error code
  `s3.source.bucket_unversioned`. It reads the state with
  `s3:GetBucketVersioning`; if that is denied, `Open` fails with
  `s3.source.versioning_unverifiable`. Enable versioning on the bucket, or
  set `cdc.allowUnversionedBucket` to `true` to accept the loss (the source
  logs a warning with the code `s3.source.unversioned_bucket_allowed`).
  Versioning is read again at the start of every poll, so a suspension that
  is still in effect at the next check stops the source with the same codes.
  Polling cannot close every gap, because `GetBucketVersioning` has no
  history. A suspension that starts and ends between two checks goes
  unseen. The gap is the duration of a poll plus `pollingPeriod`, plus any
  time the source is down, paused or in restart backoff; a suspend and
  restore entirely inside the snapshot is also unseen (a suspension that
  lasts through the snapshot is caught at the first CDC poll). The harm in
  every gap is the same: a null version is replaced unseen, and an overwrite
  can be labelled a create instead of an update.

#### Position Handling

The connector goes through two modes.

* Snapshot mode: which loops through the S3 bucket and returns the objects that
  are already in there. The _Position_ during this mode is the object key
  attached to an underscore, an "s" for snapshot, and the _maxLastModifiedDate_
  found so far. As an example: "thisIsAKey_s12345", which makes the connector
  know at what mode it is and what object it last read. The
  _maxLastModifiedDate_ will be used when changing to CDC mode, the iterator
  will capture changes that happened after that.

* CDC mode: this mode iterates through the S3 bucket every `pollingPeriod` and
  captures new actions made on the bucket. the _Position_ during this mode is
  the object key attached to an underscore, a "c" for CDC, and the object's
  _lastModifiedDate_ in seconds. As an example: "thisIsAKey_c1634049397". This
  position is used to resume from the last record returned.

  **CDC mode is listing based and best effort, bounded by `lookbackPeriod`.**
  It detects changes by listing the bucket, which cannot be lossless: an
  object that becomes visible in a listing late can be missed. Lossless S3
  change capture needs bucket event notifications, which this connector does
  not use. Every poll selects the objects modified since `lookbackPeriod`
  (default 5m) before the newest object seen so far, and skips versions it
  already delivered, so objects that become visible late, within that
  window, are picked up: S3 stamps an object with the time its upload began,
  a multipart upload with the time it was initiated, and lists in key order.
  The object store's own timestamps decide, so the clock of the machine
  running Conduit does not matter, with one exception: the newest timestamp
  is capped at this machine's clock, so one bogus timestamp from the future
  (a store clock that stepped forward, or a misbehaving endpoint) cannot hide
  the objects written after it. The cap lowers the window's start, which
  causes redelivery. If this machine's clock is behind the store's by more
  than `lookbackPeriod` the source logs a warning with the code
  `s3.source.host_clock_behind_store`: the window is stretched by the skew.

  Delivery is at-least-once. After a restart the objects modified within
  `lookbackPeriod` of the newest object are delivered again. The snapshot
  hands over to CDC from the newest object that existed when the snapshot
  started (found by one extra listing of the prefix, one request per 1000
  keys, at the start of the snapshot), minus `lookbackPeriod`, so CDC
  redelivers the objects written while the snapshot ran, however long it
  took, plus those within `lookbackPeriod` before it started. On a bucket
  that was bulk loaded recently this can be every object of the load.

  The versions remembered for deduplication are limited to about 256 MiB
  (peak memory of a poll is about 1.5 times that, candidates included). If
  the objects inside the window need more, the window is **shortened**
  instead of stopping the source: the oldest remembered entries are
  forgotten by whole seconds and the window starts just above them. The
  source logs a warning with the code `s3.source.dedupe_window_shrunk`
  naming the effective lookback and the number of forgotten entries. While
  the window is shortened, an object that becomes visible late by more than
  the effective lookback can be missed, so the tolerance for late-visible
  objects is lower than `lookbackPeriod`; lower `lookbackPeriod` to avoid
  the shrinking. The source stops, with the error
  `s3.source.dedupe_window_overflow` (after a warning), only if the versions
  sharing a single second of `LastModified` do not fit, or when entries
  stamped at or after this machine's present second (a store clock that is
  ahead, or bogus timestamps from the future) take the budget: a shortened
  window never starts later than the present second, because that would hide
  the objects written from now on, so the source stops instead (the message
  names the clock skew and says to fix the clock). A store clock that is ahead
  by less than `lookbackPeriod` is normal and does not stop the source as long
  as the entries stamped in the present and the future fit the budget. A
  future-stamped object can therefore raise the start of the window at most
  up to the present second, never past it. The shortened window is not
  remembered across restarts: after a restart the window is rebuilt from the
  position and shortened again, so a restart delivers the window's objects
  again (duplicates, never a skip). When more objects share a second than
  one poll can hand over, they are delivered over several polls, oldest
  first, and the newest tracked entries may be dropped from tracking to make
  room; those are delivered again later (duplicates). A catch-up after
  downtime is delivered in bounded batches, oldest first. A resume position
  with a timestamp in the future, which only an older release could have
  written, is clamped to this machine's clock with a warning.

  Known limits (listing cannot see these, or sees them too late; limits b, c,
  e and f are why `Open` refuses listing mode without `cdc.allowLossyListing`):
  * an upload that takes longer than `lookbackPeriod` to complete would be
    missed when newer objects were seen in the meantime (a multipart upload
    carries its initiation time), so every in-progress multipart upload the
    source sees is tracked in the position (or, when it cannot be tracked,
    holds the settled cut) until it completes or reaches
    `cdc.maxPendingUploadAge`. At that age the source stops with the error
    code `s3.source.upload_past_max_age`, naming the config path and the
    fixes, instead of releasing the upload and losing its object. Abort the
    upload, add an AbortIncompleteMultipartUpload lifecycle rule with
    DaysAfterInitiation at most `cdc.maxPendingUploadAge`, or raise
    `cdc.maxPendingUploadAge`. Many buckets hold abandoned multipart
    uploads older than the default 24h, so expect this error on the first
    start: list them (`aws s3api list-multipart-uploads --bucket <bucket>`)
    and abort them, or add the lifecycle rule. `cdc.multipartHold: false`
    turns this tracking off and loses such uploads, so `Open` refuses it
    with the error code `s3.source.multipart_hold_disabled` unless
    `cdc.allowMissedUploads` is `true` as well;
  * (b) replica buckets whose replication lag exceeds `lookbackPeriod`;
  * a multipart upload that shares its initiation second with another object
    of the same key (a version already listed, or a second upload) is not
    tracked: it holds the settled cut instead (log code
    `s3.source.cut_held_same_second`, a warning every 15 minutes once the
    hold is older than that). New objects are delivered early until
    `cdc.maxEarlyObjects` is full and the rest wait, for as long as the
    upload runs, up to `cdc.maxPendingUploadAge`; after that the hold is
    released and the upload is tracked. Nothing is lost, only latency
    grows;
  * a multipart upload that is older than `cdc.maxPendingUploadAge` when
    the source first sees it, or reaches that age while it cannot be
    tracked, and shares its second with nothing: the source stops with the
    error code `s3.source.upload_past_max_age` (see the first item for the
    fixes), because if it completed later its object would be missed. Setting
    `cdc.allowMissedUploads` to `true` restores skip-and-continue: the source
    logs the upload at error level with the code
    `s3.source.stale_upload_ignored` and goes on, and its object can be
    missed silently. Do not set it unless you accept that;
  * (c) an identical re-put of an object within the same second is not seen as
    a change;
  * in an unversioned bucket an overwrite is reported as a create (there is
    no older version to compare with) and a delete is not reported, so the
    source refuses such a bucket at `Open` (error code
    `s3.source.bucket_unversioned`) unless `cdc.allowUnversionedBucket` is
    `true`; see the CDC section above;
  * (e) in a versioned bucket intermediate versions that appear and are
    superseded within one poll are not emitted, only the latest; (f) removing
    a delete marker (undelete) and permanently deleting the latest version
    are not emitted;
  * a GetObject that fails for another reason than the object having been
    deleted, for example an object archived to Glacier or Deep Archive,
    stops the source with that error.

  Objects deleted between being listed and being read are skipped, in the
  snapshot and in CDC. Values of `lookbackPeriod` above 1h log a warning and
  above 24h are rejected.

### Source errors at `Open`

These stop the source at `Open`, with the code in the error:

- `s3.source.listing_lossy`: the source runs in listing mode (`mode: listing`, the default) without
  `cdc.allowLossyListing: true`. Listing mode loses change events (limits b, c, e and f in "Change Data Capture").
  Use `mode: notifications`, or set `cdc.allowLossyListing: true` to accept the loss.
- `s3.source.multipart_listing_denied`: `cdc.multipartHold` is `true` (the default) and listing in-progress multipart
  uploads under the prefix was denied. Without that listing an upload that runs longer than `lookbackPeriod` can be
  missed. Grant `s3:ListBucketMultipartUploads`, or set `cdc.multipartHold: false` together with
  `cdc.allowMissedUploads: true`, which accepts losing such uploads.
- `s3.source.position_invalid`: the saved position cannot be parsed (a corrupt or out-of-range value, a key or entry
  list over its limit). The source never starts from a default in its place. Reset the pipeline's position, which
  starts over with a snapshot (objects are delivered again).
- `s3.source.store_unsupported`: the bucket is an S3 Express One Zone directory bucket (name ending `--x-s3`), or the
  store rejects `ListObjectVersions` (`NotImplemented`, `MethodNotAllowed` or `InvalidRequest`). Change capture needs a
  versions listing in key order; use a general purpose bucket on AWS S3 or MinIO, the stores the connector is tested
  against.

### Splitting objects into records (readers)

By default every object is one record, as it always was. `reader.format` splits an object into records instead, and
`reader.compression: gzip` decompresses it first:

| `reader.format` | One record per | Payload |
| --- | --- | --- |
| `object` (default) | object | the object's bytes (decompressed with `gzip`) |
| `jsonl` | line holding a JSON value (`\n` or `\r\n`; lines of only spaces and tabs are not records) | the line, byte for byte |
| `cloudtrail` | element of a CloudTrail log file's top-level `Records` array | the element, byte for byte |
| `parquet` | row | the row as a JSON object, top-level columns in schema order (see the table below) |

`gzip` works with `object`, `jsonl` and `cloudtrail` (CloudTrail writes `.json.gz`). Concatenated gzip members are one
stream. `parquet` with `gzip` is refused with `s3.source.config_invalid`: Parquet pages carry their own compression.

**Parquet.** Files are read with Apache Arrow Go (`apache/arrow-go/v18/parquet`, through `pqarrow`), one row group at
a time. Each row is one record whose payload is a JSON object, raw bytes like the `jsonl` and `cloudtrail` readers'
records, so every reader's payload is JSON text and each Parquet type has one fixed text encoding that a destination
or processor reads the same way whatever the source file. Values map without loss:

| Parquet (logical type) | JSON |
| --- | --- |
| null, at any level | `null` (an empty string, list or map stays `""`, `[]`) |
| `BOOLEAN` | `true` / `false` |
| `INT32`, `INT64`, `INT(8..64, signed)` | number, exact |
| `INT(8..64, unsigned)` | number, exact (up to 18446744073709551615) |
| `FLOAT`, `DOUBLE`, `FLOAT16` | number, shortest form that reads back to the same value; NaN and the infinities as `"NaN"`, `"Infinity"`, `"-Infinity"` |
| `DECIMAL(p, s)` (any physical type) | string with the exact value and `s` digits after the point, `"-1.23"` |
| `STRING`, `ENUM`, `JSON` | string; a value that is not valid UTF-8 fails the object |
| `BYTE_ARRAY`, `FIXED_LEN_BYTE_ARRAY` without a text type, `INTERVAL` | string, standard base64 |
| `UUID` | string, `8-4-4-4-12` hex |
| `DATE` | string, `YYYY-MM-DD` |
| `TIME(MILLIS/MICROS/NANOS)` | string, `HH:MM:SS` plus 3, 6 or 9 fraction digits (the unit's precision, always written) |
| `TIMESTAMP(isAdjustedToUTC=true, unit)` | string, `YYYY-MM-DDTHH:MM:SS` plus the unit's fraction digits and `Z` |
| `TIMESTAMP(isAdjustedToUTC=false, unit)` | the same without `Z` (a local date-time, not an instant) |
| `INT96` (legacy timestamp) | as `TIMESTAMP(true, NANOS)`; a value outside 1677 to 2262 fails the object |
| `LIST` | array, items in order |
| `MAP` | array of `{"key": k, "value": v}` in file order (a map's keys can be non-strings or repeat, which a JSON object cannot hold) |
| group (struct) | object, fields in schema order |

A date, time or timestamp outside the years 0000 to 9999, a time of day outside 00:00 to 24:00, two fields of one
group with the same name, nesting deeper than 64 levels, and any other type (an Arrow duration or interval restored
from a file's stored Arrow schema, a variant or geometry column) fail the object with `s3.reader.parquet_failed`:
nothing is coerced to fit.

Parquet is checked before it is decoded, and never read in part:

- a row group or column chunk that declares more than `reader.parquet.maxRowGroupBytes` (default 256 MiB, the largest
  row group Amazon Security Lake accepts) uncompressed, or a page whose header declares more, fails the object before
  anything is allocated for it; decoding one row group may allocate at most twice the bound, and more fails the object.
  The bound does not cover Go-heap memory the library allocates outside its allocator, nor the Thrift metadata: the
  footer is parsed with Thrift's default limits within the footer's length (at most the object's size), and each page
  header within the library's 4 MiB page-header limit, neither by `reader.parquet.maxRowGroupBytes`;
- a column chunk in a codec the library does not read (LZO, and LZ4 in the deprecated Hadoop framing) fails the
  object; UNCOMPRESSED, SNAPPY, GZIP, BROTLI, ZSTD and LZ4_RAW are read;
- a column chunk that declares fewer values than its row group has rows, or decodes to another number of values than
  the row group has rows, fails the object (it is never padded with nulls or cut);
- any decoding error, and any panic inside the library, fails the object.

Every Parquet failure names the row group (or the file's metadata) and the column. A row is one record, so the record
index is the row number in the file; positions resume after the last acknowledged row, inside a row group too.

A split record's key is `<object key>#<index>`, so records of one object do not collapse on a destination that upserts
by key. Its metadata adds `s3.key` (the object key), `s3.reader.index` (from 0) and `s3.reader.records` (the number of
records in the object), next to the object's own metadata. Snapshot records stay `snapshot`; in change capture every
record of a new object is a `create` and every record of an overwritten one an `update`. A delete is one `delete`
record with the object key, whatever the reader.

**Stale records downstream.** Because split records are keyed by index, a destination that upserts or deletes by key
does not see an object's history the way it sees one record per object:

- Deleting an object emits one `delete` record keyed `<object key>`, not `<object key>#<i>`. The records the object's
  lines or elements were written under stay in such a destination.
- Overwriting an object with one that holds fewer records emits `update` records for `#0` up to the new count only.
  The records past it (`#n` and up from the old version) stay.

Nothing is lost; the destination keeps records that no longer exist in the bucket. If that matters, key the records
by a field of their own payload with a processor, or have the destination's consumers treat `s3.key` and
`s3.reader.records` as the object's current extent.

**Positions and resume.** Every record of an object except the last carries a position inside the object: the
object's key, version id and ETag, the record's index, and the position of the object as a whole. The last record
carries the object's position exactly as the default reader would. So the source moves past an object only once its
last record is acknowledged, and after a restart it reads the same object version again (by version id, or by ETag in
an unversioned bucket) and continues after the last acknowledged record, then goes on with the next object. Resuming
never skips a record and, for records acknowledged before the restart, never delivers them again.

An object is decoded to its end before its first record is emitted. An object that does not decode (a line that is
not JSON, a truncated gzip stream, a CloudTrail file of another shape, a record larger than `reader.maxRecordBytes`)
stops the source with `s3.reader.<format>_failed` (`jsonl`, `cloudtrail`, `parquet`, `gzip` or `object`), naming the
record index, the byte offset where decoding stopped (in the decompressed stream with `gzip`, plus the offset in the
stored object; for Parquet the offset of the row group, plus the row group and the column) and the object by key hash
and version id. None of the object's records
are emitted, and none of a partial object is ever passed on as complete. The source does not skip the object: Conduit
has no source-side dead-letter queue yet, so the object can only go to a DLQ once the engine supports one. Fix or
remove the object (a `prefix` that leaves it out, or delete it) and restart the pipeline.

**A bad object makes the pipeline recover and fail in a loop.** Conduit treats a source error as recoverable, and with
the default `pipelines.error-recovery.max-retries: -1` (infinite) it restarts the pipeline, which reads the same object
and fails again, indefinitely. The pipeline shows as recovering, not stopped, and the error with its
`s3.reader.<format>_failed` code is in the log and the pipeline status after each attempt. Nothing is delivered past
the object, and nothing is lost. To get a pipeline that stays degraded instead, set a finite
`pipelines.error-recovery.max-retries` (for example 3): after that many restarts within
`pipelines.error-recovery.max-retries-window` the pipeline degrades and stops. `max-same-record-retries` does not help
here, because it counts nacks and a source error is not one. The lasting fix is a typed fatal error a connector can
return, ConduitIO/conduit#3791; until it ships, this applies to every coded stop of this connector, including the
`s3.reader.*` errors below.

Other errors while reading:

- `s3.reader.object_changed`: the pipeline stopped inside an object, and on restart that object version is deleted or
  (in an unversioned bucket) overwritten, so its remaining records cannot be read. The source stops instead of skipping
  them. Restore the version, or reset the pipeline's position (objects are delivered again).
- `s3.reader.cursor_out_of_range`: the saved position names a record past the end of its object. Reset the pipeline's
  position.
- `s3.reader.metadata_conflict`: the object has S3 user metadata named `s3.key`, `s3.reader.index` or
  `s3.reader.records`, which the reader sets on every record it splits. The source stops instead of overwriting it.
  Rename that metadata, or use `reader.format: object`.

Changing `reader.format` or `reader.compression` while the pipeline is inside an object delivers that whole object
again with the new reader (the warning `s3.reader.changed_mid_object`); later objects use the new reader. An object
with no records (an empty JSON-lines file, an empty `Records` array) produces no record.

After a restart inside an object, the rest of its records take their metadata (content type and S3 user metadata)
from the fresh read of that object version. User metadata of a version does not change, so this is the same unless the
store answers differently; `opencdc.readAt` is the time of the new read.

Memory: an object is held in memory while its records are emitted, as before. Every record of an object carries the
position of the object, so a position costs per record what it costs per object with the default reader, and a
reader puts many more records in flight: Conduit holds the position of every record in flight until it is
acknowledged. A change capture position is bounded by the format's hard limit on the early set (16384 entries, which
is also the most `cdc.maxEarlyObjects` accepts): about 80 + key length + 20 x `cdc.maxEarlyObjects` bytes, plus about
22 bytes per tracked upload. A cursor adds the key, version id and ETag again.

Worst case at the default settings (`cdc.maxEarlyObjects` 16384, `cdc.maxTrackedUploads` 256, keys of 1 KiB): about
16384 x 20 + 256 x 22 + 3 x 1024 + 80, roughly 340 KB per record in flight. Multiply by the records in flight:
1000 records is about 340 MB, 10000 about 3.4 GB. That worst case needs a full early set, which happens only when
more than 16384 new objects arrive within `lookbackPeriod`; snapshot positions are a few hundred bytes plus the
tracked uploads. On a busy bucket with objects that hold many records, lower `cdc.maxEarlyObjects` (positions shrink
by 20 bytes per entry) or bound the records in flight. A reader buffers at most about `reader.maxRecordBytes` of
decompressed input beyond the record it returns; the Parquet reader holds one decoded row group, bounded by
`reader.parquet.maxRowGroupBytes`. An object is decoded once to check it and once to emit it, so a Parquet object costs
two decodes.

Rollback: a position inside an object has a new format (v3). An older connector refuses it at `Open` with
`s3.source.position_invalid` instead of skipping the rest of the object; positions of an object's last record, and
every position of the default reader, keep the format older connectors read.

### Notification mode

`mode: notifications` reads S3 event notifications from SQS and reconciles them against the bucket listing from a
committed watermark (design: ConduitIO/conduit `docs/design-documents/20261214-security-data-connectors.md`, section
1b). Its settings are checked before anything runs:

- `notifications.reconcile: none` needs `notifications.allowUnreconciled: true`, because an object whose
  notification is lost is then never delivered;
- `notifications.routeCheck: skip` needs reconciliation;
- `reconcile.producer` is required. Only `other` is accepted today: `cloudtrail`, `vpc-flow-logs` and `logpush` are
  refused with `s3.reconcile.producer_unverified` until each producer's key layout has been verified against real
  objects, and `reconcile.prefixTemplate` is allowed only for those.

Reconciliation (on by default) finds the objects whose notification was lost: a purged queue, an expired message, a
routing change, downtime longer than the queue keeps messages.

- The position holds a watermark W: every object last modified before W has been delivered. Every
  `reconcile.interval`, a pass lists the prefix and delivers every object version modified from W minus
  `reconcile.margin` up to the store's clock minus `reconcile.settle` that no record delivered yet. W moves to that
  target only with the pass's last record, so it is committed only after every record of the pass is acknowledged.
  A crash mid-pass restarts from the old W and repeats the pass: duplicates, never a skip. Records read for
  notifications in the meantime carry the last committed W.
- W never passes the start of a multipart upload still in progress, because S3 stamps the completed object with
  the upload's start time. An upload in progress longer than `cdc.maxPendingUploadAge` stops the source with
  `s3.source.upload_past_max_age`, unless `cdc.allowMissedUploads` is set.
- Each position carries the set of object versions delivered since W minus `reconcile.margin` (about 20 bytes
  each), so neither a pass nor a duplicate notification delivers one twice. Entries are dropped as W moves. When
  the set is three quarters of `reconcile.maxTracked`, a pass runs early; if a pass that moved W leaves it full,
  the source stops with `s3.reconcile.set_limit`.
- With `reconcile.producer: other`, every pass lists the whole prefix. `Open` refuses a prefix holding more than
  `reconcile.maxListedObjects` object versions and delete markers, and a pass that finds more stops; both with
  `s3.reconcile.unbounded_listing`. Use a narrow prefix, or expire noncurrent versions.
- For a write-time producer with `reconcile.prefixTemplate` (none is verified yet), a pass lists the date prefixes
  from the date of W minus `reconcile.margin`, less `reconcile.templateTolerance`, to today plus the tolerance, and
  every notified key whose date is further than the tolerance from its event time, earlier or later, stops the
  source with `s3.reconcile.template_mismatch`.
- Deletes are reconciled from delete markers. A permanent delete of a version leaves no marker and is not found by
  reconciliation.

Intake:

- Notifications are read from `notifications.queueURL` in the configured `notifications.envelope`: `direct` (S3 to
  SQS, or SNS with raw message delivery), `sns` (SNS's envelope) or `eventbridge`. Keys are URL-decoded for S3 and
  SNS bodies and taken as they are from EventBridge, which does not encode them. Only `ObjectCreated` and
  `ObjectRemoved` events name objects to deliver; any other event or a body in another envelope stops the source
  with `s3.notification.unparseable`, and the message is not deleted.
- A message is deleted only after every record of every object it names is acknowledged. While its objects are
  read, its visibility is extended, at most to 12 hours from its first receive (the time already spent counts). A
  message received again is recognized by its id and not read again. An object that a reader splits into no record
  counts as handled once read, so a message whose objects are all empty is deleted at once.
- An old receipt handle can still delete a message, so the source relies on its ack gate and on one consumer per
  queue: run one pipeline per queue. Each run of the source writes a random run nonce into its positions and
  deletes a message only on the acknowledgment of a record it emitted itself, so a late acknowledgment of a record
  from an earlier run never deletes a message the current run has in flight. A notification for an object outside
  `aws.bucket` and `prefix` means the queue is shared or misrouted: the source stops with
  `s3.notification.foreign_object` and keeps the message rather than delete another consumer's notification.
  Route only this source's bucket and prefix to its queue.
- A notified object version that cannot be read stops the source with `s3.notification.object_missing` (or
  `s3.notification.object_overwritten` in an unversioned bucket declared immutable). It is never skipped.
- At `Open`, and every `notifications.verifyInterval`, the queue and routing are checked: a FIFO queue or missing
  routing for `ObjectCreated` (and `ObjectRemoved`, unless `notifications.objectsImmutable`) under the prefix is
  `s3.notification.unrouted`; a check that is denied is `s3.notification.route_unverifiable`; a redrive policy whose
  dead-letter queue is not `notifications.redriveQueueURL` is `s3.notification.queue_redrive`. A pipeline stopped
  longer than the queue keeps messages logs `s3.notification.retention_exceeded` (with reconciliation) or stops
  with it (without). The oldest message received above half the retention period logs
  `s3.notification.retention_at_risk`; that age is a lower bound on the queue's oldest message.
- `notifications.start: now` skips the objects already in the bucket (a named opt-in); the default runs the
  snapshot first.
- Notification mode needs static keys (`aws.accessKeyId`, `aws.secretAccessKey`); with ambient credentials `Open`
  refuses with `s3.notification.ambient_unsupported`.

Positions of notification mode have a new format (v4). Listing mode refuses one with
`s3.source.mode_switch_unsupported`; a connector older than this one refuses it with `s3.source.position_invalid`.

**Switching from listing mode requires a reset.** A listing pipeline in change capture cannot switch to
notification mode in place: `Open` refuses its position with `s3.source.mode_switch_requires_reset`, and a listing
snapshot in progress with `s3.notification.mode_switch_mid_snapshot`. Reset the pipeline's position; notification
mode then starts from a new snapshot, and objects already delivered are delivered again. The reason is listing
mode's gap (see _Change Data Capture (CDC)_ above): an object that becomes visible in a listing more than
`lookbackPeriod` after its `LastModified` can be missed, and notification mode starting at the listing watermark
would never deliver it. Decided by DeVaris on 2026-12-15.

### Record Keys

The S3 object key uniquely identifies the objects in an Amazon S3 bucket, which
is why a record key is the key read from the S3 bucket. With a reader that splits
objects, the key is `<object key>#<index>` (see above).

## Destination

The S3 Destination Connector connects to an S3 bucket with the provided
configurations, using `aws.bucket`, `aws.accessKeyId`,`aws.secretAccessKey` and
`aws.region`. If the permissions fail, the connector will not be ready for
writing to S3.

### Writes and delivery

Every batch the SDK hands to the destination (`sdk.batch.size` records, or
fewer after `sdk.batch.delay`; defaults: 1000 records, 1s) is written
with one `PutObject` per object, and the records are acknowledged only after
`PutObject` succeeded. Delivery is at-least-once: a batch that is retried
after a failure or a restart is written again as a new object, so a reader
can see a record twice, never zero times. Object names are
`<UnixNano>-<writer id>-<counter>.<ext>`: the write time in nanoseconds (so
objects still sort by write time), a random 16-hex-character id per
destination instance, and that instance's write counter. They are unique by
construction, also across pipelines or Conduit instances writing to the same
bucket and prefix in the same clock tick, and not deterministic (a retried
batch gets a new name). With `conditionalWrites` (default true) every
`PutObject` carries `If-None-Match: *`, so a store never replaces an existing
object. The records of a refused write are not acknowledged:

- `s3.destination.key_exists` (412): the key exists. Either another writer
  used it, or the AWS SDK retried this writer's own `PutObject` after the
  response to a successful first attempt was lost; in that case the records
  are already stored, and redelivering them writes a duplicate under a new
  key (at-least-once, nothing is lost).
- `s3.destination.conditional_conflict` (409): a conflicting operation on
  the key was in progress. Transient; a retry writes under a new key.
- `s3.destination.conditional_writes_unsupported`: the store rejects the
  header (501, or a 400/405 that names it). Set `conditionalWrites: false`;
  keys stay unique by construction.

**Open probe.** A store that ignores `If-None-Match` would overwrite silently,
so at Open the destination writes a probe object
`<prefix>/.conduit-probe/<uuid>` twice with `If-None-Match: *` and expects
the second write to be refused with 412. Anything else refuses to open:
`s3.destination.conditional_writes_ignored` (the second write succeeded;
the store is named in the error) or `s3.destination.conditional_probe_failed`
(the probe could not be classified, for example `s3:PutObject` is denied
under `.conduit-probe/`). The probe is deleted again; if the credentials
may not delete, Open still succeeds, logs
`s3.destination.probe_not_deleted` with the key, and the few-byte object
stays (a lifecycle rule on `.conduit-probe/` removes it; on a versioned
bucket the probe leaves a noncurrent version and a delete marker; on an
object-lock bucket the locked probe version stays until its retention ends,
one per Open). The key shape `<prefix>/.conduit-probe/<uuid-v4>` is
reserved: the source skips exactly that shape (logged at debug level as
`s3.source.probe_object_skipped`) and emits every other key, including
other objects under a directory named `.conduit-probe`. The destination
never writes that shape, because its object names are
`<UnixNano>-<writer id>-<counter>.<ext>`, and it refuses with
`s3.destination.reserved_key` if one ever would. The probe costs
two PUT requests and one DELETE per Open and is not cached across Opens.
`conditionalWrites: false` is the opt-out for a store that ignores the
header; it sends plain PutObjects and turns the probe off, and Open logs
`s3.destination.conditional_writes_off`. The store then overwrites an
existing key silently. Keys are unique by construction, so a redelivered
batch is written as a new object (a duplicate, never a loss); only a key
collision would overwrite an acknowledged object.

### Formats

- `json`: one JSON object per line with `Operation`, `Position`, `Payload`,
  `Key` and `Metadata`, and `Before` when the record carries a before image
  (`Payload.Before`, the old row of an update or delete); payload, before
  and key are JSON strings. A record whose key, payload, before image,
  position or metadata is not valid UTF-8 is refused with the error
  `s3.destination.invalid_utf8` instead of being stored with replaced bytes.
- `parquet`: the same fields as string columns. An object in which any
  record carries a before image has one more column, `before` (null for
  records without one); other objects are unchanged. With
  `format.parquet.typed: true`, the payload is a typed column instead (see
  below).
- `bytearray`: the payload bytes of every record, unchanged, each followed
  by `format.bytearray.separator` (default a newline). Structured payloads
  are written as their JSON encoding. A record without a payload (a delete,
  a Kafka tombstone) or with an empty one is refused with the error
  `s3.destination.null_value`; drop such records with a `filter` processor
  if they are expected. A Kafka tombstone arrives as an empty value, so an
  empty Kafka value cannot be told apart from it and is refused too. The
  separator is not escaped inside payloads: a payload that contains it
  cannot be split back unambiguously (as with Kafka Connect's
  `ByteArrayFormat`). Bytearray cannot store a before image: a record that
  carries one is refused with `s3.destination.before_image_unrepresentable`
  unless `format.allowBeforeImageLoss: true` accepts writing it without its
  old row. The same applies to `layout: security-lake`.

Up to v0.17.0 no format stored the before image: the old row of every
update and delete that carried one was dropped without an error (#1030).

`compression` is `none` or `gzip` for `json` and `bytearray` (gzip appends
`.gz` to the extension and sets the content type to `application/gzip`), and
`none`, `gzip` (default), `snappy` or `zstd` for `parquet`, where it is the
column codec.

#### Typed Parquet (`format.parquet.typed`)

Off by default; the default Parquet output is unchanged (byte for byte, see
`destination/format/default_parquet_test.go`). With `format.parquet.typed:
true`, each object has the columns `operation`, `position`, `key` and
`metadata` as before, and a `payload` column whose type comes from the
record's payload schema: the `opencdc.payload.schema.subject` and `.version`
metadata, resolved in Conduit's schema registry. The payload must be decoded
with its schema, which the SDK does by default
(`sdk.schema.extract.payload.enabled`). Records with different payload
schemas go to different objects. A delete has a null payload. An object in
which any record carries a before image has a `before` column of the same
type as `payload` (null for records without one); a before image that is
raw bytes is refused with `s3.destination.parquet_payload_not_structured`.

| Avro | Parquet (Arrow) |
| --- | --- |
| `boolean`, `int`, `long` | `bool`, `int32`, `int64` |
| `float`, `double` | `float32`, `float64`; a JSON number (how connector protocol v3 delivers decimals) only when the column holds it exactly, so `0.1` and `9007199254740993` are refused for `double` |
| `string`, `enum`, `uuid` | `utf8` |
| `bytes`, `fixed(n)` | `binary`, `fixed_size_binary(n)` |
| `decimal(p, s)` | `decimal128(p, s)`, or `decimal256` above precision 38 |
| `date`, `time-millis`, `time-micros` | `date32`, `time32[ms]`, `time64[us]` |
| `timestamp-millis/-micros/-nanos` | `timestamp[ms/us/ns, UTC]` |
| `local-timestamp-*` | `timestamp` without a time zone |
| `record`, `array`, `map` | `struct`, `list`, `map<utf8, ...>` |
| `["null", T]` | nullable `T` |

Nothing is coerced (invariant 6). These records fail, and are nacked with the
records after them, while the records before them are written and acked:

| Code | When |
| --- | --- |
| `s3.destination.parquet_schema_missing` | the record has no payload schema |
| `s3.destination.parquet_schema_unsupported` | the schema has no exact Parquet type: a union of two non-null types, a recursive record, an empty record, the `duration` logical type, a schema that is not Avro or not a record |
| `s3.destination.parquet_value_mismatch` | a value does not fit its column exactly: the wrong type, an integer out of range, a float or JSON number the column cannot hold exactly, a decimal with more fraction digits than the scale or more digits than the precision, a time finer than the column's unit, a date with a time of day, an enum value that is not a symbol, a fixed value of the wrong size, a field the schema does not have, a missing field that is not nullable |
| `s3.destination.parquet_payload_not_structured` | the payload is raw bytes (schema decoding is off) |

The error names the column path (for example `payload.actor.user.uid`) and
the rule, never the value. A schema registry error is not a record's fault:
the batch stops at that record and nothing from there on is written.

When a record is refused, the records before it in the batch are written as
one object and acked, the refused record and the ones after it are nacked
(to the DLQ, if one is configured).

### Coming from the Kafka Connect S3 sink

- `ByteArrayFormat` is `format: bytearray`; `format.bytearray.separator` and
  `format.bytearray.extension` have the same meaning (Kafka Connect's
  extension default is `.bin` as well).
- `JsonFormat` for topics with JSON values is `format: bytearray` with
  `format.bytearray.extension: .json`: the stored bytes are the record
  values. Kafka Connect re-serializes values through its converter, so
  whitespace and key order can differ, and `schemas.enable=true` envelopes
  are not produced.
- `s3.compression.type: gzip` is `compression: gzip`; `parquet.codec` is
  `compression` with `format: parquet` (Kafka Connect defaults to snappy,
  this connector to gzip).
- `behavior.on.null.values` other than `fail` has no counterpart.

### Server-side encryption

By default the destination sends no server-side encryption header, so the
bucket's default encryption applies. On AWS every bucket encrypts new
objects with SSE-S3 unless it is configured otherwise, and a bucket whose
default is SSE-KMS gets SSE-KMS objects. An S3-compatible store without a
default encryption configuration stores objects unencrypted. When
`aws.serverSideEncryption` is empty, `Open` reads the bucket's default
encryption (`GetBucketEncryption`, permission
`s3:GetEncryptionConfiguration`) and logs a warning with the code
`s3.destination.bucket_unencrypted` if there is none. It never refuses to
start; without the permission the check is skipped (debug log).

Set `aws.serverSideEncryption` to `AES256`, `aws:kms` or `aws:kms:dsse` to
request a mode explicitly, and `aws.sseKmsKeyId` to pick the KMS key for the
two KMS modes. An explicit mode overrides the bucket default.

Upgrading from v0.9.5 or earlier: those versions sent `AES256` on every
write, whatever the bucket default was, so an SSE-KMS bucket default was
silently replaced by SSE-S3 (#1047). To keep the old behavior, set
`aws.serverSideEncryption: AES256`.

### Partitioning (Kafka Connect S3 sink layout)

`partitioner` selects the directory layout under `prefix`:

| `partitioner` | Object key |
| --- | --- |
| `none` (default) | `<prefix>/<UnixNano>.<ext>` |
| `default` | `<prefix>/<collection>/partition=<kafka.partition>/<UnixNano>.<ext>` |
| `field` | `<prefix>/<collection>/<field>=<value>/.../<UnixNano>.<ext>` |
| `time`, `hourly`, `daily` | `<prefix>/<collection>/<time formatted with partitioner.pathFormat>/<UnixNano>.<ext>` |

`<collection>` is the `opencdc.collection` metadata, which `builtin:kafka`
sets to the topic, so with `prefix: topics` the directories are the ones the
Kafka Connect S3 sink writes, and tables or partition projections defined
over them keep working. `partitioner.pathFormat` takes Kafka Connect's
`path.format` syntax (numeric fields only), for example
`'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH`. `hourly` and `daily` are Kafka
Connect's `HourlyPartitioner` and `DailyPartitioner`. Partition values are
escaped the way Hive escapes path names (`/` becomes `%2F`).

A batch is split into one object per directory. If one of those writes
fails, the records before the first record of the failed object are
acknowledged and the rest are nacked with the error: the pipeline stops,
or, with a dead-letter queue configured, those records go to it. Nothing is
acknowledged that is not stored. A restart delivers the nacked records
again, and records of objects that were already written can then be stored
twice (at-least-once). A record without the value its partitioner needs
(no collection, no `kafka.partition`, no `opencdc.createdAt`, a missing or
null field) is never written under an empty partition: it fails with the
error code `s3.destination.partition_value`.

An invalid partitioner configuration is refused when the configuration is validated, with the error code
`s3.destination.partitioner_config`; the error names the setting and the fix. Examples: a `partitioner.fields`,
`partitioner.pathFormat` or `partitioner.duration` set for a partitioner that does not use it, `time` without
`partitioner.pathFormat` or with a `partitioner.duration` under 1s, an unparsable `pathFormat`, and an unknown
`partitioner`.

Differences from Kafka Connect's `FieldPartitioner` that a reader of the
layout can notice:

- a null field fails the record (`s3.destination.partition_value`); Kafka
  Connect writes it under `field=null`;
- values are escaped as Hive escapes path names (`/` becomes `%2F`, `=`
  becomes `%3D`, and so on); Kafka Connect writes them unescaped, so a
  value with `/` there becomes extra directory levels;
- numbers keep the text they have in a raw JSON payload (`5`, `5.0`,
  `1e3` stay as written), and a number in structured data is written in its
  shortest form (`5` for 5.0). Kafka Connect writes the Java string of the
  converted value (`5.0` for a double, `1000.0` for `1e3`), so a double
  field with a whole value can land in `field=5` here and `field=5.0`
  there.

`builtin:kafka` does not set `kafka.partition` yet, so `partitioner: default`
needs it set by a processor until it does.

### Amazon Security Lake (`layout: security-lake`)

`layout: security-lake` writes OCSF events into Amazon Security Lake custom sources (design: ConduitIO/conduit
`docs/design-documents/20261214-security-data-connectors.md`, section 2b; premises verified on a real Security
Lake in ConduitIO/conduit#3807). Records are OCSF 1.3.0 events, structured or a JSON object as raw bytes, with no
record schema.

```yaml
format: parquet
layout: security-lake
aws.bucket: aws-security-data-lake-<region>-<uid>
aws.region: us-west-1
securityLake.sources: "3002:okta-auth:1.0"   # <class_uid>:<sourceName>:<sourceVersion>, one per class
securityLake.accountId: "123456789012"
```

- **Where objects go.** `ext/<sourceName>/<sourceVersion>/region=<r>/accountId=<a>/eventDay=<YYYYMMDD>/`, the
  location Security Lake gives each custom source; `eventDay` is the UTC day of the record's own `time`. One
  object holds one class. `prefix` and `partitioner` cannot be set.
- **Columns.** Typed Parquet from the OCSF 1.3.0 schema of the record's `class_uid` (zstd by default, or
  `compression: snappy`). `unmapped`, any other generic object, `json_t` values and objects nested deeper than
  four levels are written as their JSON encoding (a map of JSON strings for `unmapped`), so nothing is lost.
- **Refusals.** Security Lake accepts any class and OCSF version under a source and merges them into the source's
  table, so the connector refuses what does not belong. Each refusal fails that record (nack, so the DLQ policy
  applies); the records before it are written and acknowledged. As with every SDK destination, the records after
  a refused one in the same batch are nacked with it, valid or not, and delivered again after a restart.

  | Code | Meaning and fix |
  | --- | --- |
  | `securitylake.schema_missing` | `metadata.version` or `class_uid` is missing, or names no built-in schema (only OCSF 1.3.0). Map the event to OCSF 1.3.0. |
  | `securitylake.ocsf_version_unsupported` | `metadata.version` is above 1.3, which Security Lake does not take. Use a 1.3.0 mapping. |
  | `securitylake.class_unrouted` | No custom source is configured for the class. Add one to `securityLake.sources`. |
  | `securitylake.time_missing` | `time` is missing or not epoch milliseconds. Ingest time is never used. |
  | `securitylake.account_mismatch` | `cloud.account.uid` differs from `securityLake.accountId`. Route the record to that account's destination. A record without an account goes to `accountId=external`. |
  | `securitylake.schema_mismatch` | A value does not fit its column (the message names the column and the rule), an attribute is not in the class, or a string is not valid UTF-8. Fix the mapping. |
  | `securitylake.record_too_large` | The record alone encodes to more than the 64 MiB object bound. Trim it (for example a large `raw_data`) before the destination. |

- **Window and object size.** Set `sdk.batch.size: 100000` and `sdk.batch.delay: 5m` (100000 typed events are
  about 64 MiB at the 680 bytes per event measured in ConduitIO/conduit#3807). The destination's general defaults
  (1000 records, 1 second) would cut objects of well under 1 MB, which Security Lake handles but at a high cost
  per event. On the classic engine the SDK batches with these settings; on arch-v2 the engine batches with the
  pipeline's settings and hands the connector none. The layout never changes them. It logs
  `securitylake.small_objects` at Open when the settings it sees are below the recommended values, and
  `securitylake.batch_unseen` when it sees no batching (always on arch-v2, where it cannot check). Objects are cut
  at 64 MiB: arch-v2 stops a pipeline whose destination acknowledges nothing for one minute
  (`pipeline.destination_withheld_acks`), and encoding a 256 MB typed OCSF object alone took about 32 s on a fast
  machine. On arch-v2 keep `sdk.batch.size` so that a flush encodes and uploads well under a minute. Records are
  acknowledged only after the `PutObject` of every object that holds them; a restart redelivers the rest
  (duplicates under new keys, never an overwrite).
- **No Open probe.** The conditional-write probe is not written under a lake location: the custom source's role
  cannot delete it, and the lake's lifecycle rule does not cover it. Every `PutObject` still sends
  `If-None-Match: *`, and no ACL header.
- **Credentials.** Security Lake gives each custom source a role to assume with an external ID; assume-role
  settings come in a later release. The role's sessions last one hour.
- **Retention.** The lake expires objects by when they were written, not by `eventDay`, so a late event lives the
  full retention from its write.<!-- /readmegen:description -->

## Authentication

There are two ways to authenticate.

**Static keys.** Set both `aws.accessKeyId` and `aws.secretAccessKey` in the
pipeline. They work with any `aws.endpoint`, as before. Setting only one of the
two is an error (`connector.credentials_incomplete`); it never falls back to
the host's identity.

**Ambient credentials (the AWS default credential chain).** Leave both keys
unset and the connector uses the Conduit host's AWS identity: environment
variables, shared config and SSO, web identity (IRSA on EKS), the ECS task role
or the EC2 instance role. Because a pipeline would then act as the Conduit host,
this only works when the Conduit operator allows it in `conduit.yaml`:

```yaml
connectors:
  ambient-credentials:
    enabled: true
    allow-resources: ["acme-ingest-prod"]            # exact bucket names, required
    allow-endpoints: ["https://minio.internal:9000"] # only if aws.endpoint (or AWS_ENDPOINT_URL*) is set
```

Rules under ambient credentials:

- The pipeline must use the built-in connector, `builtin:s3`. A standalone or
  registry-installed copy of this connector gets no operator policy and refuses.
- `aws.bucket` must be listed exactly. Access-point ARNs and aliases
  (`arn:...`, `-s3alias`, `--ol-s3`, `--op-s3`, `--x-s3`, `.mrap`) are refused.
- A custom endpoint, from `aws.endpoint`, `AWS_ENDPOINT_URL_S3`,
  `AWS_ENDPOINT_URL` or a shared-config profile, must be https and listed
  exactly. With no custom endpoint, the SDK's regional AWS endpoint is used.
- Redirects to another host or to http are refused; link-local and metadata
  addresses (for example `169.254.169.254`) are never dialed.
- `aws.region` must contain only lower-case letters, digits and dashes.
- AWS error text shown in the pipeline has role ARNs and account IDs removed;
  the full text is in the Conduit log.

Without the operator setting, a pipeline with no keys fails at configure time
with `connector.ambient_credentials_disabled` and no AWS call is made.
Credentials from the chain are resolved on the first request: a host with no
credentials fails at `Open` (source) or on the first write (destination), and
nothing is acknowledged. Scope the host role's IAM policy to the listed buckets;
the allowlist does not replace it. See Conduit's
[ambient credentials runbook](https://github.com/ConduitIO/conduit/blob/main/docs/operations/ambient-credentials.md).

### Dialer supplied by the host

When the host that runs the connector puts a dialer on the context of the call
that builds the S3 client (`dialer.WithDialContext` from
`github.com/conduitio/conduit-commons/dialer`), every network connection the
connector opens goes through it: the S3 requests of the source and the
destination, and the credential providers (STS for AssumeRole and web identity,
SSO, EC2 instance metadata, the container credentials endpoint). The dialer is
read once, when the client is built. Without one the connector behaves as
before.

With a host dialer the connector no longer applies its own dial-time address
refusal, which only runs inside a `net.Dialer`; the host dialer decides which
addresses it connects to. The redirect and endpoint checks stay in place. While
a host dialer is in use, `AWS_DEFAULTS_MODE` is not applied.

## Source Configuration Parameters

<!-- readmegen:source.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "s3"
        type: source
        settings:
          # the AWS S3 bucket name.
          # Type: string
          # Required: yes
          aws.bucket: ""
          # the AWS S3 bucket region
          # Type: string
          # Required: yes
          aws.region: ""
          # AWS access key id. Optional, but must be set together with
          # aws.secretAccessKey. When both are unset the connector uses the
          # Conduit host's ambient AWS identity (the AWS SDK default credential
          # chain: environment, shared config and SSO, web identity/IRSA, ECS
          # and EC2 roles), but only if the Conduit operator enabled
          # connectors.ambient-credentials and listed the bucket, and only as
          # the built-in connector (builtin:s3). Otherwise the connector refuses
          # with connector.ambient_credentials_disabled.
          # Type: string
          # Required: no
          aws.accessKeyId: ""
          # An IAM role to assume with aws.accessKeyId and aws.secretAccessKey
          # as the base credentials, for example the role Amazon Security Lake
          # gives a custom source. The connector assumes it at Open (a refusal
          # stops it with s3.auth.assume_role_failed) and refreshes the
          # credentials before they expire. Requires the static keys; not
          # combined with ambient credentials. With aws.endpoint set, STS is
          # called at that endpoint.
          # Type: string
          # Required: no
          aws.assumeRole.arn: ""
          # The external ID the role's trust policy requires (Security Lake sets
          # one for each custom source). Only with aws.assumeRole.arn.
          # Type: string
          # Required: no
          aws.assumeRole.externalId: ""
          # The endpoint to connect to. Set this when using an S3-compatible
          # object store such as MinIO (for example http://localhost:9000).
          # Leave empty to use the default AWS endpoints. The AWS_ENDPOINT_URL
          # environment variable is also honored when this is empty. Note that
          # an http:// endpoint sends every request, including the SigV4
          # Authorization header that carries the access key ID, in the clear:
          # use https:// for anything that is not on localhost.
          # Type: string
          # Required: no
          aws.endpoint: ""
          # Use path-style addressing (http://endpoint/bucket/key) instead of
          # virtual-hosted addressing (http://bucket.endpoint/key). Set this to
          # true when using an S3-compatible store that does not support
          # virtual-hosted addressing. The default MinIO setup (started without
          # MINIO_DOMAIN) is one: it ignores the bucket in the host name and
          # takes the first path segment as the bucket instead. What comes back
          # depends on the key: with a prefix configured the remaining segments
          # are still a key, so PutObject fails with a 404 NoSuchBucket; without
          # a prefix there is no key left and MinIO answers with a 400
          # MalformedXML. Leave false for AWS S3.
          # Type: bool
          # Required: no
          aws.pathStyle: "false"
          # AWS secret access key. Optional, but must be set together with
          # aws.accessKeyId. See aws.accessKeyId for ambient credentials.
          # Type: string
          # Required: no
          aws.secretAccessKey: ""
          # UNSAFE, can lose change events. Change capture in listing mode (the
          # default mode) misses, with no error: (b) an object that becomes
          # visible later than lookbackPeriod after its LastModified (replica
          # lag, a slow PUT, a restore); (c) an identical re-put within the same
          # second; (e) in a versioned bucket, intermediate versions written
          # within one poll (only the latest is emitted); (f) an undelete, or a
          # permanent delete of the latest version. Open refuses listing mode
          # with the error code s3.source.listing_lossy unless this is true. Use
          # mode: notifications for lossless change capture
          # (ConduitIO/conduit-connector-s3#1183).
          # Type: bool
          # Required: no
          cdc.allowLossyListing: "false"
          # UNSAFE, can lose data. A multipart upload older than
          # cdc.maxPendingUploadAge that the source cannot track is refused by
          # default: the source stops with the error code
          # s3.source.upload_past_max_age, because if the upload completes its
          # object is missed. true logs it (code s3.source.stale_upload_ignored)
          # and goes on; the object of such an upload is then silently not
          # delivered.
          # Type: bool
          # Required: no
          cdc.allowMissedUploads: "false"
          # UNSAFE, loses deletes and updates. Change capture on a bucket
          # without versioning reports a delete never and an overwrite as a
          # create, so Open refuses such a bucket (and a bucket whose versioning
          # cannot be read) with the error code s3.source.bucket_unversioned.
          # Enable versioning on the bucket (needs s3:GetBucketVersioning to
          # verify), or set this to true to accept that deletes are not captured
          # and overwrites arrive as creates.
          # Type: bool
          # Required: no
          cdc.allowUnversionedBucket: "false"
          # The largest number of new objects delivered before they settle (the
          # early set kept in every position, about 20 bytes per object). A
          # bucket written faster than cdc.maxEarlyObjects / lookbackPeriod gets
          # the excess up to lookbackPeriod later. Memory: positions take up to
          # records in flight x (80 + key length + 20 x this) bytes. 0 delivers
          # everything only once settled. At most 16384. The default delivers a
          # burst of the SDK acceptance suite's maximum batch (10000) at once
          # instead of deferring it for lookbackPeriod.
          # Type: int
          # Required: no
          cdc.maxEarlyObjects: "16384"
          # Multipart uploads initiated longer ago than this are not tracked (an
          # abandoned upload would otherwise occupy a slot forever). One that
          # cannot be tracked and reaches this age stops the source with the
          # error code s3.source.upload_past_max_age, because its object would
          # be missed if it completed; abort it, add an
          # AbortIncompleteMultipartUpload lifecycle rule with
          # DaysAfterInitiation at most this, raise this, or set
          # cdc.allowMissedUploads. Must be at least lookbackPeriod.
          # Type: duration
          # Required: no
          cdc.maxPendingUploadAge: "24h"
          # The memory budget, in bytes, for the settled objects one poll
          # delivers (a catch-up after downtime continues on the next poll).
          # Type: int
          # Required: no
          cdc.maxSettledBytesPerPoll: "67108864"
          # The largest number of long-running multipart uploads tracked in a
          # position. When more run at once, the oldest untracked one delays
          # settling until a slot frees up. At most 10000.
          # Type: int
          # Required: no
          cdc.maxTrackedUploads: "256"
          # Track in-progress multipart uploads, so that an upload running
          # longer than lookbackPeriod is not missed (AWS stamps the completed
          # object with the time the upload started). Needs
          # s3:ListBucketMultipartUploads. UNSAFE when false, can lose data:
          # such an upload is silently missed. Open refuses false with the error
          # code s3.source.multipart_hold_disabled unless cdc.allowMissedUploads
          # is true too.
          # Type: bool
          # Required: no
          cdc.multipartHold: "true"
          # The late-visibility tolerance of change capture. An object is
          # "settled" once it is older than this (by the store's clock); the
          # source assumes that no object becomes visible in listings later than
          # this after its LastModified (replication lag, a slow PUT and clock
          # skew between store nodes must stay below it; multipart uploads are
          # tracked separately). New objects are delivered at once while they
          # fit cdc.maxEarlyObjects, the rest when they settle, so this is also
          # the maximum extra latency on a busy bucket. Positions resume exactly
          # whatever the value. 30s or more is supported; 1s to 29s is
          # deprecated (a warning; rejected in a later release); above 24h is
          # rejected. Any value, 0 included, is lossy for an object visible
          # later than this: listing mode needs cdc.allowLossyListing (see
          # there).
          # Type: duration
          # Required: no
          lookbackPeriod: "5m"
          # How the source finds new objects. listing (the default) lists the
          # bucket every pollingPeriod; it can miss change events (see
          # cdc.allowLossyListing) and Open refuses it unless
          # cdc.allowLossyListing is true. notifications reads S3 event
          # notifications from an SQS queue and reconciles against the bucket
          # listing (see "Notification mode").
          # Type: string
          # Required: no
          mode: "listing"
          # UNSAFE, can lose data. Required with notifications.reconcile none:
          # an object whose notification is lost (queue purged, message expired,
          # routing changed) is then never delivered.
          # Type: bool
          # Required: no
          notifications.allowUnreconciled: "false"
          # How notifications reach the queue: direct (S3 to SQS), sns (S3 to
          # SNS to SQS) or eventbridge (S3 to EventBridge to SQS). Configured,
          # never guessed (notification mode).
          # Type: string
          # Required: no
          notifications.envelope: ""
          # The objects are never overwritten (log buckets usually are not).
          # Lets notification mode read an unversioned bucket, where an
          # overwrite between a notification and the read would deliver the new
          # bytes.
          # Type: bool
          # Required: no
          notifications.objectsImmutable: "false"
          # The URL of the SQS queue that receives the bucket's event
          # notifications (notification mode).
          # Type: string
          # Required: no
          notifications.queueURL: ""
          # watermark (the default) reconciles notifications against the bucket
          # listing from a committed watermark, which delivers objects whose
          # notifications were lost. none turns reconciliation off and needs
          # notifications.allowUnreconciled.
          # Type: string
          # Required: no
          notifications.reconcile: "watermark"
          # The URL of the queue's redrive dead-letter queue, read as a second
          # input. A queue with a redrive policy is refused unless this is set
          # (notification mode).
          # Type: string
          # Required: no
          notifications.redriveQueueURL: ""
          # verify (the default) checks that the bucket routes its notifications
          # to the queue. skip is the named way past a routing check that cannot
          # run (for example a bucket in another account); it requires
          # reconciliation (notification mode).
          # Type: string
          # Required: no
          notifications.routeCheck: "verify"
          # Where a new pipeline starts (notification mode). snapshot (the
          # default) delivers the objects already in the bucket first, then the
          # notified ones. now skips the existing objects and delivers only what
          # is notified from now on (a named opt-in, approved by DeVaris on
          # 2026-12-15).
          # Type: string
          # Required: no
          notifications.start: "snapshot"
          # How often the queue's redrive policy, retention and the bucket's
          # routing are checked again (notification mode).
          # Type: duration
          # Required: no
          notifications.verifyInterval: "10m"
          # polling period for the CDC mode, formatted as a time.Duration
          # string.
          # Type: duration
          # Required: no
          pollingPeriod: "1s"
          # the S3 key prefix.
          # Type: string
          # Required: no
          prefix: ""
          # Decompression applied to an object before reader.format: none (the
          # default) or gzip. gzip works with object, jsonl and cloudtrail, not
          # with parquet (refused with s3.source.config_invalid). A corrupt or
          # truncated gzip stream stops the source with the error code
          # s3.reader.gzip_failed.
          # Type: string
          # Required: no
          reader.compression: "none"
          # How an object is split into records. object (the default) emits the
          # whole object as one record, as before. jsonl emits one record per
          # line holding a JSON value. cloudtrail emits one record per element
          # of a CloudTrail log file's Records array. parquet emits one record
          # per row, as a JSON object (the value mapping is in the README). An
          # object that does not decode to its end stops the source with the
          # error code s3.reader.<format>_failed, naming the record index and
          # the byte offset; none of its records are emitted.
          # Type: string
          # Required: no
          reader.format: "object"
          # The largest record a reader emits, in bytes (with reader.format
          # object and gzip, the largest decompressed object). A larger record
          # stops the source with s3.reader.<format>_failed. It also bounds the
          # decompressed input a reader buffers. 0 is the default.
          # Type: int
          # Required: no
          reader.maxRecordBytes: "67108864"
          # The memory bound of the parquet reader, in bytes. A row group or
          # column chunk that declares more than this uncompressed, or a page
          # whose header declares more, fails the object with
          # s3.reader.parquet_failed before anything is allocated for it, and
          # decoding one row group may allocate at most twice this. The default,
          # 256 MiB, is the largest row group Amazon Security Lake accepts. 0 is
          # the default.
          # Type: int
          # Required: no
          reader.parquet.maxRowGroupBytes: "268435456"
          # How often a reconciliation pass runs.
          # Type: duration
          # Required: no
          reconcile.interval: "10m"
          # How far below the watermark a pass lists (late-visible objects).
          # Type: duration
          # Required: no
          reconcile.margin: "5m"
          # The most object versions and delete markers under the prefix that
          # reconciliation lists in full each pass. Open refuses a larger
          # prefix, and a pass that finds more stops, with
          # s3.reconcile.unbounded_listing.
          # Type: int
          # Required: no
          reconcile.maxListedObjects: "100000"
          # The largest delivered set kept in every position (about 20 bytes per
          # object version delivered since the watermark). Over it the source
          # runs a pass early; if that does not bring it under, it stops with
          # s3.reconcile.set_limit. At most 65536.
          # Type: int
          # Required: no
          reconcile.maxTracked: "16384"
          # The date layout of the keys, for example
          # AWSLogs/<account>/CloudTrail/<region>/{YYYY}/{MM}/{DD}/. Tokens:
          # {YYYY}, {MM}, {DD}, optionally {HH}.
          # Type: string
          # Required: no
          reconcile.prefixTemplate: ""
          # What writes the objects: cloudtrail, vpc-flow-logs or logpush
          # (producers whose keys are dated by write time), or other. Only a
          # declared write-time producer may use reconcile.prefixTemplate; with
          # other the prefix is listed in full. A producer whose key layout has
          # not been verified yet is refused with
          # s3.reconcile.producer_unverified.
          # Type: string
          # Required: no
          reconcile.producer: ""
          # How old an object must be before a pass considers it settled.
          # Type: duration
          # Required: no
          reconcile.settle: "5m"
          # The time zone of the dates in reconcile.prefixTemplate.
          # Type: string
          # Required: no
          reconcile.templateTimeZone: "UTC"
          # How far a notified key's template date may be from the
          # notification's event time, earlier or later, before the source stops
          # with s3.reconcile.template_mismatch.
          # Type: duration
          # Required: no
          reconcile.templateTolerance: "24h"
          # Maximum delay before an incomplete batch is read from the source. 0
          # returns what is already queued without waiting.
          # Type: duration
          # Required: no
          sdk.batch.delay: "0s"
          # Maximum size of batch before it gets read from the source.
          # Type: int
          # Required: no
          sdk.batch.size: "0"
          # Specifies whether to use a schema context name. If set to false, no
          # schema context name will be used, and schemas will be saved with the
          # subject name specified in the connector (not safe because of name
          # conflicts).
          # Type: bool
          # Required: no
          sdk.schema.context.enabled: "true"
          # Schema context name to be used. Used as a prefix for all schema
          # subject names. If empty, defaults to the connector ID.
          # Type: string
          # Required: no
          sdk.schema.context.name: ""
          # Whether to extract and encode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "false"
          # The subject of the key schema. If the record metadata contains the
          # field "opencdc.collection" it is prepended to the subject name and
          # separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.key.subject: "key"
          # Whether to extract and encode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "false"
          # The subject of the payload schema. If the record metadata contains
          # the field "opencdc.collection" it is prepended to the subject name
          # and separated with a dot.
          # Type: string
          # Required: no
          sdk.schema.extract.payload.subject: "payload"
          # The type of the payload schema.
          # Type: string
          # Required: no
          sdk.schema.extract.type: "avro"
```
<!-- /readmegen:source.parameters.yaml -->

## Destination Configuration Parameters

<!-- readmegen:destination.parameters.yaml -->
```yaml
version: 2.2
pipelines:
  - id: example
    status: running
    connectors:
      - id: example
        plugin: "s3"
        type: destination
        settings:
          # the AWS S3 bucket name.
          # Type: string
          # Required: yes
          aws.bucket: ""
          # the AWS S3 bucket region
          # Type: string
          # Required: yes
          aws.region: ""
          # The destination format: "json" (one OpenCDC-shaped JSON object per
          # line), "parquet", or "bytearray" (the payload bytes of every record
          # followed by format.bytearray.separator; Kafka Connect's
          # ByteArrayFormat, and with format.bytearray.extension set to .json
          # the bytes Kafka Connect's JsonFormat writes for JSON values).
          # bytearray fails a record without a payload (a delete or a Kafka
          # tombstone) or with an empty one (indistinguishable from a tombstone)
          # with the error s3.destination.null_value; json fails a record that
          # is not valid UTF-8 with s3.destination.invalid_utf8.
          # Type: string
          # Required: yes
          format: ""
          # AWS access key id. Optional, but must be set together with
          # aws.secretAccessKey. When both are unset the connector uses the
          # Conduit host's ambient AWS identity (the AWS SDK default credential
          # chain: environment, shared config and SSO, web identity/IRSA, ECS
          # and EC2 roles), but only if the Conduit operator enabled
          # connectors.ambient-credentials and listed the bucket, and only as
          # the built-in connector (builtin:s3). Otherwise the connector refuses
          # with connector.ambient_credentials_disabled.
          # Type: string
          # Required: no
          aws.accessKeyId: ""
          # An IAM role to assume with aws.accessKeyId and aws.secretAccessKey
          # as the base credentials, for example the role Amazon Security Lake
          # gives a custom source. The connector assumes it at Open (a refusal
          # stops it with s3.auth.assume_role_failed) and refreshes the
          # credentials before they expire. Requires the static keys; not
          # combined with ambient credentials. With aws.endpoint set, STS is
          # called at that endpoint.
          # Type: string
          # Required: no
          aws.assumeRole.arn: ""
          # The external ID the role's trust policy requires (Security Lake sets
          # one for each custom source). Only with aws.assumeRole.arn.
          # Type: string
          # Required: no
          aws.assumeRole.externalId: ""
          # The endpoint to connect to. Set this when using an S3-compatible
          # object store such as MinIO (for example http://localhost:9000).
          # Leave empty to use the default AWS endpoints. The AWS_ENDPOINT_URL
          # environment variable is also honored when this is empty. Note that
          # an http:// endpoint sends every request, including the SigV4
          # Authorization header that carries the access key ID, in the clear:
          # use https:// for anything that is not on localhost.
          # Type: string
          # Required: no
          aws.endpoint: ""
          # Use path-style addressing (http://endpoint/bucket/key) instead of
          # virtual-hosted addressing (http://bucket.endpoint/key). Set this to
          # true when using an S3-compatible store that does not support
          # virtual-hosted addressing. The default MinIO setup (started without
          # MINIO_DOMAIN) is one: it ignores the bucket in the host name and
          # takes the first path segment as the bucket instead. What comes back
          # depends on the key: with a prefix configured the remaining segments
          # are still a key, so PutObject fails with a 404 NoSuchBucket; without
          # a prefix there is no key left and MinIO answers with a 400
          # MalformedXML. Leave false for AWS S3.
          # Type: bool
          # Required: no
          aws.pathStyle: "false"
          # AWS secret access key. Optional, but must be set together with
          # aws.accessKeyId. See aws.accessKeyId for ambient credentials.
          # Type: string
          # Required: no
          aws.secretAccessKey: ""
          # Server-side encryption to request for every object written: AES256
          # (SSE-S3), aws:kms (SSE-KMS) or aws:kms:dsse (DSSE-KMS). Leave empty
          # to send no encryption header, so the bucket's default encryption
          # applies (on AWS every bucket encrypts with SSE-S3 by default; an
          # S3-compatible store may store the object unencrypted). An explicit
          # value overrides the bucket default: setting AES256 on a bucket whose
          # default is SSE-KMS stores objects with SSE-S3 instead.
          # Type: string
          # Required: no
          aws.serverSideEncryption: ""
          # The KMS key ID, key ARN, alias name or alias ARN to encrypt objects
          # with. Only valid when aws.serverSideEncryption is aws:kms or
          # aws:kms:dsse; when empty with those modes, S3 uses the bucket's
          # default KMS key, or the AWS managed key aws/s3.
          # Type: string
          # Required: no
          aws.sseKmsKeyId: ""
          # Compression of the objects: none or gzip for json and bytearray
          # (gzip appends .gz to the extension), none, gzip, snappy or zstd (the
          # column codec) for parquet. Empty means the format's default: none
          # for json and bytearray, gzip for parquet.
          # Type: string
          # Required: no
          compression: ""
          # Send If-None-Match: * with every PutObject, so that the store
          # refuses to replace an existing object (error
          # s3.destination.key_exists) instead of silently overwriting one whose
          # records were already acknowledged. Object keys are unique by
          # construction; this makes any collision fail loudly (a 412 can also
          # be the AWS SDK retrying this writer's own write after a lost
          # response: then the redelivered records are a duplicate, never a
          # loss). Tested on MinIO; AWS S3 documents support. At Open the
          # destination probes the store: it writes an object under
          # <prefix>/.conduit-probe/ twice with the header and refuses to start
          # (s3.destination.conditional_writes_ignored) unless the second write
          # is refused with 412, so a store that silently ignores the header is
          # caught. The probe object is deleted again. Set to false for a store
          # that answers with s3.destination.conditional_writes_unsupported or
          # that ignores the header. That sends plain PutObjects and turns the
          # probe off: the store then silently overwrites an existing key. Keys
          # stay unique by construction, so a redelivered batch is a new object
          # (a duplicate, never a loss); only a key collision would overwrite an
          # acknowledged object. Open logs
          # s3.destination.conditional_writes_off.
          # Type: bool
          # Required: no
          conditionalWrites: "true"
          # UNSAFE: drops the before image of updates and deletes. Format json
          # and parquet store a record's before image (Payload.Before); format
          # bytearray and layout security-lake cannot, and refuse a record that
          # carries one with s3.destination.before_image_unrepresentable. Set
          # this to true to write such records without their before image; Open
          # then logs one error-level line.
          # Type: bool
          # Required: no
          format.allowBeforeImageLoss: "false"
          # File extension of objects written by format bytearray, with or
          # without the leading dot.
          # Type: string
          # Required: no
          format.bytearray.extension: ".bin"
          # Written after every record by format bytearray. The escapes \n, \r,
          # \t and \\ are resolved. The separator is not escaped inside
          # payloads, so a payload that contains it cannot be split back
          # unambiguously (as with Kafka Connect's ByteArrayFormat); pick a
          # separator the data cannot contain, or use json or parquet.
          # Type: string
          # Required: no
          format.bytearray.separator: "\\n"
          # Write Parquet with a typed payload column instead of the payload as
          # one string. The column types come from the record's payload schema
          # (the opencdc.payload.schema.* metadata, resolved in Conduit's schema
          # registry): ints, floats, decimals, dates, times, timestamps, nested
          # records, lists, maps and nullability map to the matching Parquet
          # types. operation, position, key and metadata stay as in the default
          # layout. Records with different payload schemas go to different
          # objects. A record without a payload schema
          # (s3.destination.parquet_schema_missing), with a schema that has no
          # exact Parquet type (s3.destination.parquet_schema_unsupported), with
          # a value that does not fit its column exactly
          # (s3.destination.parquet_value_mismatch) or with a raw payload
          # (s3.destination.parquet_payload_not_structured) fails; nothing is
          # coerced. Only with format parquet.
          # Type: bool
          # Required: no
          format.parquet.typed: "false"
          # The object layout: "default" (the format's objects under prefix,
          # with partitioner) or "security-lake" (OCSF 1.3.0 events as typed
          # Parquet in Amazon Security Lake custom sources: one class per object
          # under
          # ext/<source>/<sourceVersion>/region=<r>/accountId=<a>/eventDay=<YYYYMMDD>/).
          # security-lake needs format parquet, no prefix and no partitioner; it
          # writes no Open probe, and cuts objects at 64 MiB. Set sdk.batch.size
          # 100000 and sdk.batch.delay 5m with it (Open warns below them). A
          # record it cannot place fails with a securitylake.* code (see the
          # README).
          # Type: string
          # Required: no
          layout: "default"
          # The directory layout under the prefix (<name> is the object name,
          # <UnixNano>-<writer id>-<counter>). "none" writes every batch to
          # <prefix>/<name>.<ext>, as earlier versions do. The others reproduce
          # the directories of the Kafka Connect S3 sink's partitioners, under
          # <prefix>/<collection>/ (the collection is the opencdc.collection
          # metadata, the topic for records from builtin:kafka): "default" adds
          # partition=<kafka.partition metadata>, "field" adds <field>=<value>
          # per field in partitioner.fields, "time" adds the record time
          # formatted with partitioner.pathFormat, "hourly" and "daily" are
          # "time" with Kafka Connect's hourly and daily patterns. A batch is
          # split into one object per directory. A record that lacks the value
          # its partitioner needs is not written: it fails with the error code
          # s3.destination.partition_value.
          # Type: string
          # Required: no
          partitioner: "none"
          # The width of a time partition for partitioner "time", at least 1s
          # (Kafka Connect: partition.duration.ms). The record time is floored
          # to a multiple of it in partitioner.timezone.
          # Type: duration
          # Required: no
          partitioner.duration: "0s"
          # Comma-separated payload fields for partitioner "field", dots for
          # nested fields (Kafka Connect: partition.field.name). The payload
          # must be structured data or a raw JSON object.
          # Type: string
          # Required: no
          partitioner.fields: ""
          # The directory pattern for partitioner "time", in Kafka Connect's
          # path.format syntax: yyyy or YYYY, MM, dd, HH, mm, ss, and quoted
          # literal text, for example 'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH.
          # Text fields (MMM) are not supported.
          # Type: string
          # Required: no
          partitioner.pathFormat: ""
          # Where the time partitioners take the time from: "record" (the
          # opencdc.createdAt metadata, the Kafka record timestamp for
          # builtin:kafka), "recordField" (the payload field in
          # partitioner.timestampField: epoch milliseconds, an RFC 3339 string
          # or a time) or "wallclock" (the time of the write; a redelivered
          # record can land in a later directory).
          # Type: string
          # Required: no
          partitioner.timestampExtractor: "record"
          # The payload field for timestampExtractor "recordField", dots for
          # nested fields (Kafka Connect: timestamp.field).
          # Type: string
          # Required: no
          partitioner.timestampField: ""
          # The IANA time zone the time partitioners floor and format in.
          # Type: string
          # Required: no
          partitioner.timezone: "UTC"
          # the S3 key prefix.
          # Type: string
          # Required: no
          prefix: ""
          # The accountId partition for layout security-lake (12 digits). A
          # record whose cloud.account.uid differs fails with
          # securitylake.account_mismatch; a record with no account goes to
          # accountId=external.
          # Type: string
          # Required: no
          securityLake.accountId: ""
          # The region partition for layout security-lake. Empty means
          # aws.region.
          # Type: string
          # Required: no
          securityLake.region: ""
          # Custom sources for layout security-lake: comma-separated
          # <class_uid>:<sourceName>:<sourceVersion> entries, one per OCSF
          # class, as Security Lake created them (for example
          # 3002:okta-auth:1.0). A record of another class fails with
          # securitylake.class_unrouted.
          # Type: string
          # Required: no
          securityLake.sources: ""
          # Maximum delay before an incomplete batch is written to the
          # destination.
          # Type: duration
          # Required: no
          sdk.batch.delay: "1s"
          # Maximum size of batch before it gets written to the destination.
          # Type: int
          # Required: no
          sdk.batch.size: "1000"
          # Allow bursts of at most X records (0 or less means that bursts are
          # not limited). Only takes effect if a rate limit per second is set.
          # Note that if `sdk.batch.size` is bigger than `sdk.rate.burst`, the
          # effective batch size will be equal to `sdk.rate.burst`.
          # Type: int
          # Required: no
          sdk.rate.burst: "0"
          # Maximum number of records written per second (0 means no rate
          # limit).
          # Type: float
          # Required: no
          sdk.rate.perSecond: "0"
          # The format of the output record. See the Conduit documentation for a
          # full list of supported formats
          # (https://conduitdata.io/docs/using/connectors/configuration-parameters/output-format).
          # Type: string
          # Required: no
          sdk.record.format: "opencdc/json"
          # Options to configure the chosen output record format. Options are
          # normally key=value pairs separated with comma (e.g.
          # opt1=val2,opt2=val2), except for the `template` record format, where
          # options are a Go template.
          # Type: string
          # Required: no
          sdk.record.format.options: ""
          # Whether to extract and decode the record key with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.key.enabled: "true"
          # Whether to extract and decode the record payload with a schema.
          # Type: bool
          # Required: no
          sdk.schema.extract.payload.enabled: "true"
```
<!-- /readmegen:destination.parameters.yaml -->

### Finding an object named in a log line

Log lines and errors never print an object key, a position or a record value:
an object key is the record key, and the destination builds keys from partition
values of the record. They carry `key_hash` (and `dir_hash`, `position_hash`
for positions), a salted digest that is the same for the same value within one
process, so lines about one object can be matched. The salt is random per
process, so a hash cannot be turned back into a key, by design.

To find the object a line is about, use the identifiers S3 assigned, which
are opaque and do not contain record data: log lines also carry `version_id`
(CDC) or `upload_id` (multipart uploads). Resolve them with your own
credentials:

```sh
aws s3api list-multipart-uploads --bucket <bucket> --prefix <prefix>   # upload_id -> Key
aws s3api list-object-versions   --bucket <bucket> --prefix <prefix>   # version_id -> Key
```

There is deliberately no setting that makes the connector print keys.

### How to build it

Run `make`.

### Testing

Run `make test` to run all the tests. You must set the environment variables (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_REGION`)
before you run all the tests. If not set, the tests that use these variables will be ignored.

### Known Limitations

* If a pipeline restarts during the snapshot, then the connector will start scanning the objects from the beginning of
  the bucket, which could result in duplications.

![scarf pixel](https://static.scarf.sh/a.png?x-pxid=191ed0af-67f7-4462-9fc0-13d1cb8e463c)
